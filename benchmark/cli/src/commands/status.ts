import { listRuns, whoami } from '../api.ts';
import { childEnv, type Credentials, type Paths, resolveCredentials } from '../config.ts';
import type { RunSummary } from '../contract.ts';
import type { BenchmarkMode } from '../harness/registry.ts';
import {
	fetchPackument,
	hasPrebuild,
	type Packument,
	PACKAGE_NAME,
	releaseVersions,
} from '../install.ts';
import { detectMachine, type Machine } from '../machine.ts';
import { benchmarksForMode, type Manifest } from '../manifest.ts';
import { FEATURE_MISSING } from '../result.ts';
import { spawnSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import semver from 'semver';

export type ReleaseState = 'ok' | 'missing' | 'stale' | 'below-minimum' | 'no-prebuild';

export interface ReleaseStatus {
	version: string;
	state: ReleaseState;
	/**
	 * For `stale`: how many expected benchmarks the submitted run lacks, measured with another workload
	 * hash, or measured or skipped where the release's features now say otherwise.
	 */
	changed?: number;
}

export interface RuntimeFilter {
	name: 'node' | 'bun';
	/** Unset matches every major version of the runtime. */
	major?: number;
}

/**
 * The runtime filter for a run: `name` at the major version `run --runtime <name>` would use. When
 * that is not the runtime running the CLI, it is asked for its version; if it cannot be, every major
 * version matches.
 */
function runtimeFilter(name: 'node' | 'bun'): RuntimeFilter {
	if (name === (process.versions.bun ? 'bun' : 'node')) {
		return { name, major: semver.major(process.versions.bun ?? process.versions.node) };
	}
	const result = spawnSync(name, ['--version'], {
		encoding: 'utf8',
		env: childEnv(),
		timeout: 10_000,
	});
	const major = result.status === 0 ? semver.coerce(result.stdout)?.major : undefined;
	return major === undefined ? { name } : { name, major };
}

function runMatches(
	run: RunSummary,
	version: string,
	mode: BenchmarkMode,
	runtime: RuntimeFilter
): boolean {
	const major = semver.coerce(run.runtime.version)?.major;
	return (
		run.rocksdbJsVersion === version &&
		run.runtime.name === runtime.name &&
		(runtime.major === undefined || major === runtime.major) &&
		(mode === 'essential' || run.suite.mode === 'full')
	);
}

/** `skipped` when `version` lacks a feature the benchmark requires, so a current run skips it. */
function expectedResult(manifest: Manifest, requires: readonly string[], version: string) {
	const present = requires.every((feature) => {
		const range = manifest.features[feature];
		return range !== undefined && semver.satisfies(version, range);
	});
	return present ? 'ok' : 'skipped';
}

export function computeStatus(
	manifest: Manifest,
	packument: Packument,
	// Undefined across all profiles: another platform's runs count even without a local prebuild.
	machine: Pick<Machine, 'os' | 'arch' | 'libc'> | undefined,
	runs: readonly RunSummary[],
	mode: BenchmarkMode,
	runtime: RuntimeFilter
): ReleaseStatus[] {
	const expected = benchmarksForMode(manifest, mode);
	return releaseVersions(packument)
		.reverse()
		.map((version): ReleaseStatus => {
			if (semver.lt(version, manifest.minimumVersion)) {
				return { version, state: 'below-minimum' };
			}
			if (machine && !hasPrebuild(packument, version, machine)) {
				return { version, state: 'no-prebuild' };
			}
			const latest = runs
				.filter((run) => runMatches(run, version, mode, runtime))
				.sort((a, b) => b.submittedAt.localeCompare(a.submittedAt))[0];
			if (!latest) {
				return { version, state: 'missing' };
			}
			const submitted = new Map(latest.results.map((result) => [result.id, result]));
			const changed = expected.filter((benchmark) => {
				const result = submitted.get(benchmark.id);
				if (result?.workloadHash !== benchmark.workloadHash) {
					return true;
				}
				// Feature ranges are outside the workload hash, so correcting one changes which releases
				// measure a benchmark without changing its hash.
				// A `skipIf` may still skip where the features are present, but a skip for a missing
				// feature then means the range was corrected.
				const status = expectedResult(manifest, benchmark.requires, version);
				const ownSkip =
					result.status === 'skipped' &&
					benchmark.skippable &&
					!result.reason.startsWith(FEATURE_MISSING);
				return result.status !== status && !ownSkip;
			}).length;
			return changed > 0 ? { version, state: 'stale', changed } : { version, state: 'ok' };
		});
}

/** Missing or stale for this machine, oldest first. */
export async function pendingVersions(
	credentials: Credentials,
	manifest: Manifest,
	packument: Packument,
	machine: Machine,
	options: { mode: BenchmarkMode; runtime: 'node' | 'bun' }
): Promise<string[]> {
	const { login } = await whoami(credentials);
	const { runs } = await listRuns(credentials, {
		login,
		profileHash: machine.profileHash,
		runtime: options.runtime,
	});
	return computeStatus(
		manifest,
		packument,
		machine,
		runs,
		options.mode,
		runtimeFilter(options.runtime)
	)
		.filter((status) => status.state === 'missing' || status.state === 'stale')
		.map((status) => status.version)
		.reverse();
}

export interface StatusOptions {
	user?: string;
	allProfiles: boolean;
	runtime: 'node' | 'bun';
	mode: BenchmarkMode;
}

export async function statusCommand(
	options: StatusOptions,
	manifest: Manifest,
	paths: Paths
): Promise<number> {
	const credentials = resolveCredentials(paths);
	// Across all profiles the local machine is irrelevant, so nothing is detected or written.
	let machine: Machine | undefined;
	if (!options.allProfiles) {
		mkdirSync(paths.dataDir, { recursive: true });
		machine = detectMachine(paths.dataDir, paths.configDir);
	}
	const login = options.user ?? (await whoami(credentials)).login;
	const [{ runs }, packument] = await Promise.all([
		listRuns(credentials, {
			login,
			profileHash: machine?.profileHash,
			runtime: options.runtime,
		}),
		fetchPackument(PACKAGE_NAME),
	]);
	const runtime = runtimeFilter(options.runtime);
	const statuses = computeStatus(manifest, packument, machine, runs, options.mode, runtime);

	console.log(
		`${login} · ${machine ? `${machine.cpuModel}, ${machine.cpuCores} cores` : 'all profiles'} · ${runtime.name}${runtime.major === undefined ? '' : ` ${runtime.major}`} · suite ${manifest.version} (${options.mode})\n`
	);
	for (const { version, state, changed } of statuses) {
		const detail =
			state === 'stale'
				? `${changed} benchmark(s) changed since submission`
				: state === 'below-minimum'
					? `below suite minimum ${manifest.minimumVersion}`
					: state === 'no-prebuild'
						? `no prebuild for ${machine!.os}/${machine!.arch}`
						: '';
		console.log(`${version.padEnd(10)}${state.padEnd(15)}${detail}`);
	}
	const missing = statuses.filter((status) => status.state === 'missing').length;
	const stale = statuses.filter((status) => status.state === 'stale').length;
	console.log(`\n${missing} missing, ${stale} stale.`);
	if (missing + stale > 0) {
		console.log('Run `rocksdb-js-bench run --missing --submit` to backfill.');
	}
	return 0;
}
