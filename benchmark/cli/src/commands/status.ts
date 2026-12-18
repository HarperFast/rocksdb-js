import { runStatus, whoami } from '../api.ts';
import { childEnv, type Credentials, type Paths, resolveCredentials } from '../config.ts';
import type { RunSummary } from '../contract.ts';
import { githubUser } from '../github.ts';
import type { BenchmarkMode } from '../harness/registry.ts';
import { fetchPackument, hasPrebuild, type Packument, releaseVersions } from '../install.ts';
import { detectMachine, type Machine } from '../machine.ts';
import type { Manifest } from '../manifest.ts';
import {
	benchmarksForMode,
	FEATURE_MISSING,
	missingFeatures,
	PACKAGE_NAME,
	type RuntimeFilter,
} from '../rules.ts';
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

// Undefined across all profiles: another platform's runs count even without a local prebuild.
type MachinePlatform = Pick<Machine, 'os' | 'arch' | 'libc'> | undefined;

function unmeasurable(
	manifest: Manifest,
	packument: Packument,
	machine: MachinePlatform,
	version: string
): 'below-minimum' | 'no-prebuild' | undefined {
	if (semver.lt(version, manifest.minimumVersion)) {
		return 'below-minimum';
	}
	if (machine && !hasPrebuild(packument, version, machine)) {
		return 'no-prebuild';
	}
}

/** The releases worth asking the server about: those a run on `machine` could measure. */
export function candidateVersions(
	manifest: Manifest,
	packument: Packument,
	machine: MachinePlatform
): string[] {
	return releaseVersions(packument).filter(
		(version) => !unmeasurable(manifest, packument, machine, version)
	);
}

/**
 * Classifies every stable release, newest first. `latestRuns` holds the newest matching run for each
 * candidate release that has one.
 */
export function computeStatus(
	manifest: Manifest,
	packument: Packument,
	machine: MachinePlatform,
	latestRuns: ReadonlyMap<string, RunSummary>,
	mode: BenchmarkMode
): ReleaseStatus[] {
	const expected = benchmarksForMode(manifest, mode);
	return releaseVersions(packument)
		.reverse()
		.map((version): ReleaseStatus => {
			const refusal = unmeasurable(manifest, packument, machine, version);
			if (refusal) {
				return { version, state: refusal };
			}
			const latest = latestRuns.get(version);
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
				const status =
					missingFeatures(manifest.features, benchmark.requires, version).length === 0
						? 'ok'
						: 'skipped';
				const ownSkip =
					result.status === 'skipped' &&
					benchmark.skippable &&
					!result.reason.startsWith(FEATURE_MISSING);
				return result.status !== status && !ownSkip;
			}).length;
			return changed > 0 ? { version, state: 'stale', changed } : { version, state: 'ok' };
		});
}

async function fetchLatestRuns(
	credentials: Credentials,
	githubId: number,
	versions: string[],
	mode: BenchmarkMode,
	runtime: RuntimeFilter,
	profileHash: string | undefined
): Promise<Map<string, RunSummary>> {
	const { releases } = await runStatus(credentials, {
		githubId,
		versions,
		runtime: runtime.name,
		runtimeMajor: runtime.major,
		mode,
		profileHash,
	});
	return new Map(releases.flatMap(({ version, run }) => (run ? [[version, run] as const] : [])));
}

/** Missing or stale for this machine, oldest first. */
export async function pendingVersions(
	credentials: Credentials,
	manifest: Manifest,
	packument: Packument,
	machine: Machine,
	options: { mode: BenchmarkMode; runtime: 'node' | 'bun' }
): Promise<string[]> {
	const { githubId } = await whoami(credentials);
	const latest = await fetchLatestRuns(
		credentials,
		githubId,
		candidateVersions(manifest, packument, machine),
		options.mode,
		runtimeFilter(options.runtime),
		machine.profileHash
	);
	return computeStatus(manifest, packument, machine, latest, options.mode)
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
	// Another user's runs are public, so `--user` needs no token.
	const [{ login, id: githubId }, packument] = await Promise.all([
		options.user === undefined
			? whoami(credentials).then(({ login, githubId }) => ({ login, id: githubId }))
			: githubUser(options.user),
		fetchPackument(PACKAGE_NAME),
	]);
	const runtime = runtimeFilter(options.runtime);
	const latest = await fetchLatestRuns(
		credentials,
		githubId,
		candidateVersions(manifest, packument, machine),
		options.mode,
		runtime,
		machine?.profileHash
	);
	const statuses = computeStatus(manifest, packument, machine, latest, options.mode);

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
