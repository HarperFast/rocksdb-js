import { submitResult, whoami } from '../api.ts';
import { type Paths, resolveCredentials, runnerEnv } from '../config.ts';
import { featuresFor } from '../features.ts';
import { writeFileAtomic } from '../fs.ts';
import type { BenchmarkMode } from '../harness/registry.ts';
import {
	assertStableVersion,
	fetchPackument,
	hasPrebuild,
	type InstalledRelease,
	installRelease,
	type Packument,
	PACKAGE_NAME,
	releaseVersions,
	removeLeftoverInstalls,
} from '../install.ts';
import { acquireRunLock } from '../lock.ts';
import { detectMachine, detectPower, type Machine, mergePower } from '../machine.ts';
import type { Manifest } from '../manifest.ts';
import { assembleResults, type RawRun, type ResultDocument } from '../result.ts';
import { pendingVersions } from './status.ts';
import { type ChildProcess, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';

const POWER_SAMPLE_MS = 60_000;

export interface RunOptions {
	version?: string;
	versions?: string;
	missing: boolean;
	mode: BenchmarkMode;
	runtime: 'node' | 'bun';
	submit: boolean;
	force: boolean;
	outDir: string;
	timeoutMinutes: number;
}

interface ChildOutcome {
	code: number | null;
	signal: NodeJS.Signals | null;
	timedOut: boolean;
}

let activeChild: ChildProcess | undefined;

function runChild(
	command: string,
	args: string[],
	env: NodeJS.ProcessEnv,
	timeoutMs: number
): Promise<ChildOutcome> {
	return new Promise((resolveOutcome, reject) => {
		const child = spawn(command, args, { env, stdio: 'inherit' });
		activeChild = child;
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			child.kill('SIGKILL');
		}, timeoutMs);
		child.on('error', (error) => {
			activeChild = undefined;
			clearTimeout(timer);
			reject(error);
		});
		child.on('exit', (code, signal) => {
			activeChild = undefined;
			clearTimeout(timer);
			resolveOutcome({ code, signal, timedOut });
		});
	});
}

function runtimeCommand(runtime: 'node' | 'bun', runner: string): [string, string[]] {
	if (runtime === 'bun') {
		return ['bun', ['--bun', runner]];
	}
	return [process.versions.bun ? 'node' : process.execPath, ['--expose-gc', runner]];
}

/** Why results measured on this machine right now must not be submitted, if they must not. */
export function powerRefusal(machine: Pick<Machine, 'power'>): string | undefined {
	if (machine.power.onAC === false) {
		return 'on battery power';
	}
	if (machine.power.lowPowerMode) {
		return 'in low-power mode';
	}
}

/** Runs the suite against one installed release in a child process and builds its result document. */
async function benchmarkRelease(
	installed: InstalledRelease,
	manifest: Manifest,
	machine: Machine,
	paths: Paths,
	options: Pick<RunOptions, 'mode' | 'runtime' | 'timeoutMinutes'>
): Promise<ResultDocument> {
	const features = featuresFor(installed.version);
	const runId = randomBytes(6).toString('hex');
	const dataDir = join(paths.dataDir, runId);
	const rawOut = join(tmpdir(), `rocksdb-js-bench-${runId}.json`);
	mkdirSync(dataDir, { recursive: true });
	const runner = fileURLToPath(new URL('../runner.mjs', import.meta.url));
	const [command, args] = runtimeCommand(options.runtime, runner);
	const { env } = runnerEnv();
	const startedAt = new Date();
	const startedMs = performance.now();
	let succeeded = false;
	try {
		const outcome = await runChild(
			command,
			args,
			{
				...env,
				BENCHMARK_MODE: options.mode,
				ROCKSDB_JS_BENCH_DATA_DIR: dataDir,
				ROCKSDB_JS_BENCH_FEATURES: features.join(','),
				ROCKSDB_JS_BENCH_RAW_OUT: rawOut,
				ROCKSDB_JS_BENCH_TARGET: installed.modulePath,
			},
			options.timeoutMinutes * 60_000
		);
		if (outcome.timedOut) {
			throw new Error(`Timed out after ${options.timeoutMinutes} minutes`);
		}
		let raw: RawRun;
		try {
			raw = JSON.parse(readFileSync(rawOut, 'utf8'));
		} catch {
			throw new Error(
				`The benchmark process exited (code ${outcome.code}, signal ${outcome.signal}) without results`
			);
		}
		if (raw.versions.rocksdbJs !== installed.version) {
			throw new Error(`Loaded rocksdb-js ${raw.versions.rocksdbJs}, expected ${installed.version}`);
		}
		const { vitest, tinybench } = raw.measurement;
		if (vitest !== manifest.vitest || tinybench !== manifest.tinybench) {
			throw new Error(
				`Measured with Vitest ${vitest} and Tinybench ${tinybench}, but the workload hashes are for Vitest ${manifest.vitest} and Tinybench ${manifest.tinybench}; reinstall the CLI`
			);
		}
		// assembleResults names the failed benchmarks, which is more useful than the exit code.
		const results = assembleResults(manifest, options.mode, features, raw.results);
		if (outcome.code !== 0) {
			throw new Error(`The benchmark process exited with code ${outcome.code}`);
		}
		succeeded = true;
		return {
			schemaVersion: 1,
			rocksdbJs: {
				version: installed.version,
				integrity: installed.integrity,
				prebuild: installed.prebuild,
				rocksdb: raw.versions.rocksdb ?? 'unknown',
				features,
			},
			suite: { package: manifest.package, version: manifest.version, mode: options.mode },
			runtime: raw.runtime,
			machine,
			results,
			startedAt: startedAt.toISOString(),
			durationMs: Math.round(performance.now() - startedMs),
		};
	} finally {
		rmSync(rawOut, { force: true });
		if (succeeded) {
			rmSync(dataDir, { recursive: true, force: true });
		} else if (existsSync(dataDir)) {
			console.warn(`Kept the benchmark databases for inspection: ${dataDir}`);
		}
	}
}

/** The releases `--version` or `--versions` selects. */
export function selectVersions(
	options: Pick<RunOptions, 'version' | 'versions'>,
	packument: Packument
): string[] {
	if (options.version !== undefined) {
		assertStableVersion(options.version);
		if (!packument.versions[options.version]) {
			throw new Error(`${PACKAGE_NAME}@${options.version} is not published`);
		}
		return [options.version];
	}
	const range = options.versions!;
	// semver reads an empty range as "*", which would select every release.
	if (!range.trim() || !semver.validRange(range)) {
		throw new Error(`Not a valid semver range: ${JSON.stringify(range)}`);
	}
	return releaseVersions(packument).filter((version) => semver.satisfies(version, range));
}

export async function runCommand(
	options: RunOptions,
	manifest: Manifest,
	paths: Paths
): Promise<number> {
	const selectors = [
		options.version !== undefined,
		options.versions !== undefined,
		options.missing,
	];
	if (selectors.filter(Boolean).length !== 1) {
		console.error('Specify exactly one of --version <v>, --versions <range>, or --missing.');
		return 1;
	}
	const releaseLock = acquireRunLock(paths.cacheDir);
	// A signal's default exit skips `finally`, which would leave the lock for the next run to refuse.
	const onSignal = (signal: NodeJS.Signals) => {
		activeChild?.kill('SIGKILL');
		releaseLock();
		process.exit(signal === 'SIGINT' ? 130 : 143);
	};
	process.once('SIGINT', onSignal);
	process.once('SIGTERM', onSignal);
	try {
		return await runReleases(options, manifest, paths);
	} finally {
		process.off('SIGINT', onSignal);
		process.off('SIGTERM', onSignal);
		releaseLock();
	}
}

async function runReleases(options: RunOptions, manifest: Manifest, paths: Paths): Promise<number> {
	removeLeftoverInstalls(paths.installsDir);
	mkdirSync(paths.dataDir, { recursive: true });
	let machine = detectMachine(paths.dataDir, paths.configDir);
	const dropped = runnerEnv().dropped;
	if (dropped.length > 0) {
		console.warn(`Not passing these to the benchmark process: ${dropped.join(', ')}`);
	}
	const credentials = options.submit || options.missing ? resolveCredentials(paths) : undefined;
	if (options.submit) {
		const identity = await whoami(credentials!);
		if (!identity.member) {
			console.error(`${identity.login} is not a HarperFast member; results cannot be submitted.`);
			return 1;
		}
	}

	const packument = await fetchPackument(PACKAGE_NAME);
	const versions = options.missing
		? await pendingVersions(credentials!, manifest, packument, machine, options)
		: selectVersions(options, packument);
	if (versions.length === 0) {
		console.log('No releases to benchmark.');
		return 0;
	}

	const outDir = resolve(options.outDir);
	mkdirSync(outDir, { recursive: true });
	let failures = 0;
	for (const version of versions) {
		if (semver.lt(version, manifest.minimumVersion)) {
			console.log(`${version}: skipped, below the suite minimum ${manifest.minimumVersion}`);
			continue;
		}
		if (!hasPrebuild(packument, version, machine)) {
			console.log(`${version}: skipped, no prebuild for ${machine.os}/${machine.arch}`);
			continue;
		}
		machine = detectMachine(paths.dataDir, paths.configDir);
		const refusal = powerRefusal(machine);
		if (refusal) {
			console.warn(`Warning: running ${refusal}; results will be noisy.`);
			if (options.submit && !options.force) {
				console.error(
					`${version}: not run; refusing to submit results measured ${refusal} (pass --force).`
				);
				failures++;
				continue;
			}
		}
		try {
			console.log(`\n=== ${PACKAGE_NAME}@${version} (${options.mode}, ${options.runtime}) ===`);
			// Sampled throughout, so a stretch on battery is recorded even if power returns before
			// the run ends; that keeps the result out of both run --submit and submit.
			let power = machine.power;
			const sampler = setInterval(() => {
				power = mergePower(power, detectPower());
			}, POWER_SAMPLE_MS);
			let document: ResultDocument;
			let installed: InstalledRelease | undefined;
			try {
				installed = await installRelease(version, paths, machine, { packument });
				document = await benchmarkRelease(installed, manifest, machine, paths, options);
			} finally {
				clearInterval(sampler);
				// The benchmark process has exited by now, so nothing still loads from the install.
				if (installed) {
					rmSync(installed.dir, { recursive: true, force: true });
				}
			}
			power = mergePower(power, detectPower());
			document = { ...document, machine: { ...document.machine, power } };
			const file = join(
				outDir,
				`rocksdb-js-bench-${version}-${document.runtime.name}-${document.startedAt.replace(/[:.]/g, '-')}.json`
			);
			writeFileAtomic(file, `${JSON.stringify(document, null, '\t')}\n`);
			console.log(`${version}: results written to ${file}`);
			if (options.submit) {
				const changed = powerRefusal(document.machine);
				if (changed && !options.force) {
					console.error(`${version}: not submitted; measured ${changed} (pass --force).`);
					failures++;
					continue;
				}
				const response = await submitResult(credentials!, document);
				console.log(
					`${version}: ${response.duplicate ? 'already submitted' : 'submitted'} (run ${response.runId})`
				);
			}
		} catch (error) {
			failures++;
			console.error(`${version}: failed: ${(error as Error).message}`);
		}
	}
	return failures === 0 ? 0 : 1;
}
