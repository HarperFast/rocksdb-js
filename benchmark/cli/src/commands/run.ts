import { submitResult, whoami } from '../api.ts';
import {
	childMayBeRunning,
	childrenStopped,
	refuseNewChildren,
	runChild,
	stopActiveChild,
} from '../child.ts';
import { type Paths, resolveCredentials, runnerEnv } from '../config.ts';
import { writeFileAtomic } from '../fs.ts';
import type { BenchmarkMode } from '../harness/registry.ts';
import {
	assertStableVersion,
	fetchPackument,
	hasPrebuild,
	type InstalledRelease,
	installRelease,
	type Packument,
	releaseVersions,
} from '../install.ts';
import { acquireRunLock } from '../lock.ts';
import { detectMachine, detectPower, type Machine, mergePower } from '../machine.ts';
import type { Manifest } from '../manifest.ts';
import { assembleResults, type RawRun, type ResultDocument } from '../result.ts';
import { featuresFor, PACKAGE_NAME } from '../rules.ts';
import { type MeasurementVersions, measurementVersions } from '../versions.ts';
import { pendingVersions } from './status.ts';
import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';

const POWER_SAMPLE_MS = 60_000;
const CHILD_EXIT_WAIT_MS = 10_000;
/**
 * A terminal's Ctrl-C or hangup reaches this process and, through `rocksdb-js bench`, a forwarded
 * copy of the same signal; repeats this soon after the first are that one delivery. Short enough
 * that a deliberate second press is never mistaken for the copy.
 */
const REPEAT_SIGNAL_MS = 50;
/** Set by a signal; the release loop stops at the next step rather than starting more work. */
let interrupted = false;
const SIGNAL_EXIT_CODES: Partial<Record<NodeJS.Signals, number>> = {
	SIGHUP: 129,
	SIGINT: 130,
	SIGTERM: 143,
};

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

/**
 * What this run created and still owns. A signal exits without running `finally`, so the handler
 * removes these itself once the child is confirmed stopped.
 */
const ownedPaths = new Set<string>();

/** A failed cleanup must not discard a finished result, so it only warns. */
function removeQuietly(path: string): void {
	try {
		rmSync(path, { recursive: true, force: true, maxRetries: 3 });
	} catch (error) {
		console.warn(`Could not remove ${path}: ${(error as Error).message}`);
	}
}

function runtimeCommand(runtime: 'node' | 'bun', runner: string): [string, string[]] {
	if (runtime === 'bun') {
		return ['bun', ['--bun', runner]];
	}
	return [process.versions.bun ? 'node' : process.execPath, ['--expose-gc', runner]];
}

export function powerRefusal(machine: Pick<Machine, 'power'>): string | undefined {
	if (machine.power.onAC === false) {
		return 'on battery power';
	}
	if (machine.power.lowPowerMode) {
		return 'in low-power mode';
	}
}

async function benchmarkRelease(
	installed: InstalledRelease,
	manifest: Manifest,
	machine: Machine,
	paths: Paths,
	options: Pick<RunOptions, 'mode' | 'runtime' | 'timeoutMinutes'>
): Promise<ResultDocument> {
	const features = featuresFor(manifest.features, installed.version);
	const runId = randomBytes(6).toString('hex');
	const dataDir = join(paths.dataDir, `${DATA_DIR_PREFIX}${runId}`);
	const rawOut = join(tmpdir(), `rocksdb-js-bench-${runId}.json`);
	mkdirSync(dataDir, { recursive: true });
	ownedPaths.add(dataDir);
	ownedPaths.add(rawOut);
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
				stdio: ['ignore', 'inherit', 'inherit'],
				env: {
					...env,
					BENCHMARK_MODE: options.mode,
					ROCKSDB_JS_BENCH_DATA_DIR: dataDir,
					ROCKSDB_JS_BENCH_FEATURES: features.join(','),
					ROCKSDB_JS_BENCH_RAW_OUT: rawOut,
					ROCKSDB_JS_BENCH_TARGET: installed.modulePath,
				},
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
		const mismatch = measurementMismatch(raw.measurement, manifest);
		if (mismatch) {
			throw new Error(mismatch);
		}
		if (interrupted) {
			throw new Error('Interrupted');
		}
		if (childMayBeRunning()) {
			throw new Error('The benchmark process left a process that could not be confirmed stopped');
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
				dependencies: installed.dependencies,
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
		removeQuietly(rawOut);
		ownedPaths.delete(rawOut);
		ownedPaths.delete(dataDir);
		if (childMayBeRunning()) {
			console.warn(`A benchmark process may still be using ${dataDir}; it was kept`);
		} else if (succeeded || interrupted) {
			removeQuietly(dataDir);
		} else if (existsSync(dataDir)) {
			console.warn(`Kept the benchmark databases for inspection: ${dataDir}`);
		}
	}
}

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

/**
 * Windows is refused because a run cannot confirm that a child's descendants are gone after a
 * normal exit, so it could release the lock and delete an install a survivor still uses (#1232).
 */
export function platformRefusal(platform: NodeJS.Platform): string | undefined {
	if (platform === 'win32') {
		return 'Benchmarking on Windows is not supported yet (https://github.com/HarperFast/rocksdb-js/issues/1232); status, submit, setup and whoami still work.';
	}
}

/** The harness refuses an in-memory data directory per benchmark; this refuses it before any install. */
export function storageRefusal(storage: Machine['storage'], dataDir: string): string | undefined {
	if (storage.fsType === 'tmpfs' || storage.fsType === 'ramfs') {
		return `Benchmark data directory ${dataDir} is in memory (${storage.fsType}); results would measure RAM, not disk. Set ROCKSDB_JS_BENCH_DATA_DIR to a directory on disk.`;
	}
}

interface RuntimeRefusal {
	message: string;
	/** Set when Ctrl-C or a hangup stopped the probe: the run was interrupted, not refused. */
	signal?: NodeJS.Signals;
}

/** Checked once up front; otherwise a missing runtime surfaces only after each release installs. */
export function runtimeRefusal(
	runtime: RunOptions['runtime'],
	env: NodeJS.ProcessEnv = runnerEnv().env
): RuntimeRefusal | undefined {
	const [command] = runtimeCommand(runtime, '');
	const result = spawnSync(command, ['--version'], { env, stdio: 'ignore', timeout: 10_000 });
	// The probe shares this process's group; a timeout also ends in a signal, but sets `error`.
	if (!result.error && result.signal && result.signal in SIGNAL_EXIT_CODES) {
		return { message: 'Interrupted', signal: result.signal };
	}
	if (result.error || result.status !== 0) {
		return {
			message: `Cannot run ${runtime} (${command} --version failed${result.error ? `: ${result.error.message}` : ''}); install it or choose another --runtime.`,
		};
	}
}

export async function runCommand(
	options: RunOptions,
	manifest: Manifest,
	paths: Paths
): Promise<number> {
	const refusal = platformRefusal(process.platform);
	if (refusal) {
		console.error(refusal);
		return 1;
	}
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
	// The lock is released only once the child has exited: released earlier, a second run could start
	// beside it and delete the install it still has loaded. A child that outlives the wait keeps the
	// lock, which the next run then refuses with the path to delete.
	const keptLockMessage = `A child process may still be running; keeping the run lock in ${paths.cacheDir} until you confirm it has exited.`;
	const onSignal = signalHandler({
		keptLockMessage,
		release: () => {
			for (const path of ownedPaths) {
				removeQuietly(path);
			}
			releaseLock();
		},
	});
	// Children run in their own process group, so a closed terminal reaches only this process.
	const signals = Object.keys(SIGNAL_EXIT_CODES).filter(
		(signal) => process.platform !== 'win32' || signal !== 'SIGHUP'
	) as NodeJS.Signals[];
	for (const signal of signals) {
		process.on(signal, onSignal);
	}
	try {
		return await runReleases(options, manifest, paths);
	} finally {
		for (const signal of signals) {
			process.off(signal, onSignal);
		}
		if (childMayBeRunning()) {
			console.error(keptLockMessage);
		} else {
			releaseLock();
		}
	}
}

interface SignalHandlerOptions {
	keptLockMessage: string;
	/** Removes what the run owns and releases its lock; called only once no child can be running. */
	release: () => void;
	stopChild?: (waitMs: number) => Promise<boolean>;
	stopped?: () => boolean;
	exit?: (code: number) => never;
	now?: () => number;
}

/**
 * The first signal stops the child and waits for it before releasing the run. A later one, past
 * `REPEAT_SIGNAL_MS`, exits at once; the run is still released if the child is already gone, and
 * otherwise keeps its lock.
 */
export function signalHandler({
	keptLockMessage,
	release,
	stopChild = stopActiveChild,
	stopped = childrenStopped,
	exit = (code) => process.exit(code),
	now = () => performance.now(),
}: SignalHandlerOptions): (signal: NodeJS.Signals) => void {
	let stoppingAt: number | undefined;
	const finish = (signal: NodeJS.Signals, childGone: boolean): never => {
		if (childGone) {
			release();
		} else {
			console.error(keptLockMessage);
		}
		return exit(SIGNAL_EXIT_CODES[signal] ?? 1);
	};
	return (signal) => {
		if (stoppingAt !== undefined) {
			if (now() - stoppingAt >= REPEAT_SIGNAL_MS) {
				finish(signal, stopped());
			}
			return;
		}
		stoppingAt = now();
		interrupted = true;
		refuseNewChildren();
		console.error(
			`Stopping the benchmark; send ${signal === 'SIGINT' ? 'Ctrl-C' : signal} again to exit without waiting.`
		);
		void stopChild(CHILD_EXIT_WAIT_MS).then((childStopped) =>
			finish(signal, childStopped && !childMayBeRunning())
		);
	};
}

export function measurementMismatch(
	{ vitest, tinybench }: MeasurementVersions,
	manifest: Pick<Manifest, 'vitest' | 'tinybench'>
): string | undefined {
	if (vitest !== manifest.vitest || tinybench !== manifest.tinybench) {
		return `Measured with Vitest ${vitest} and Tinybench ${tinybench}, but the workload hashes are for Vitest ${manifest.vitest} and Tinybench ${manifest.tinybench}; reinstall the CLI`;
	}
}

// The data directory may be one the user shares with other files, so the CLI only ever counts
// directories whose names it could have created.
const DATA_DIR_PREFIX = 'rocksdb-js-bench-';
const DATA_DIR_PATTERN = /^rocksdb-js-bench-[0-9a-f]{12}$/;
const INSTALLS_DIR_PATTERN = /^run-/;

export function countRunDirectories(dir: string, pattern: RegExp): number {
	return readdirSync(dir, { withFileTypes: true }).filter(
		(entry) => entry.isDirectory() && pattern.test(entry.name)
	).length;
}

async function runReleases(options: RunOptions, manifest: Manifest, paths: Paths): Promise<number> {
	// Checked again per release against what the runner loaded; this refuses before any install.
	const mismatch = measurementMismatch(measurementVersions(import.meta.url), manifest);
	if (mismatch) {
		console.error(mismatch);
		return 1;
	}
	// What a run that did not finish left is not removed: the lock proves only that its parent
	// exited, and a process it started may still be using one (#1232).
	for (const [dir, pattern] of [
		[paths.installsDir, INSTALLS_DIR_PATTERN],
		[paths.dataDir, DATA_DIR_PATTERN],
	] as const) {
		mkdirSync(dir, { recursive: true });
		const leftovers = countRunDirectories(dir, pattern);
		if (leftovers > 0) {
			console.warn(
				`${leftovers} directories from earlier runs (unfinished, or kept for inspection) are in ${dir}; delete them once no rocksdb-js-bench process is running.`
			);
		}
	}
	const runInstalls = mkdtempSync(join(paths.installsDir, 'run-'));
	ownedPaths.add(runInstalls);
	try {
		return await benchmarkReleases(options, manifest, { ...paths, installsDir: runInstalls });
	} finally {
		if (!childMayBeRunning()) {
			removeQuietly(runInstalls);
			ownedPaths.delete(runInstalls);
		}
	}
}

async function benchmarkReleases(
	options: RunOptions,
	manifest: Manifest,
	paths: Paths
): Promise<number> {
	mkdirSync(paths.dataDir, { recursive: true });
	let machine = detectMachine(paths.dataDir, paths.configDir);
	const storageError = storageRefusal(machine.storage, paths.dataDir);
	if (storageError) {
		console.error(storageError);
		return 1;
	}
	const runtimeError = runtimeRefusal(options.runtime);
	if (runtimeError) {
		console.error(runtimeError.message);
		return runtimeError.signal ? SIGNAL_EXIT_CODES[runtimeError.signal]! : 1;
	}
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
		if (interrupted) {
			break;
		}
		if (childMayBeRunning()) {
			console.error('Stopping: a timed-out child process could not be confirmed stopped.');
			failures++;
			break;
		}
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
				if (interrupted) {
					break;
				}
				document = await benchmarkRelease(installed, manifest, machine, paths, options);
			} finally {
				clearInterval(sampler);
				if (installed && !childMayBeRunning()) {
					removeQuietly(installed.dir);
				}
			}
			if (interrupted) {
				break;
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
			if (interrupted) {
				break;
			}
			failures++;
			console.error(`${version}: failed: ${(error as Error).message}`);
		}
	}
	return failures === 0 ? 0 : 1;
}
