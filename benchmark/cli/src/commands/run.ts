import { submitResult, whoami } from '../api.ts';
import { childEnv, type Paths, resolveCredentials } from '../config.ts';
import { featuresFor } from '../features.ts';
import { writeFileAtomic } from '../fs.ts';
import type { BenchmarkMode } from '../harness/registry.ts';
import {
	fetchPackument,
	hasPrebuild,
	type InstalledRelease,
	installRelease,
	PACKAGE_NAME,
} from '../install.ts';
import { detectMachine, type Machine } from '../machine.ts';
import type { Manifest } from '../manifest.ts';
import { assembleResults, type RawRun, type ResultDocument } from '../result.ts';
import { pendingVersions } from './status.ts';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';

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

function runChild(
	command: string,
	args: string[],
	env: NodeJS.ProcessEnv,
	timeoutMs: number
): Promise<ChildOutcome> {
	return new Promise((resolveOutcome, reject) => {
		const child = spawn(command, args, { env, stdio: 'inherit' });
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			child.kill('SIGKILL');
		}, timeoutMs);
		child.on('error', (error) => {
			clearTimeout(timer);
			reject(error);
		});
		child.on('exit', (code, signal) => {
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

/** Runs the suite against one installed release in a child process and builds its result document. */
export async function benchmarkRelease(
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
	const startedAt = new Date();
	const outcome = await runChild(
		command,
		args,
		{
			...childEnv(),
			BENCHMARK_MODE: options.mode,
			ROCKSDB_JS_BENCH_DATA_DIR: dataDir,
			ROCKSDB_JS_BENCH_FEATURES: features.join(','),
			ROCKSDB_JS_BENCH_RAW_OUT: rawOut,
			ROCKSDB_JS_BENCH_TARGET: installed.modulePath,
		},
		options.timeoutMinutes * 60_000
	);
	try {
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
		// assembleResults names the failed benchmarks, which is more useful than the exit code.
		const results = assembleResults(manifest, options.mode, features, raw.results);
		if (outcome.code !== 0) {
			throw new Error(`The benchmark process exited with code ${outcome.code}`);
		}
		const document: ResultDocument = {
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
			durationMs: Date.now() - startedAt.getTime(),
		};
		rmSync(dataDir, { recursive: true, force: true });
		return document;
	} finally {
		rmSync(rawOut, { force: true });
	}
}

export async function runCommand(
	options: RunOptions,
	manifest: Manifest,
	paths: Paths
): Promise<number> {
	mkdirSync(paths.dataDir, { recursive: true });
	const machine = detectMachine(paths.dataDir, paths.configDir);
	if (machine.power.onAC === false || machine.power.lowPowerMode) {
		console.warn('Warning: running on battery or in low-power mode; results will be noisy.');
		if (options.submit && !options.force) {
			console.error(
				'Refusing to submit results measured on battery power; pass --force to override.'
			);
			return 1;
		}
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
	let versions: string[];
	if (options.missing) {
		versions = await pendingVersions(credentials!, manifest, packument, machine, options);
	} else if (options.version) {
		versions = [options.version];
	} else if (options.versions) {
		versions = Object.keys(packument.versions)
			.filter((version) => semver.satisfies(version, options.versions!))
			.sort(semver.compare);
	} else {
		console.error('Specify --version <v>, --versions <range>, or --missing.');
		return 1;
	}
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
		try {
			console.log(`\n=== ${PACKAGE_NAME}@${version} (${options.mode}, ${options.runtime}) ===`);
			const installed = await installRelease(version, paths, machine, { packument });
			const document = await benchmarkRelease(installed, manifest, machine, paths, options);
			const file = join(
				outDir,
				`rocksdb-js-bench-${version}-${document.runtime.name}-${document.startedAt.replace(/[:.]/g, '-')}.json`
			);
			writeFileAtomic(file, `${JSON.stringify(document, null, '\t')}\n`);
			console.log(`${version}: results written to ${file}`);
			if (options.submit) {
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
