/**
 * Rules the CLI and the results server both enforce. `benchmark/app/shared/rules.ts` is a synced
 * copy (`scripts/sync-app.ts`), so this module imports only `semver`, `node:crypto` and the synced
 * contract.
 */
import type { RunSummary } from './contract.ts';
import { createHash } from 'node:crypto';
import semver from 'semver';

export type BenchmarkMode = 'essential' | 'full';

/** The prefix of a skipped result's reason when the release lacks a feature it requires. */
export const FEATURE_MISSING = 'feature-missing:';

export interface RuleBenchmark {
	id: string;
	mode: BenchmarkMode;
	requires: string[];
	skippable: boolean;
	workloadHash: string;
}

export interface RuleManifest {
	minimumVersion: string;
	/** Feature name → semver range of the releases that have it. */
	features: Record<string, string>;
	benchmarks: RuleBenchmark[];
}

export interface ProfileFields {
	os: string;
	arch: string;
	libc: 'glibc' | 'musl' | null;
	cpuModel: string;
	cpuCores: number;
	memoryBytes: number;
	storage: { fsType: string; device: 'internal' | 'external' | 'unknown' };
}

export interface RuntimeFilter {
	name: 'node' | 'bun';
	/** Unset matches every major version of the runtime. */
	major?: number;
}

export const PACKAGE_NAME = '@harperfast/rocksdb-js';

/** A stable release: no prerelease or build suffix. Every version is checked before it reaches a URL or path. */
export const STABLE_VERSION: RegExp = /^\d+\.\d+\.\d+$/;

/** The platform prebuild package a release lists in `optionalDependencies` for this machine. */
export function prebuildName(machine: Pick<ProfileFields, 'os' | 'arch' | 'libc'>): string {
	const libc = machine.os === 'linux' ? `-${machine.libc ?? 'glibc'}` : '';
	return `${PACKAGE_NAME}-${machine.os}-${machine.arch}${libc}`;
}

export function benchmarksForMode<T extends Pick<RuleBenchmark, 'mode'>>(
	manifest: { benchmarks: T[] },
	mode: BenchmarkMode
): T[] {
	return manifest.benchmarks.filter(
		(benchmark) => mode === 'full' || benchmark.mode === 'essential'
	);
}

export function featuresFor(table: Readonly<Record<string, string>>, version: string): string[] {
	return Object.entries(table)
		.filter(([, range]) => semver.satisfies(version, range))
		.map(([feature]) => feature);
}

/** The features `requires` names that `version` lacks according to `table`; unknown names count as missing. */
export function missingFeatures(
	table: Readonly<Record<string, string>>,
	requires: readonly string[],
	version: string
): string[] {
	return requires.filter((feature) => {
		const range = table[feature];
		return range === undefined || !semver.satisfies(version, range);
	});
}

export function featureMissingReason(missing: readonly string[]): string {
	return `${FEATURE_MISSING}${missing.join(',')}`;
}

/**
 * The fields that make two machines comparable. The OS release and power state are recorded but
 * not hashed: an OS update or unplugging the laptop does not make it different hardware.
 */
export function computeProfileHash(machine: ProfileFields): string {
	const profile = {
		os: machine.os,
		arch: machine.arch,
		libc: machine.libc,
		cpuModel: machine.cpuModel.trim(),
		cpuCores: machine.cpuCores,
		memoryGiB: Math.round(machine.memoryBytes / 1024 ** 3),
		fsType: machine.storage.fsType,
		device: machine.storage.device,
	};
	return createHash('sha256').update(JSON.stringify(profile)).digest('hex');
}

/** The leading major of a runtime version; `semver.coerce` would refuse forms like `24.01.0` the schema admits. */
export function runtimeMajor(runtimeVersion: string): number | undefined {
	const major = /^(\d{1,9})\./.exec(runtimeVersion)?.[1];
	return major === undefined ? undefined : Number(major);
}

export function matchesRuntimeMajor(runtimeVersion: string, runtime: RuntimeFilter): boolean {
	return runtime.major === undefined || runtimeMajor(runtimeVersion) === runtime.major;
}

/** A full run also answers for an essential one, since it measures every essential benchmark. */
export function runMatches(
	run: Pick<RunSummary, 'rocksdbJsVersion' | 'runtime' | 'suite'>,
	version: string,
	mode: BenchmarkMode,
	runtime: RuntimeFilter
): boolean {
	return (
		run.rocksdbJsVersion === version &&
		run.runtime.name === runtime.name &&
		matchesRuntimeMajor(run.runtime.version, runtime) &&
		(mode === 'essential' || run.suite.mode === 'full')
	);
}

export type SubmittedResult =
	| { id: string; workloadHash: string; status: 'ok' }
	| { id: string; workloadHash: string; status: 'skipped'; reason: string };

/**
 * Why `results` is not a complete run of `manifest` in `mode` for release `version`, or an empty
 * list when it is: every benchmark of the mode exactly once with the manifest's workload hash, a
 * feature skip exactly where the release lacks a required feature, and any other skip only on a
 * benchmark that declares a `skipIf`, with a reason that is not blank.
 */
export function completenessProblems(
	manifest: RuleManifest,
	mode: BenchmarkMode,
	version: string,
	results: readonly SubmittedResult[]
): string[] {
	const problems: string[] = [];
	const expected = new Map(benchmarksForMode(manifest, mode).map((b) => [b.id, b]));
	const seen = new Set<string>();
	for (const result of results) {
		const benchmark = expected.get(result.id);
		if (!benchmark) {
			problems.push(`${result.id}: not in suite ${mode} mode`);
			continue;
		}
		if (seen.has(result.id)) {
			problems.push(`${result.id}: reported more than once`);
			continue;
		}
		seen.add(result.id);
		if (result.workloadHash !== benchmark.workloadHash) {
			problems.push(`${result.id}: workload hash differs from the manifest`);
		}
		const missing = missingFeatures(manifest.features, benchmark.requires, version);
		if (missing.length > 0) {
			if (result.status !== 'skipped' || result.reason !== featureMissingReason(missing)) {
				problems.push(`${result.id}: must be skipped as ${featureMissingReason(missing)}`);
			}
		} else if (result.status === 'skipped') {
			if (result.reason.startsWith(FEATURE_MISSING)) {
				problems.push(`${result.id}: release ${version} has every feature it requires`);
			} else if (!benchmark.skippable) {
				problems.push(`${result.id}: declares no skipIf, so it cannot be skipped`);
			} else if (result.reason.trim() === '') {
				problems.push(`${result.id}: skipped without a reason`);
			}
		}
	}
	for (const id of expected.keys()) {
		if (!seen.has(id)) {
			problems.push(`${id}: missing`);
		}
	}
	return problems;
}
