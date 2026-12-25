import type { RunSummary } from '../src/contract.ts';
import type { Manifest } from '../src/manifest.ts';
import { assembleResults, type BenchmarkResult, type RawResult } from '../src/result.ts';
import {
	benchmarksForMode,
	completenessProblems,
	computeProfileHash,
	featureMissingReason,
	featuresFor,
	missingFeatures,
	prebuildName,
	runMatches,
	runtimeMajor,
	type SubmittedResult,
} from '../src/rules.ts';
import { describe, expect, it } from 'vitest';

const stats = Object.fromEntries(
	[
		'aad',
		'critical',
		'df',
		'mad',
		'max',
		'mean',
		'min',
		'moe',
		'p50',
		'p75',
		'p99',
		'p995',
		'p999',
		'rme',
		'samplesCount',
		'sd',
		'sem',
		'variance',
	].map((key) => [key, 1])
);

const benchmark = (
	id: string,
	mode: 'essential' | 'full',
	requires: string[] = [],
	skippable = false
): Manifest['benchmarks'][number] => ({
	id,
	file: 'a.bench.mjs',
	mode,
	kind: 'single',
	requires,
	skippable,
	workloadHash: `h-${id}`,
});

const manifest: Manifest = {
	schemaVersion: 1,
	package: '@harperfast/rocksdb-js-bench',
	version: '0.1.0',
	minimumVersion: '2.0.0',
	features: { getMany: '>=2.15.0' },
	vitest: '5.1.2',
	tinybench: '6.2.5',
	benchmarks: [
		benchmark('get', 'essential'),
		benchmark('many', 'essential', ['getMany']),
		benchmark('zstd', 'full', [], true),
		benchmark('put', 'full'),
	],
};

describe('feature rules', () => {
	it('resolves features from a table by release', () => {
		expect(featuresFor(manifest.features, '2.14.0')).toEqual([]);
		expect(featuresFor(manifest.features, '2.15.0')).toEqual(['getMany']);
	});

	it('counts a feature the table does not know as missing', () => {
		expect(missingFeatures(manifest.features, ['getMany', 'teleport'], '2.15.0')).toEqual([
			'teleport',
		]);
		expect(missingFeatures(manifest.features, ['getMany', 'teleport'], '2.14.0')).toEqual([
			'getMany',
			'teleport',
		]);
		expect(featureMissingReason(['getMany', 'teleport'])).toBe('feature-missing:getMany,teleport');
	});

	it('selects the benchmarks of a mode', () => {
		expect(benchmarksForMode(manifest, 'essential').map((entry) => entry.id)).toEqual([
			'get',
			'many',
		]);
		expect(benchmarksForMode(manifest, 'full')).toHaveLength(4);
	});
});

describe('prebuildName', () => {
	it('names the platform package, defaulting Linux to glibc', () => {
		expect(prebuildName({ os: 'darwin', arch: 'arm64', libc: null })).toBe(
			'@harperfast/rocksdb-js-darwin-arm64'
		);
		expect(prebuildName({ os: 'linux', arch: 'x64', libc: 'musl' })).toBe(
			'@harperfast/rocksdb-js-linux-x64-musl'
		);
		expect(prebuildName({ os: 'linux', arch: 'arm64', libc: null })).toBe(
			'@harperfast/rocksdb-js-linux-arm64-glibc'
		);
		expect(prebuildName({ os: 'win32', arch: 'x64', libc: null })).toBe(
			'@harperfast/rocksdb-js-win32-x64'
		);
	});
});

describe('computeProfileHash', () => {
	it('is stable, since submitted runs are keyed by it', () => {
		expect(
			computeProfileHash({
				os: 'linux',
				arch: 'x64',
				libc: 'musl',
				cpuModel: ' AMD EPYC 7763 ',
				cpuCores: 16,
				memoryBytes: 64 * 1024 ** 3,
				storage: { fsType: 'ext4', device: 'unknown' },
			})
		).toBe('d12008a9b56573f95829f3a111c44b476400f209828fe1bc9c83d90b5d1a8b80');
	});
});

describe('runtimeMajor', () => {
	it('reads the leading major of any version the schema admits', () => {
		expect(runtimeMajor('24.11.1')).toBe(24);
		expect(runtimeMajor('24.01.0')).toBe(24);
		expect(runtimeMajor('1.3.4-canary.1')).toBe(1);
		expect(runtimeMajor('v24.0.0')).toBeUndefined();
	});
});

describe('runMatches', () => {
	const run: Pick<RunSummary, 'rocksdbJsVersion' | 'runtime' | 'suite'> = {
		rocksdbJsVersion: '2.15.0',
		runtime: { name: 'node', version: '24.1.0' },
		suite: { version: '0.1.0', mode: 'essential' },
	};

	it('matches the release, runtime and major version', () => {
		expect(runMatches(run, '2.15.0', 'essential', { name: 'node', major: 24 })).toBe(true);
		expect(runMatches(run, '2.15.0', 'essential', { name: 'node' })).toBe(true);
		expect(runMatches(run, '2.14.0', 'essential', { name: 'node' })).toBe(false);
		expect(runMatches(run, '2.15.0', 'essential', { name: 'node', major: 22 })).toBe(false);
		expect(runMatches(run, '2.15.0', 'essential', { name: 'bun' })).toBe(false);
	});

	it('counts a full run for essential but not an essential run for full', () => {
		const full = { ...run, suite: { version: '0.1.0', mode: 'full' as const } };
		expect(runMatches(full, '2.15.0', 'essential', { name: 'node' })).toBe(true);
		expect(runMatches(full, '2.15.0', 'full', { name: 'node' })).toBe(true);
		expect(runMatches(run, '2.15.0', 'full', { name: 'node' })).toBe(false);
	});
});

describe('completenessProblems', () => {
	const version = '2.14.0';
	const passed = (id: string): RawResult => ({
		id,
		state: 'passed',
		latency: stats,
		throughput: stats,
	});
	// What `run` submits for a release that lacks getMany, with zstd skipped by its skipIf.
	const assembled: BenchmarkResult[] = assembleResults(
		manifest,
		'full',
		featuresFor(manifest.features, version),
		[passed('get'), { id: 'zstd', state: 'skipped', note: 'unsupported-by-build' }, passed('put')]
	);
	const mutate = (change: (results: SubmittedResult[]) => SubmittedResult[]) =>
		completenessProblems(
			manifest,
			'full',
			version,
			change(assembled.map((result) => ({ ...result })))
		);

	it('accepts what assembleResults produces', () => {
		expect(assembled.map((result) => result.status)).toEqual(['ok', 'skipped', 'skipped', 'ok']);
		expect(completenessProblems(manifest, 'full', version, assembled)).toEqual([]);
	});

	it('accepts an essential run, with the feature present', () => {
		const results = assembleResults(
			manifest,
			'essential',
			featuresFor(manifest.features, '2.15.0'),
			[passed('get'), passed('many')]
		);
		expect(completenessProblems(manifest, 'essential', '2.15.0', results)).toEqual([]);
	});

	it.each<[string, (results: SubmittedResult[]) => SubmittedResult[], RegExp]>([
		[
			'a wrong workload hash',
			(results) => results.map((r) => (r.id === 'get' ? { ...r, workloadHash: 'x' } : r)),
			/^get: workload hash/,
		],
		['a missing benchmark', (results) => results.filter((r) => r.id !== 'put'), /^put: missing$/],
		[
			'a duplicate benchmark',
			(results) => [...results, results[0]],
			/^get: reported more than once$/,
		],
		[
			'an unknown benchmark',
			(results) => [...results, { id: 'other', workloadHash: 'h', status: 'ok' }],
			/^other: not in suite full mode$/,
		],
		[
			'a wrong feature-skip reason',
			(results) =>
				results.map((r) =>
					r.id === 'many' ? { ...r, status: 'skipped', reason: 'feature-missing:other' } : r
				),
			/^many: must be skipped as feature-missing:getMany$/,
		],
		[
			'a measurement of a benchmark whose feature is missing',
			(results) =>
				results.map((r) =>
					r.id === 'many' ? { id: r.id, workloadHash: r.workloadHash, status: 'ok' } : r
				),
			/^many: must be skipped/,
		],
		[
			'a skip on a benchmark that declares no skipIf',
			(results) =>
				results.map((r) =>
					r.id === 'put'
						? { id: r.id, workloadHash: r.workloadHash, status: 'skipped', reason: 'no' }
						: r
				),
			/^put: declares no skipIf/,
		],
		[
			'a feature skip on a skippable benchmark whose features are present',
			(results) =>
				results.map((r) =>
					r.id === 'zstd' ? { ...r, status: 'skipped', reason: 'feature-missing:getMany' } : r
				),
			/^zstd: release 2.14.0 has every feature/,
		],
		[
			'a blank skip reason',
			(results) => results.map((r) => (r.id === 'zstd' ? { ...r, reason: ' \t' } : r)),
			/^zstd: skipped without a reason$/,
		],
	])('reports exactly one problem for %s', (_, change, problem) => {
		const problems = mutate(change);
		expect(problems).toHaveLength(1);
		expect(problems[0]).toMatch(problem);
	});
});
