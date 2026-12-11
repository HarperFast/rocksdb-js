import type { BenchmarkMode } from './harness/registry.ts';
import type { Machine } from './machine.ts';
import { benchmarksForMode, type Manifest } from './manifest.ts';

/** The prefix of a skipped result's reason when the release lacks a feature it requires. */
export const FEATURE_MISSING = 'feature-missing:';

/** Tinybench's statistics for one dimension (latency in ms, throughput in ops/s), without samples. */
export interface Statistics {
	aad: number;
	critical: number;
	df: number;
	mad: number;
	max: number;
	mean: number;
	min: number;
	moe: number;
	p50: number;
	p75: number;
	p99: number;
	p995: number;
	p999: number;
	rme: number;
	samplesCount: number;
	sd: number;
	sem: number;
	variance: number;
}

const STATISTIC_KEYS: readonly (keyof Statistics)[] = [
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
];

export type BenchmarkResult =
	| {
			id: string;
			workloadHash: string;
			status: 'ok';
			latency: Statistics;
			throughput: Statistics;
	  }
	| { id: string; workloadHash: string; status: 'skipped'; reason: string };

export interface ResultDocument {
	schemaVersion: 1;
	rocksdbJs: {
		version: string;
		integrity: string;
		prebuild: { name: string; version: string; integrity: string };
		dependencies: Record<string, { version: string; integrity: string }>;
		rocksdb: string;
		features: string[];
	};
	suite: { package: string; version: string; mode: BenchmarkMode };
	runtime: { name: 'node' | 'bun'; version: string };
	machine: Machine;
	results: BenchmarkResult[];
	startedAt: string;
	durationMs: number;
}

export interface RawResult {
	id: string;
	state: 'passed' | 'skipped' | 'failed' | 'pending';
	note?: string;
	errors?: string[];
	latency?: Record<string, number>;
	throughput?: Record<string, number>;
}

export interface RawRun {
	runtime: { name: 'node' | 'bun'; version: string };
	versions: { rocksdbJs: string | undefined; rocksdb: string | undefined };
	measurement: { vitest: string; tinybench: string };
	results: RawResult[];
}

function pickStatistics(id: string, raw: Record<string, number> | undefined): Statistics {
	const statistics = {} as Statistics;
	for (const key of STATISTIC_KEYS) {
		const value = raw?.[key];
		if (typeof value !== 'number' || !Number.isFinite(value)) {
			throw new Error(`Benchmark "${id}" reported a non-finite ${key}`);
		}
		statistics[key] = value;
	}
	return statistics;
}

/**
 * Builds the result list for `mode` from the manifest, so every expected benchmark is accounted
 * for. A benchmark whose required feature the release lacks is skipped without having run; every
 * other one must have passed, or been skipped with a reason by a `skipIf` the manifest declares.
 * Anything else fails the whole run.
 */
export function assembleResults(
	manifest: Manifest,
	mode: BenchmarkMode,
	features: readonly string[],
	raw: readonly RawResult[]
): BenchmarkResult[] {
	const available = new Set(features);
	const byId = new Map(raw.map((result) => [result.id, result]));
	const expected = benchmarksForMode(manifest, mode);
	const expectedIds = new Set(expected.map((benchmark) => benchmark.id));
	// A benchmark outside the mode is registered as a skipped test; anything else unexpected means
	// the suites and the manifest disagree.
	const unexpected = raw.filter(
		(result) => !expectedIds.has(result.id) && result.state !== 'skipped'
	);
	if (unexpected.length > 0) {
		throw new Error(
			`Run reported benchmarks missing from the manifest: ${unexpected.map((result) => result.id).join(', ')}`
		);
	}
	return expected.map((benchmark) => {
		const { id, workloadHash } = benchmark;
		const missing = benchmark.requires.filter((feature) => !available.has(feature));
		if (missing.length > 0) {
			return {
				id,
				workloadHash,
				status: 'skipped',
				reason: `${FEATURE_MISSING}${missing.join(',')}`,
			};
		}
		const result = byId.get(id);
		if (result?.state === 'passed') {
			return {
				id,
				workloadHash,
				status: 'ok',
				latency: pickStatistics(id, result.latency),
				throughput: pickStatistics(id, result.throughput),
			};
		}
		if (result?.state === 'skipped' && result.note && benchmark.skippable) {
			return { id, workloadHash, status: 'skipped', reason: result.note };
		}
		const detail = result?.errors?.join('; ') || (result ? result.state : 'did not run');
		throw new Error(`Benchmark "${id}" did not complete: ${detail}`);
	});
}

const statisticsSchema = {
	type: 'object',
	required: [...STATISTIC_KEYS],
	additionalProperties: false,
	properties: Object.fromEntries(STATISTIC_KEYS.map((key) => [key, { type: 'number' }])),
};

const integrity = { type: 'string', pattern: '^sha512-[A-Za-z0-9+/]+={0,2}$' };
// npm records older packages with weaker digests.
const anyIntegrity = { type: 'string', pattern: '^sha(1|256|384|512)-[A-Za-z0-9+/]+={0,2}$' };
const stableVersion = { type: 'string', pattern: '^\\d+\\.\\d+\\.\\d+$' };

/** JSON Schema (draft 2020-12) for `ResultDocument`. The site keeps a synced copy. */
export const resultDocumentSchema: Record<string, unknown> = {
	$schema: 'https://json-schema.org/draft/2020-12/schema',
	$id: 'https://github.com/HarperFast/rocksdb-js/benchmark/cli/result.v1.json',
	type: 'object',
	additionalProperties: false,
	required: [
		'schemaVersion',
		'rocksdbJs',
		'suite',
		'runtime',
		'machine',
		'results',
		'startedAt',
		'durationMs',
	],
	properties: {
		schemaVersion: { const: 1 },
		rocksdbJs: {
			type: 'object',
			additionalProperties: false,
			required: ['version', 'integrity', 'prebuild', 'dependencies', 'rocksdb', 'features'],
			properties: {
				version: stableVersion,
				integrity,
				prebuild: {
					type: 'object',
					additionalProperties: false,
					required: ['name', 'version', 'integrity'],
					properties: {
						name: { type: 'string', pattern: '^@harperfast/rocksdb-js-[a-z0-9-]+$' },
						version: stableVersion,
						integrity,
					},
				},
				dependencies: {
					type: 'object',
					maxProperties: 256,
					propertyNames: { maxLength: 256 },
					additionalProperties: {
						type: 'object',
						additionalProperties: false,
						required: ['version', 'integrity'],
						properties: { version: { type: 'string', maxLength: 64 }, integrity: anyIntegrity },
					},
				},
				rocksdb: { type: 'string', maxLength: 32 },
				features: { type: 'array', items: { type: 'string', maxLength: 64 }, maxItems: 64 },
			},
		},
		suite: {
			type: 'object',
			additionalProperties: false,
			required: ['package', 'version', 'mode'],
			properties: {
				package: { const: '@harperfast/rocksdb-js-bench' },
				version: stableVersion,
				mode: { enum: ['essential', 'full'] },
			},
		},
		runtime: {
			type: 'object',
			additionalProperties: false,
			required: ['name', 'version'],
			properties: {
				name: { enum: ['node', 'bun'] },
				version: { type: 'string', pattern: '^\\d+\\.\\d+\\.\\d+' },
			},
		},
		machine: {
			type: 'object',
			additionalProperties: false,
			required: [
				'profileHash',
				'machineId',
				'os',
				'osRelease',
				'arch',
				'libc',
				'cpuModel',
				'cpuCores',
				'memoryBytes',
				'storage',
				'power',
			],
			properties: {
				profileHash: { type: 'string', pattern: '^[0-9a-f]{64}$' },
				machineId: { type: 'string', format: 'uuid' },
				os: { type: 'string', maxLength: 32 },
				osRelease: { type: 'string', maxLength: 64 },
				arch: { type: 'string', maxLength: 32 },
				libc: { enum: ['glibc', 'musl', null] },
				cpuModel: { type: 'string', maxLength: 256 },
				cpuCores: { type: 'integer', minimum: 1, maximum: 4096 },
				memoryBytes: { type: 'integer', minimum: 1 },
				storage: {
					type: 'object',
					additionalProperties: false,
					required: ['fsType', 'device'],
					properties: {
						fsType: { type: 'string', maxLength: 32 },
						device: { enum: ['internal', 'external', 'unknown'] },
					},
				},
				power: {
					type: 'object',
					additionalProperties: false,
					required: ['onAC', 'lowPowerMode'],
					properties: {
						onAC: { type: ['boolean', 'null'] },
						lowPowerMode: { type: ['boolean', 'null'] },
					},
				},
			},
		},
		results: {
			type: 'array',
			maxItems: 2000,
			items: {
				oneOf: [
					{
						type: 'object',
						additionalProperties: false,
						required: ['id', 'workloadHash', 'status', 'latency', 'throughput'],
						properties: {
							id: { type: 'string', maxLength: 512 },
							workloadHash: { type: 'string', pattern: '^[0-9a-f]{64}$' },
							status: { const: 'ok' },
							latency: statisticsSchema,
							throughput: statisticsSchema,
						},
					},
					{
						type: 'object',
						additionalProperties: false,
						required: ['id', 'workloadHash', 'status', 'reason'],
						properties: {
							id: { type: 'string', maxLength: 512 },
							workloadHash: { type: 'string', pattern: '^[0-9a-f]{64}$' },
							status: { const: 'skipped' },
							reason: { type: 'string', maxLength: 256 },
						},
					},
				],
			},
		},
		startedAt: { type: 'string', format: 'date-time' },
		durationMs: { type: 'integer', minimum: 0 },
	},
};
