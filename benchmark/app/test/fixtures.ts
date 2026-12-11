/** A synthetic suite manifest and a result document that is a complete run of it. */
import type { ResultDocument, Statistics } from '../lib/documents.ts';
import { computeProfileHash, prebuildName, type RuleManifest } from '../shared/rules.ts';
import { createHash } from 'node:crypto';

export const SUITE_VERSION = '0.1.0';
export const RELEASE_VERSION = '2.16.1';

export function hash(text: string): string {
	return createHash('sha256').update(text).digest('hex');
}

export function suiteManifest(version = SUITE_VERSION): RuleManifest & Record<string, unknown> {
	return {
		schemaVersion: 1,
		package: '@harperfast/rocksdb-js-bench',
		version,
		minimumVersion: '2.0.0',
		features: { getMany: '>=2.15.0', futureFeature: '>=9.0.0' },
		vitest: '5.1.2',
		tinybench: '6.2.5',
		benchmarks: [
			{
				id: 'get > one',
				mode: 'essential',
				requires: [],
				skippable: false,
				workloadHash: hash('one'),
			},
			{
				id: 'get > many',
				mode: 'essential',
				requires: ['getMany'],
				skippable: false,
				workloadHash: hash('many'),
			},
			{
				id: 'get > future',
				mode: 'essential',
				requires: ['futureFeature'],
				skippable: false,
				workloadHash: hash('future'),
			},
			{ id: 'scan > all', mode: 'full', requires: [], skippable: true, workloadHash: hash('scan') },
		],
	};
}

export function statistics(): Statistics {
	return {
		aad: 0.01,
		critical: 1.96,
		df: 99,
		mad: 0.01,
		max: 0.2,
		mean: 0.1,
		min: 0.05,
		moe: 0.002,
		p50: 0.1,
		p75: 0.12,
		p99: 0.18,
		p995: 0.19,
		p999: 0.2,
		rme: 2,
		samplesCount: 100,
		sd: 0.02,
		sem: 0.002,
		variance: 0.0004,
	};
}

export const INTEGRITY = {
	root: `sha512-${Buffer.from('root').toString('base64')}`,
	prebuild: `sha512-${Buffer.from('prebuild').toString('base64')}`,
};

/** A complete essential run of `suiteManifest()` for release 2.16.1 on Linux x64 glibc. */
export function resultDocument(): ResultDocument {
	const machine = {
		os: 'linux',
		arch: 'x64',
		libc: 'glibc' as const,
		cpuModel: 'Test CPU',
		cpuCores: 8,
		memoryBytes: 16 * 1024 ** 3,
		storage: { fsType: 'ext4', device: 'internal' as const },
	};
	return {
		schemaVersion: 1,
		rocksdbJs: {
			version: RELEASE_VERSION,
			integrity: INTEGRITY.root,
			prebuild: {
				name: prebuildName(machine),
				version: RELEASE_VERSION,
				integrity: INTEGRITY.prebuild,
			},
			dependencies: {
				msgpackr: {
					version: '2.1.4',
					integrity: `sha512-${Buffer.from('msgpackr').toString('base64')}`,
				},
			},
			rocksdb: '11.14.0',
			features: ['getMany'],
		},
		suite: { package: '@harperfast/rocksdb-js-bench', version: SUITE_VERSION, mode: 'essential' },
		runtime: { name: 'node', version: '24.16.0' },
		machine: {
			...machine,
			profileHash: computeProfileHash(machine),
			machineId: '4f0c1a5e-8f53-4c3a-9b2a-6f1d2e3c4b5a',
			osRelease: '6.1.0',
			power: { onAC: true, lowPowerMode: false },
		},
		results: [
			{
				id: 'get > one',
				workloadHash: hash('one'),
				status: 'ok',
				latency: statistics(),
				throughput: statistics(),
			},
			{
				id: 'get > many',
				workloadHash: hash('many'),
				status: 'ok',
				latency: statistics(),
				throughput: statistics(),
			},
			{
				id: 'get > future',
				workloadHash: hash('future'),
				status: 'skipped',
				reason: 'feature-missing:futureFeature',
			},
		],
		startedAt: '2026-12-01T12:00:00.000Z',
		durationMs: 60_000,
	};
}
