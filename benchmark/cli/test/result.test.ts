import type { Manifest } from '../src/manifest.ts';
import { assembleResults, type RawResult } from '../src/result.ts';
import { describe, expect, it } from 'vitest';

const stats = {
	aad: 1,
	critical: 1.96,
	df: 9,
	mad: 1,
	max: 3,
	mean: 2,
	min: 1,
	moe: 0.1,
	p50: 2,
	p75: 2,
	p99: 3,
	p995: 3,
	p999: 3,
	rme: 0.5,
	samplesCount: 10,
	sd: 0.5,
	sem: 0.1,
	variance: 0.25,
};

const manifest: Manifest = {
	schemaVersion: 1,
	package: '@harperfast/rocksdb-js-bench',
	version: '0.1.0',
	minimumVersion: '2.0.0',
	features: { getMany: '>=2.15.0' },
	vitest: '5.1.1',
	tinybench: '6.2.5',
	benchmarks: [
		{
			id: 'a > get',
			file: 'a.bench.mjs',
			mode: 'essential',
			kind: 'single',
			requires: [],
			skippable: false,
			workloadHash: 'h1',
		},
		{
			id: 'a > many',
			file: 'a.bench.mjs',
			mode: 'essential',
			kind: 'single',
			requires: ['getMany'],
			skippable: false,
			workloadHash: 'h2',
		},
		{
			id: 'a > zstd',
			file: 'a.bench.mjs',
			mode: 'full',
			kind: 'single',
			requires: [],
			skippable: true,
			workloadHash: 'h3',
		},
	],
};

const passed = (id: string): RawResult => ({
	id,
	state: 'passed',
	latency: stats,
	throughput: stats,
});

describe('assembleResults', () => {
	it('records feature-missing skips without requiring a result', () => {
		expect(assembleResults(manifest, 'essential', [], [passed('a > get')])).toEqual([
			{ id: 'a > get', workloadHash: 'h1', status: 'ok', latency: stats, throughput: stats },
			{ id: 'a > many', workloadHash: 'h2', status: 'skipped', reason: 'feature-missing:getMany' },
		]);
	});

	it('keeps a runtime skip reason and ignores benchmarks outside the mode', () => {
		const results = assembleResults(
			manifest,
			'full',
			['getMany'],
			[
				passed('a > get'),
				passed('a > many'),
				{ id: 'a > zstd', state: 'skipped', note: 'unsupported-by-build' },
			]
		);
		expect(results.map((result) => result.status)).toEqual(['ok', 'ok', 'skipped']);
		expect(results[2]).toMatchObject({ reason: 'unsupported-by-build' });

		expect(
			assembleResults(
				manifest,
				'essential',
				['getMany'],
				[passed('a > get'), passed('a > many'), { id: 'a > zstd', state: 'skipped' }]
			)
		).toHaveLength(2);
	});

	it('fails the run when a benchmark failed, is missing, or was skipped without a reason', () => {
		expect(() =>
			assembleResults(
				manifest,
				'essential',
				['getMany'],
				[passed('a > get'), { id: 'a > many', state: 'failed', errors: ['boom'] }]
			)
		).toThrow(/a > many.*boom/);
		expect(() => assembleResults(manifest, 'essential', ['getMany'], [passed('a > get')])).toThrow(
			/did not run/
		);
		expect(() =>
			assembleResults(
				manifest,
				'essential',
				['getMany'],
				[passed('a > get'), { id: 'a > many', state: 'skipped' }]
			)
		).toThrow(/a > many/);
		expect(() =>
			assembleResults(
				manifest,
				'full',
				['getMany'],
				[passed('a > get'), passed('a > many'), { id: 'a > zstd', state: 'skipped', note: ' ' }]
			)
		).toThrow(/a > zstd/);
	});

	it('fails the run when a benchmark without a declared skipIf skipped', () => {
		expect(() =>
			assembleResults(
				manifest,
				'essential',
				['getMany'],
				[passed('a > get'), { id: 'a > many', state: 'skipped', note: 'unsupported-by-build' }]
			)
		).toThrow(/a > many/);
	});

	it('fails the run when it reports a benchmark the manifest does not list', () => {
		expect(() =>
			assembleResults(manifest, 'essential', [], [passed('a > get'), passed('b > other')])
		).toThrow(/b > other/);
	});

	it('rejects non-finite statistics', () => {
		const result = { ...passed('a > get'), latency: { ...stats, mean: Number.NaN } };
		expect(() => assembleResults(manifest, 'essential', [], [result])).toThrow(/non-finite mean/);
	});
});
