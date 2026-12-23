import {
	bandPath,
	formatNumber,
	labelIndexes,
	linearScale,
	linePath,
	nearestIndex,
	niceTicks,
	pointPositions,
} from '../../web/chart.js';
import {
	commonReleases,
	compareRows,
	coverageNote,
	parseState,
	profileLabel,
	ratio,
	resolveSelection,
	stateToSearch,
} from '../../web/model.js';
import assert from 'node:assert';
import { suite, test } from 'node:test';

const HASH_A = 'a'.repeat(64);
const HASH_B = 'b'.repeat(64);

function point(version: string, median: number) {
	return { version, runs: 1, hz: { median, min: median, max: median }, rme: 1, p99: 1 };
}

suite('chart helpers', () => {
	test('axis labels include both endpoints without crowding the last one', () => {
		assert.deepStrictEqual(labelIndexes(0), []);
		assert.deepStrictEqual(labelIndexes(1), [0]);
		assert.deepStrictEqual(labelIndexes(6), [0, 1, 2, 3, 4, 5]);
		assert.deepStrictEqual(labelIndexes(32), [0, 6, 12, 19, 25, 31]);
		for (let count = 2; count <= 200; count++) {
			const indexes = labelIndexes(count);
			assert.strictEqual(indexes[0], 0);
			assert.strictEqual(indexes.at(-1), count - 1);
			const every = Math.ceil(count / 6);
			assert.ok(
				indexes.slice(1).every((index, i) => index - indexes[i] >= every),
				`${count}: ${indexes}`
			);
		}
	});

	test('ticks are round, cover the maximum and terminate at the edges of the number range', () => {
		assert.deepStrictEqual(niceTicks(950), [0, 250, 500, 750, 1000]);
		assert.deepStrictEqual(niceTicks(0), [0, 1]);
		for (const max of [Number.MAX_VALUE, Number.MIN_VALUE, Infinity, NaN, -5]) {
			const ticks = niceTicks(max);
			assert.ok(ticks.length >= 2 && ticks.length <= 11, `${max}: ${ticks}`);
			assert.ok(ticks.every(Number.isFinite), `${max}: ${ticks}`);
		}
	});

	test('a zero-width domain maps to the middle of the range', () => {
		assert.strictEqual(linearScale([5, 5], [0, 100])(5), 50);
		assert.strictEqual(linearScale([0, 10], [100, 0])(5), 50);
	});

	test('one release sits in the middle; several are evenly spaced', () => {
		assert.deepStrictEqual(pointPositions(1, [0, 100]), [50]);
		assert.deepStrictEqual(pointPositions(3, [0, 100]), [0, 50, 100]);
		assert.deepStrictEqual(pointPositions(0, [0, 100]), []);
	});

	test('paths contain only finite coordinates', () => {
		assert.strictEqual(
			linePath([
				[0, 1],
				[NaN, 2],
				[3, 4],
				[5, 6],
			]),
			'M0 1M3 4L5 6'
		);
		assert.strictEqual(
			bandPath(
				[
					[0, 1],
					[2, 1],
				],
				[
					[0, 3],
					[2, 3],
				]
			),
			'M0 1L2 1L2 3L0 3Z'
		);
		assert.strictEqual(
			bandPath(
				[
					[0, 1],
					[2, Infinity],
				],
				[
					[0, 3],
					[2, 3],
				]
			),
			''
		);
		assert.strictEqual(bandPath([[0, 1]], [[0, 3]]), '');
	});

	test('nearest position and number formatting', () => {
		assert.strictEqual(nearestIndex([0, 50, 100], 70), 1);
		assert.strictEqual(formatNumber(1234.5), '1,230');
		assert.strictEqual(formatNumber(123_456), '123.5K');
		assert.strictEqual(formatNumber(Infinity), '—');
	});
});

suite('URL state', () => {
	test('round-trips a compare view and drops malformed parameters', () => {
		const state = {
			view: 'compare',
			a: { profile: HASH_A, runtime: { name: 'node', major: 24 } },
			b: { profile: HASH_B, runtime: { name: 'bun', major: 1 } },
			release: '2.16.1',
		};
		assert.deepStrictEqual(parseState(stateToSearch(state)), state);
		assert.deepStrictEqual(parseState('?view=x&profile=<b>&runtime=deno-1&release=latest'), {
			view: 'trends',
			a: { profile: undefined, runtime: undefined },
			b: { profile: undefined, runtime: undefined },
			release: undefined,
		});
	});

	test('a stale profile or runtime falls back to one that exists', () => {
		const profiles = [
			{ profileHash: HASH_A, runtimes: [{ name: 'node', major: 24, runs: 1 }] },
			{ profileHash: HASH_B, runtimes: [{ name: 'bun', major: 1, runs: 1 }] },
		];
		const missing = { profile: 'c'.repeat(64), runtime: { name: 'node', major: 22 } };
		assert.strictEqual(resolveSelection(missing, profiles)?.profile.profileHash, HASH_A);
		assert.strictEqual(resolveSelection(missing, profiles, HASH_B)?.profile.profileHash, HASH_B);
		assert.deepStrictEqual(
			resolveSelection({ profile: HASH_A, runtime: undefined }, profiles)?.runtime,
			{
				name: 'node',
				major: 24,
			}
		);
		assert.strictEqual(resolveSelection(missing, []), undefined);
	});
});

suite('compare', () => {
	const seriesA = {
		benchmarks: [
			{
				id: 'get',
				series: [
					{ workloadHash: HASH_A, points: [point('2.15.0', 100), point('2.16.1', 100)] },
					{ workloadHash: HASH_B, points: [point('2.16.1', 0)] },
				],
			},
			{ id: 'scan', series: [{ workloadHash: HASH_A, points: [point('2.16.1', 10)] }] },
		],
	};
	const seriesB = {
		benchmarks: [
			{
				id: 'get',
				series: [
					{ workloadHash: HASH_A, points: [point('2.16.1', 150)] },
					{ workloadHash: HASH_B, points: [point('2.16.1', 5)] },
				],
			},
			{ id: 'scan', series: [{ workloadHash: 'c'.repeat(64), points: [point('2.16.1', 20)] }] },
		],
	};

	test('pairs only the same benchmark and workload at one release, fastest B first', () => {
		const rows = compareRows(seriesA, seriesB, '2.16.1');
		assert.deepStrictEqual(
			rows.map((row) => [row.label, row.ratio]),
			[
				[`get (${HASH_A.slice(0, 8)})`, 1.5],
				[`get (${HASH_B.slice(0, 8)})`, null],
			]
		);
	});

	test('common releases, newest first', () => {
		assert.deepStrictEqual(commonReleases(seriesA, seriesB), ['2.16.1']);
	});

	test('a ratio over zero is unavailable', () => {
		assert.strictEqual(ratio(0, 5), null);
		assert.strictEqual(ratio(Number.MIN_VALUE, Number.MAX_VALUE), null);
		assert.strictEqual(ratio(2, 3), 1.5);
	});
});

suite('labels', () => {
	test('a profile label from its machine, or its hash without one', () => {
		const machine = {
			os: 'darwin',
			arch: 'arm64',
			libc: null,
			cpuModel: 'Apple M3 Max',
			cpuCores: 16,
			memoryBytes: 64 * 1024 ** 3,
			storage: { fsType: 'apfs', device: 'internal' },
		};
		assert.strictEqual(
			profileLabel({ profileHash: HASH_A, machine }),
			'Apple M3 Max · 16 cores · 64 GiB · darwin arm64 · internal apfs'
		);
		assert.strictEqual(
			profileLabel({ profileHash: HASH_A, machine: null }),
			'Profile aaaaaaaaaaaa'
		);
	});

	test('a coverage note only when truncated', () => {
		assert.strictEqual(coverageNote({ truncated: false, coveredFrom: null }), undefined);
		assert.match(
			coverageNote({ truncated: true, coveredFrom: '2026-12-03T12:00:00.000Z' }) ?? '',
			/^Newest runs only, back to Dec 3, 2026$/
		);
		assert.strictEqual(coverageNote({ truncated: true, coveredFrom: null }), 'Newest runs only');
	});
});
