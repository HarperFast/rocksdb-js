import {
	compareVersions,
	MAX_READ_RESULTS,
	MAX_READ_RUNS,
	MAX_SERIES_BYTES,
	median,
	parseSeriesQuery,
	readProfiles,
	readSeries,
	scanWindow,
	type SeriesQuery,
	type WindowRow,
} from '../../lib/dashboard.ts';
import { ApiError } from '../../lib/errors.ts';
import { runRecord, type RunRecordResult } from '../../lib/runs.ts';
import { hash, resultDocument } from '../fixtures.ts';
import assert from 'node:assert';
import { suite, test } from 'node:test';

const PROFILE = resultDocument().machine.profileHash;
const QUERY: SeriesQuery = { profileHash: PROFILE, runtime: 'node', runtimeMajor: 24 };

function ok(id: string, hz: number, workload = id): RunRecordResult {
	return { id, workloadHash: hash(workload), status: 'ok', stats: { hz, rme: 1, p99: 2 } };
}

function row(id: string, submittedAt: number, overrides: Partial<WindowRow> = {}): WindowRow {
	const record = runRecord(id, 7, 'alice', resultDocument(), submittedAt);
	return { ...record, results: [ok('get > one', 100)], ...overrides };
}

async function* rows(list: WindowRow[]): AsyncIterable<WindowRow> {
	yield* list;
}

function parameters(values: Record<string, string>) {
	const search = new URLSearchParams(values);
	return { get: (name: string) => search.get(name) };
}

const invalidRequest = (error: unknown) =>
	error instanceof ApiError && error.statusCode === 400 && error.code === 'invalid-request';

suite('parseSeriesQuery', () => {
	const valid = { profileHash: PROFILE, runtime: 'node', runtimeMajor: '24' };

	test('accepts the three required parameters', () => {
		assert.deepStrictEqual(parseSeriesQuery(parameters(valid)), QUERY);
		assert.strictEqual(
			parseSeriesQuery(parameters({ ...valid, runtimeMajor: '0' })).runtimeMajor,
			0
		);
		assert.strictEqual(
			parseSeriesQuery(parameters({ ...valid, runtimeMajor: '999999999' })).runtimeMajor,
			999999999
		);
	});

	for (const [name, change] of Object.entries<Record<string, string>>({
		'an uppercase hash': { profileHash: PROFILE.toUpperCase() },
		'a short hash': { profileHash: PROFILE.slice(1) },
		'another runtime': { runtime: 'deno' },
		'a signed major': { runtimeMajor: '+24' },
		'a negative major': { runtimeMajor: '-1' },
		'a fractional major': { runtimeMajor: '24.5' },
		'a leading zero': { runtimeMajor: '024' },
		'a ten-digit major': { runtimeMajor: '1000000000' },
		'an empty major': { runtimeMajor: '' },
	})) {
		test(`refuses ${name}`, () => {
			assert.throws(() => parseSeriesQuery(parameters({ ...valid, ...change })), invalidRequest);
		});
	}

	test('refuses a missing parameter', () => {
		for (const name of Object.keys(valid)) {
			const partial: Record<string, string> = { ...valid };
			delete partial[name];
			assert.throws(() => parseSeriesQuery(parameters(partial)), invalidRequest);
		}
	});
});

async function offered(list: WindowRow[], take = (_row: WindowRow) => true) {
	const ids: string[] = [];
	const scan = await scanWindow(rows(list), (row) => {
		if (!take(row)) {
			return false;
		}
		ids.push(row.id);
		return true;
	});
	return { ids, ...scan };
}

suite('scanWindow', () => {
	test('skips a row whose hidden disagrees with its visible key', async () => {
		const scan = await offered([
			row('a', 3),
			row('b', 2, { hidden: true }),
			row('c', 1, { hidden: undefined as unknown as boolean }),
			row('d', 0),
		]);
		assert.deepStrictEqual(scan.ids, ['a', 'd']);
		assert.strictEqual(scan.truncated, false);
		assert.strictEqual(scan.oldest?.submittedAt, 0);
	});

	test('a skipped row still spends the result budget it was decoded against', async () => {
		const results = Array.from({ length: 2000 }, (_, i) => ok(`b${i}`, 1));
		const stale = Array.from({ length: MAX_READ_RESULTS / 2000 }, (_, i) =>
			row(`s${i}`, 1000 - i, { hidden: true, results })
		);
		const scan = await offered([...stale, row('late', 0)]);
		assert.deepStrictEqual(scan.ids, []);
		assert.strictEqual(scan.truncated, true);
	});

	test('a skipped lookahead row still reports the window as cut short', async () => {
		const list = Array.from({ length: MAX_READ_RUNS }, (_, i) => row(`r${i}`, MAX_READ_RUNS - i));
		const scan = await offered([...list, row('stale', 0, { hidden: true })]);
		assert.strictEqual(scan.ids.length, MAX_READ_RUNS);
		assert.strictEqual(scan.truncated, true);
	});

	test('a window of exactly the row budget is complete; one more row truncates it', async () => {
		const exact = Array.from({ length: MAX_READ_RUNS }, (_, i) => row(`r${i}`, MAX_READ_RUNS - i));
		assert.strictEqual((await offered(exact)).truncated, false);
		const over = await offered([...exact, row('extra', 0)]);
		assert.strictEqual(over.truncated, true);
		assert.strictEqual(over.ids.length, MAX_READ_RUNS);
		assert.strictEqual(over.oldest?.submittedAt, 1);
	});

	test('stops before a row that would pass the result budget', async () => {
		const results = Array.from({ length: 2000 }, (_, i) => ok(`b${i}`, 1));
		const fit = MAX_READ_RESULTS / 2000;
		const list = Array.from({ length: fit + 1 }, (_, i) => row(`r${i}`, 1000 - i, { results }));
		const scan = await offered(list);
		assert.strictEqual(scan.ids.length, fit);
		assert.strictEqual(scan.truncated, true);
	});

	test('stops at a row the consumer refuses, covering what it was offered before', async () => {
		const scan = await offered([row('a', 3), row('b', 2), row('c', 1)], (r) => r.id !== 'c');
		assert.deepStrictEqual(scan.ids, ['a', 'b']);
		assert.strictEqual(scan.truncated, true);
		assert.strictEqual(scan.oldest?.submittedAt, 2);
	});

	test('closes the source when it stops early', async () => {
		for (const take of [() => false, () => true]) {
			let closed = false;
			async function* source(): AsyncIterable<WindowRow> {
				try {
					for (let i = 0; i <= MAX_READ_RUNS + 5; i++) {
						yield row(`r${i}`, 10_000 - i);
					}
				} finally {
					closed = true;
				}
			}
			await scanWindow(source(), take);
			assert.ok(closed);
		}
	});

	test(
		'releases each offered row while the source is still open',
		{ skip: !globalThis.gc },
		async () => {
			const references: WeakRef<WindowRow>[] = [];
			let alive = -1;
			async function* source(): AsyncIterable<WindowRow> {
				for (let i = 0; i < 20; i++) {
					const created = row(`r${i}`, 100 - i);
					references.push(new WeakRef(created));
					yield created;
				}
				await new Promise((resolve) => setImmediate(resolve));
				globalThis.gc!();
				alive = references.slice(0, -1).filter((reference) => reference.deref()).length;
			}
			await scanWindow(source(), () => true);
			assert.strictEqual(alive, 0);
		}
	);
});

suite('readProfiles', () => {
	test('groups runs by profile with runtimes, newest first, and allowlists the machine', async () => {
		const other = 'f'.repeat(64);
		const response = await readProfiles(
			rows([
				row('a', 3000, { runtimeMajor: 22 }),
				row('b', 2000, { profileHash: other, machine: undefined as never }),
				row('c', 1000),
				row('d', 500, { runtimeName: 'bun', runtimeMajor: 1 }),
			])
		);
		assert.deepStrictEqual(response, {
			profiles: [
				{
					profileHash: PROFILE,
					machine: {
						os: 'linux',
						arch: 'x64',
						libc: 'glibc',
						cpuModel: 'Test CPU',
						cpuCores: 8,
						memoryBytes: 16 * 1024 ** 3,
						storage: { fsType: 'ext4', device: 'internal' },
					},
					runs: 3,
					lastSubmittedAt: new Date(3000).toISOString(),
					runtimes: [
						{ name: 'bun', major: 1, runs: 1 },
						{ name: 'node', major: 24, runs: 1 },
						{ name: 'node', major: 22, runs: 1 },
					],
				},
				{
					profileHash: other,
					machine: null,
					runs: 1,
					lastSubmittedAt: new Date(2000).toISOString(),
					runtimes: [{ name: 'node', major: 24, runs: 1 }],
				},
			],
			truncated: false,
			coveredFrom: null,
		});
	});

	test('a stored machine field outside the allowlist never leaves', async () => {
		const record = row('a', 1);
		const machine = { ...record.machine, machineId: 'secret' } as never;
		const response = await readProfiles(rows([{ ...record, machine }]));
		assert.ok(!JSON.stringify(response).includes('secret'));
	});

	test('a truncated window reports the oldest run it took', async () => {
		const list = Array.from({ length: MAX_READ_RUNS + 1 }, (_, i) => row(`r${i}`, 10_000 - i));
		const response = await readProfiles(rows(list));
		assert.strictEqual(response.truncated, true);
		assert.strictEqual(response.coveredFrom, new Date(10_000 - MAX_READ_RUNS + 1).toISOString());
	});

	test('an empty window', async () => {
		assert.deepStrictEqual(await readProfiles(rows([])), {
			profiles: [],
			truncated: false,
			coveredFrom: null,
		});
	});
});

suite('readSeries', () => {
	test('aggregates per benchmark, workload and release, ordered by release', async () => {
		const response = await readSeries(
			rows([
				row('a', 6, { rocksdbJsVersion: '2.16.1', results: [ok('get', 300), ok('scan', 5)] }),
				row('b', 5, { rocksdbJsVersion: '2.16.1', results: [ok('get', 100)] }),
				row('c', 4, { rocksdbJsVersion: '2.10.0', results: [ok('get', 50, 'old')] }),
				row('d', 3, {
					rocksdbJsVersion: '2.9.0',
					results: [ok('get', 40, 'old'), ok('get', 1, 'x')],
				}),
				row('e', 2, {
					rocksdbJsVersion: '2.16.1',
					results: [{ id: 'get', workloadHash: hash('get'), status: 'skipped', reason: 'no' }],
				}),
				row('f', 1, { rocksdbJsVersion: '2.16.1', runtimeMajor: 22, results: [ok('get', 9)] }),
			]),
			QUERY
		);
		assert.strictEqual(response.truncated, false);
		assert.strictEqual(response.coveredFrom, null);
		assert.deepStrictEqual(
			response.benchmarks.map((b) => b.id),
			['get', 'scan']
		);
		const [current, old, other] = response.benchmarks[0].series;
		assert.strictEqual(current.workloadHash, hash('get'));
		assert.deepStrictEqual(current.points, [
			{ version: '2.16.1', runs: 2, hz: { median: 200, min: 100, max: 300 }, rme: 1, p99: 2 },
		]);
		assert.strictEqual(old.workloadHash, hash('old'));
		assert.deepStrictEqual(
			old.points.map((p) => p.version),
			['2.9.0', '2.10.0']
		);
		assert.strictEqual(other.workloadHash, hash('x'));
	});

	test('on a shared newest release, the more recently run workload comes first', async () => {
		for (const [newer, older] of [
			['a', 'z'],
			['z', 'a'],
		]) {
			const response = await readSeries(
				rows([
					row('n', 2, { results: [ok('get', 1, newer)] }),
					row('o', 1, { results: [ok('get', 1, older)] }),
				]),
				QUERY
			);
			assert.deepStrictEqual(
				response.benchmarks[0].series.map((line) => line.workloadHash),
				[hash(newer), hash(older)]
			);
		}
	});

	test('a backfill of an older release does not make its workload current', async () => {
		const response = await readSeries(
			rows([
				row('backfill', 3, { rocksdbJsVersion: '1.0.0', results: [ok('get', 1, 'old')] }),
				row('new', 2, { rocksdbJsVersion: '2.0.0', results: [ok('get', 1, 'new')] }),
				row('old', 1, { rocksdbJsVersion: '2.0.0', results: [ok('get', 1, 'old')] }),
			]),
			QUERY
		);
		assert.deepStrictEqual(
			response.benchmarks[0].series.map((line) => line.workloadHash),
			[hash('new'), hash('old')]
		);
	});

	test('ignores results without stats, as rows from before the dashboard have', async () => {
		const legacy = { id: 'get', workloadHash: hash('get'), status: 'ok' } as RunRecordResult;
		const response = await readSeries(rows([row('a', 1, { results: [legacy] })]), QUERY);
		assert.deepStrictEqual(response.benchmarks, []);
	});

	test('a truncated window reports its oldest run even when no matching run is that old', async () => {
		const list = Array.from({ length: MAX_READ_RUNS + 1 }, (_, i) =>
			row(`r${i}`, 10_000 - i, i === 0 ? {} : { runtimeMajor: 22 })
		);
		const response = await readSeries(rows(list), QUERY);
		assert.strictEqual(response.truncated, true);
		assert.strictEqual(response.coveredFrom, new Date(10_000 - MAX_READ_RUNS + 1).toISOString());
	});

	test('takes whole runs until the next would pass the byte budget', async () => {
		const results = Array.from({ length: 2000 }, (_, i) => ok(`${i}`.padStart(512, 'x'), 1));
		const list = Array.from({ length: 40 }, (_, i) =>
			row(`r${i}`, 1000 - i, { rocksdbJsVersion: `2.${i}.0`, results })
		);
		const response = await readSeries(rows(list), QUERY);
		assert.strictEqual(response.truncated, true);
		const taken = response.benchmarks[0].series[0].points.length;
		assert.ok(taken >= 1 && taken < 40);
		for (const benchmark of response.benchmarks) {
			assert.strictEqual(benchmark.series[0].points.length, taken);
		}
		assert.strictEqual(response.coveredFrom, new Date(1000 - taken + 1).toISOString());
		assert.ok(Buffer.byteLength(JSON.stringify(response)) <= MAX_SERIES_BYTES);
	});
});

suite('median', () => {
	test('odd and even counts', () => {
		assert.strictEqual(median([3, 1, 2]), 2);
		assert.strictEqual(median([4, 1, 3, 2]), 2.5);
	});

	test('neither overflows nor underflows at the edges of the admitted range', () => {
		assert.strictEqual(median([Number.MAX_VALUE, Number.MAX_VALUE]), Number.MAX_VALUE);
		assert.strictEqual(median([Number.MIN_VALUE, Number.MIN_VALUE]), Number.MIN_VALUE);
		assert.strictEqual(median([0, 0]), 0);
	});
});

suite('compareVersions', () => {
	test('orders releases numerically, then anything else after them in code-unit order', () => {
		const versions = ['10.0.0', 'b', '2.10.0', '2.9.0', 'a', '2.9.10'];
		assert.deepStrictEqual(versions.sort(compareVersions), [
			'2.9.0',
			'2.9.10',
			'2.10.0',
			'10.0.0',
			'a',
			'b',
		]);
	});
});
