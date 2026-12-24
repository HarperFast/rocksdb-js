import { runRecord, runSummary, statusKeys, statusPrefix, visibleOrder } from '../../lib/runs.ts';
import { resultDocument } from '../fixtures.ts';
import assert from 'node:assert';
import { suite, test } from 'node:test';

suite('runRecord', () => {
	test('stores the read statistics of each ok result and the hashed machine fields', () => {
		const document = resultDocument();
		document.machine.cpuModel = '  Test CPU ';
		const ok = document.results[0];
		assert.strictEqual(ok.status, 'ok');
		ok.throughput.mean = 1234.5;
		ok.throughput.rme = 1.5;
		ok.latency.p99 = 0.25;
		const record = runRecord('id', 7, 'alice', document, 1000);
		assert.deepStrictEqual(record.results[0], {
			id: ok.id,
			workloadHash: ok.workloadHash,
			status: 'ok',
			stats: { hz: 1234.5, rme: 1.5, p99: 0.25 },
		});
		assert.deepStrictEqual(record.results[2], {
			id: 'get > future',
			workloadHash: document.results[2].workloadHash,
			status: 'skipped',
			reason: 'feature-missing:futureFeature',
		});
		assert.deepStrictEqual(record.machine, {
			os: 'linux',
			arch: 'x64',
			libc: 'glibc',
			cpuModel: 'Test CPU',
			cpuCores: 8,
			memoryBytes: 16 * 1024 ** 3,
			storage: { fsType: 'ext4', device: 'internal' },
		});
		assert.strictEqual(record.visibleOrder, visibleOrder(false, 1000, 'id'));
		assert.deepStrictEqual(
			{ statusOrder: record.statusOrder, statusMajorOrder: record.statusMajorOrder },
			statusKeys(record, false)
		);
	});
});

suite('visibleOrder', () => {
	test('a visibility prefix, the zero-padded time, then the id', () => {
		assert.strictEqual(visibleOrder(false, 1000, 'abc'), '1:000000000001000:abc');
		assert.strictEqual(visibleOrder(true, 1000, 'abc'), '0:000000000001000:abc');
		assert.strictEqual(
			runRecord('id', 7, 'alice', resultDocument(), 1000).visibleOrder,
			'1:000000000001000:id'
		);
	});

	test('runs submitted at the same time order by id', () => {
		assert.deepStrictEqual(
			[visibleOrder(false, 1000, 'b'), visibleOrder(false, 1000, 'a')].sort(),
			['1:000000000001000:a', '1:000000000001000:b']
		);
	});
});

suite('statusKeys', () => {
	const run = (id: string, submittedAt: number, extra: Record<string, unknown> = {}) => ({
		githubId: 7,
		rocksdbJsVersion: '2.1.0',
		runtimeName: 'node' as const,
		runtimeMajor: 24,
		submittedAt,
		id,
		...extra,
	});
	const keys = [
		statusKeys(run('a', 2), false),
		statusKeys(run('a', 10), false),
		statusKeys(run('b', 10), false),
		statusKeys(run('c', 30, { runtimeMajor: 22 }), false),
		statusKeys(run('z', 9_000_000_000_000), true),
		statusKeys(run('a', 20, { rocksdbJsVersion: '2.1.00' }), false),
		statusKeys(run('a', 20, { runtimeName: 'bun' }), false),
		statusKeys(run('a', 20, { githubId: 70 }), false),
	];
	const newestFirst = (prefix: string, field: 'statusOrder' | 'statusMajorOrder') =>
		keys
			.map((key) => key[field])
			.filter((key) => key.startsWith(prefix))
			.sort()
			.reverse();

	test('statusOrder groups visible runs of one account, release and runtime, newest first', () => {
		assert.deepStrictEqual(
			newestFirst(statusPrefix(7, '2.1.0', 'node', undefined), 'statusOrder'),
			[keys[3].statusOrder, keys[2].statusOrder, keys[1].statusOrder, keys[0].statusOrder]
		);
	});

	test('statusMajorOrder narrows the group to one runtime major', () => {
		assert.deepStrictEqual(newestFirst(statusPrefix(7, '2.1.0', 'node', 24), 'statusMajorOrder'), [
			keys[2].statusMajorOrder,
			keys[1].statusMajorOrder,
			keys[0].statusMajorOrder,
		]);
	});
});

suite('runSummary', () => {
	test('keeps the status contract: no statistics, machine or ordering key', () => {
		const summary = runSummary(runRecord('id', 7, 'alice', resultDocument(), 1000));
		assert.deepStrictEqual(Object.keys(summary).sort(), [
			'login',
			'profileHash',
			'results',
			'rocksdbJsVersion',
			'runId',
			'runtime',
			'submittedAt',
			'suite',
		]);
		assert.deepStrictEqual(summary.results[0], {
			id: 'get > one',
			workloadHash: summary.results[0].workloadHash,
			status: 'ok',
		});
	});
});
