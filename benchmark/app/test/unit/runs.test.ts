import { runRecord, runSummary, visibleOrder } from '../../lib/runs.ts';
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
	});
});

suite('visibleOrder', () => {
	test('sorts every visible run above every hidden one, then by time, then by id', () => {
		const keys = [
			visibleOrder(true, 9_000_000_000_000, 'z'),
			visibleOrder(false, 2, 'a'),
			visibleOrder(false, 10, 'a'),
			visibleOrder(false, 10, 'b'),
			visibleOrder(true, 1, 'a'),
		];
		assert.deepStrictEqual([...keys].sort().reverse(), [
			keys[3],
			keys[2],
			keys[1],
			keys[0],
			keys[4],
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
