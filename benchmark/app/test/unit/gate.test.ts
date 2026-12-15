import { ApiError } from '../../lib/errors.ts';
import { createGate } from '../../lib/gate.ts';
import assert from 'node:assert';
import { suite, test } from 'node:test';

function deferred() {
	let resolve!: () => void;
	const promise = new Promise<void>((done) => (resolve = done));
	return { promise, resolve };
}

suite('createGate', () => {
	test('runs at most the limit at once, queues the rest in order, and refuses past the queue', async () => {
		const gate = createGate(2, 1, 60_000);
		const blockers = [deferred(), deferred(), deferred()];
		let active = 0;
		let peak = 0;
		const order: number[] = [];
		const task = (index: number) =>
			gate.run(async () => {
				active++;
				peak = Math.max(peak, active);
				await blockers[index].promise;
				order.push(index);
				active--;
				return index;
			});
		const results = [task(0), task(1), task(2)];
		await assert.rejects(
			gate.run(async () => 3),
			(error) => error instanceof ApiError && error.statusCode === 503 && error.code === 'busy'
		);
		blockers[1].resolve();
		blockers[0].resolve();
		blockers[2].resolve();
		assert.deepStrictEqual(await Promise.all(results), [0, 1, 2]);
		assert.strictEqual(peak, 2);
		assert.deepStrictEqual(order, [1, 0, 2]);
		assert.strictEqual(await gate.run(async () => 'free'), 'free');
	});

	test('a failing task releases its slot', async () => {
		const gate = createGate(1, 0, 60_000);
		await assert.rejects(
			gate.run(async () => Promise.reject(new Error('boom'))),
			/boom/
		);
		assert.strictEqual(await gate.run(async () => 1), 1);
	});

	test('a queued task that waits past the bound is refused and gives up its place', async () => {
		const gate = createGate(1, 2, 20);
		const blocker = deferred();
		const holding = gate.run(() => blocker.promise);
		await assert.rejects(
			gate.run(async () => 'late'),
			(error) => error instanceof ApiError && error.statusCode === 503
		);
		const queued = gate.run(async () => 'next');
		blocker.resolve();
		await holding;
		assert.strictEqual(await queued, 'next');
	});
});
