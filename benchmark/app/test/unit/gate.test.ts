import { ApiError } from '../../lib/errors.ts';
import { createGate } from '../../lib/gate.ts';
import assert from 'node:assert';
import { suite, test } from 'node:test';

function deferred() {
	let resolve!: () => void;
	const promise = new Promise<void>((done) => (resolve = done));
	return { promise, resolve };
}

const isBusy = (error: unknown) =>
	error instanceof ApiError && error.statusCode === 503 && error.code === 'busy';

const roomy = { running: 2, queued: 1, perSubject: 10, maxWaitMs: 60_000 };

suite('createGate', () => {
	test('runs at most the limit at once, queues the rest in order, and refuses past the queue', async () => {
		const gate = createGate(roomy);
		const blockers = [deferred(), deferred(), deferred()];
		let active = 0;
		let peak = 0;
		const order: number[] = [];
		const task = (index: number) =>
			gate.run('x', async () => {
				active++;
				peak = Math.max(peak, active);
				await blockers[index].promise;
				order.push(index);
				active--;
				return index;
			});
		const results = [task(0), task(1), task(2)];
		await assert.rejects(
			gate.run('x', async () => 3),
			isBusy
		);
		blockers[1].resolve();
		blockers[0].resolve();
		blockers[2].resolve();
		assert.deepStrictEqual(await Promise.all(results), [0, 1, 2]);
		assert.strictEqual(peak, 2);
		assert.deepStrictEqual(order, [1, 0, 2]);
		assert.strictEqual(await gate.run('x', async () => 'free'), 'free');
	});

	test('a failing task releases its slot', async () => {
		const gate = createGate({ ...roomy, running: 1, queued: 0 });
		await assert.rejects(
			gate.run('a', async () => Promise.reject(new Error('boom'))),
			/boom/
		);
		assert.strictEqual(await gate.run('a', async () => 1), 1);
	});

	test('a queued task that waits past the bound is refused and gives up its place', async () => {
		const gate = createGate({ ...roomy, running: 1, queued: 2, maxWaitMs: 20 });
		const blocker = deferred();
		const holding = gate.run('x', () => blocker.promise);
		await assert.rejects(
			gate.run('x', async () => 'late'),
			isBusy
		);
		const queued = gate.run('x', async () => 'next');
		blocker.resolve();
		await holding;
		assert.strictEqual(await queued, 'next');
	});

	test('a waiter whose bound passed before its timer could run is refused at handoff', async () => {
		const gate = createGate({ ...roomy, running: 1, queued: 2, maxWaitMs: 20 });
		const blocker = deferred();
		const holding = gate.run('x', () => blocker.promise);
		const late = gate.run('x', async () => 'late');
		// Hold the thread past the bound so the waiter's timer cannot fire before the slot frees.
		const end = performance.now() + 40;
		while (performance.now() < end) {}
		blocker.resolve();
		await holding;
		await assert.rejects(late, isBusy);
		assert.strictEqual(await gate.run('x', async () => 'free'), 'free');
	});

	test('one subject holds at most its share; others still queue', async () => {
		const gate = createGate({ ...roomy, running: 1, queued: 5, perSubject: 2 });
		const blocker = deferred();
		const first = gate.run('a', () => blocker.promise);
		const second = gate.run('a', async () => 'a2');
		await assert.rejects(
			gate.run('a', async () => 'a3'),
			isBusy
		);
		const other = gate.run('b', async () => 'b');
		blocker.resolve();
		await first;
		assert.deepStrictEqual(await Promise.all([second, other]), ['a2', 'b']);
		assert.strictEqual(await gate.run('a', async () => 'again'), 'again');
	});
});
