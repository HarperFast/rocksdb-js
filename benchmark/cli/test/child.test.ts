import { runChild, stopActiveChild } from '../src/child.ts';
import { describe, expect, it } from 'vitest';

describe('runChild', () => {
	it('reports the exit code', async () => {
		const outcome = await runChild(
			process.execPath,
			['-e', 'process.exit(3)'],
			{ stdio: 'ignore' },
			30_000
		);
		expect(outcome).toEqual({ code: 3, signal: null, timedOut: false });
	});

	it('resolves when the child exits even if a process it started holds its stdio open', async () => {
		const script =
			"require('child_process').spawn(process.execPath, ['-e', 'setTimeout(() => {}, 3000)'], { stdio: 'inherit' }).unref()";
		const started = Date.now();
		const outcome = await runChild(
			process.execPath,
			['-e', script],
			{ stdio: ['ignore', 'ignore', 'pipe'] },
			30_000
		);
		expect(outcome.code).toBe(0);
		expect(Date.now() - started).toBeLessThan(2500);
	});

	it('kills a child that outlives its deadline', async () => {
		const outcome = await runChild(
			process.execPath,
			['-e', 'setInterval(() => {}, 1000)'],
			{ stdio: 'ignore' },
			200
		);
		expect(outcome.timedOut).toBe(true);
		expect(outcome.code).not.toBe(0);
	});
});

describe('stopActiveChild', () => {
	it('resolves only after the running child has exited', async () => {
		const running = runChild(
			process.execPath,
			['-e', 'setInterval(() => {}, 1000)'],
			{ stdio: 'ignore' },
			30_000
		);
		await expect(stopActiveChild(10_000)).resolves.toBe(true);
		await expect(running).resolves.toMatchObject({ timedOut: false });
		await expect(stopActiveChild(10_000)).resolves.toBe(true);
	});
});
