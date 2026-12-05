import { runChild, stopActiveChild } from '../src/child.ts';
import { describe, expect, it } from 'vitest';

describe('runChild', () => {
	it('captures piped stderr and reports the exit code', async () => {
		const outcome = await runChild(
			process.execPath,
			['-e', 'process.stderr.write("boom"); process.exit(3)'],
			{ stdio: ['ignore', 'ignore', 'pipe'] },
			30_000
		);
		expect(outcome).toMatchObject({ code: 3, timedOut: false, stderr: 'boom' });
	});

	it('kills a child that outlives its deadline', async () => {
		const outcome = await runChild(
			process.execPath,
			['-e', 'setInterval(() => {}, 1000)'],
			{ stdio: 'ignore' },
			200
		);
		expect(outcome).toMatchObject({ timedOut: true, signal: 'SIGKILL' });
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
		await expect(running).resolves.toMatchObject({ signal: 'SIGKILL', timedOut: false });
		await expect(stopActiveChild(10_000)).resolves.toBe(true);
	});
});
