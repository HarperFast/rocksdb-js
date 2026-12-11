import { runChild, stopActiveChild } from '../src/child.ts';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';

function isAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

describe('runChild', () => {
	it('runs one child at a time and frees the slot before the caller resumes', async () => {
		const first = runChild(process.execPath, ['-e', ''], { stdio: 'ignore' }, 30_000);
		await expect(
			runChild(process.execPath, ['-e', ''], { stdio: 'ignore' }, 30_000)
		).rejects.toThrow(/still running/);
		await first;
		await expect(
			runChild(process.execPath, ['-e', ''], { stdio: 'ignore' }, 30_000)
		).resolves.toMatchObject({ code: 0 });
	});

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

	it.skipIf(process.platform === 'win32')(
		'kills processes the child started, not only the child',
		async () => {
			const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-child-'));
			const pidFile = join(dir, 'grandchild.pid');
			let grandchild = 0;
			const script = `const c = require('child_process').spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' }); require('fs').writeFileSync(${JSON.stringify(pidFile)}, String(c.pid)); setInterval(() => {}, 1000);`;
			try {
				const running = runChild(process.execPath, ['-e', script], { stdio: 'ignore' }, 30_000);
				for (let i = 0; i < 100 && !grandchild; i++) {
					await delay(50);
					try {
						grandchild = Number(readFileSync(pidFile, 'utf8'));
					} catch {}
				}
				expect(grandchild).toBeGreaterThan(0);
				await expect(stopActiveChild(10_000)).resolves.toBe(true);
				await running;
				for (let i = 0; i < 40 && isAlive(grandchild); i++) {
					await delay(50);
				}
				expect(isAlive(grandchild)).toBe(false);
			} finally {
				if (grandchild && isAlive(grandchild)) {
					process.kill(grandchild, 'SIGKILL');
				}
				rmSync(dir, { recursive: true, force: true });
			}
		}
	);

	it.skipIf(process.platform === 'win32')(
		'kills what is left of the group when the child exits on its own',
		async () => {
			const dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-child-'));
			const pidFile = join(dir, 'grandchild.pid');
			const script = `const c = require('child_process').spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' }); require('fs').writeFileSync(${JSON.stringify(pidFile)}, String(c.pid)); process.exit(0);`;
			let grandchild = 0;
			try {
				const outcome = await runChild(
					process.execPath,
					['-e', script],
					{ stdio: 'ignore' },
					30_000
				);
				expect(outcome.code).toBe(0);
				grandchild = Number(readFileSync(pidFile, 'utf8'));
				expect(isAlive(grandchild)).toBe(false);
			} finally {
				if (grandchild && isAlive(grandchild)) {
					process.kill(grandchild, 'SIGKILL');
				}
				rmSync(dir, { recursive: true, force: true });
			}
		}
	);
});
