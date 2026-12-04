import { acquireRunLock } from '../src/lock.ts';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

describe('acquireRunLock', () => {
	let dir: string;

	beforeEach(() => {
		dir = mkdtempSync(join(tmpdir(), 'rocksdb-js-bench-lock-'));
	});

	afterEach(() => {
		if (dir) {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('allows one run at a time and releases', () => {
		const release = acquireRunLock(dir);
		expect(() => acquireRunLock(dir)).toThrow(new RegExp(`pid ${process.pid}`));
		release();
		expect(existsSync(join(dir, 'run.lock'))).toBe(false);
		acquireRunLock(dir)();
	});

	it('refuses a lock whose holder is gone and names the file to delete', () => {
		// Far above any real pid, so nothing holds it.
		writeFileSync(join(dir, 'run.lock'), '2147483646');
		expect(() => acquireRunLock(dir)).toThrow(/exited without releasing .*run\.lock/);
		rmSync(join(dir, 'run.lock'));
		acquireRunLock(dir)();
	});

	it('ignores a second release once a later run holds the lock', () => {
		const releaseFirst = acquireRunLock(dir);
		releaseFirst();
		const releaseSecond = acquireRunLock(dir);
		releaseFirst();
		expect(existsSync(join(dir, 'run.lock'))).toBe(true);
		releaseSecond();
	});
});
