import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

function isAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code === 'EPERM';
	}
}

/**
 * Allows one benchmark run per machine: two would share the release cache and, worse, measure each
 * other. A lock left by a process that is no longer running is taken over. Returns the release.
 */
export function acquireRunLock(dir: string): () => void {
	mkdirSync(dir, { recursive: true });
	const path = join(dir, 'run.lock');
	const pid = String(process.pid);
	for (let attempt = 0; attempt < 3; attempt++) {
		try {
			writeFileSync(path, pid, { flag: 'wx' });
			return () => {
				try {
					if (readFileSync(path, 'utf8') === pid) {
						rmSync(path, { force: true });
					}
				} catch {
					// Already gone.
				}
			};
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
				throw error;
			}
		}
		let holder = Number.NaN;
		try {
			holder = Number(readFileSync(path, 'utf8'));
		} catch {
			// Released between our create and read; try again.
		}
		if (Number.isInteger(holder) && holder > 0 && isAlive(holder)) {
			throw new Error(`Another rocksdb-js-bench run (pid ${holder}) is using this machine`);
		}
		rmSync(path, { force: true });
	}
	throw new Error(`Could not acquire ${path}`);
}
