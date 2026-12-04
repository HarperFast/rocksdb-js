import { randomBytes } from 'node:crypto';
import { linkSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

function isAlive(pid: number): boolean {
	if (!Number.isInteger(pid) || pid <= 0) {
		return false;
	}
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code === 'EPERM';
	}
}

function errorCode(error: unknown): string | undefined {
	return (error as NodeJS.ErrnoException).code;
}

/** Creates `path` holding `pid`; the link publishes it complete, so no reader sees it empty. */
function publish(path: string, pid: string): boolean {
	const temp = `${path}.${randomBytes(6).toString('hex')}.tmp`;
	writeFileSync(temp, pid);
	try {
		linkSync(temp, path);
		return true;
	} catch (error) {
		if (errorCode(error) === 'EEXIST') {
			return false;
		}
		throw error;
	} finally {
		rmSync(temp, { force: true });
	}
}

function heldError(pid: string): Error {
	return new Error(`Another rocksdb-js-bench run (pid ${pid}) is using this machine`);
}

/**
 * Allows one benchmark run per machine: two would share the release cache and, worse, measure each
 * other. A lock left by a process that is no longer running is taken over. Returns the release.
 */
export function acquireRunLock(dir: string): () => void {
	mkdirSync(dir, { recursive: true });
	const path = join(dir, 'run.lock');
	const pid = String(process.pid);
	for (let attempt = 0; attempt < 5; attempt++) {
		if (publish(path, pid)) {
			return () => {
				try {
					if (readFileSync(path, 'utf8') === pid) {
						rmSync(path, { force: true });
					}
				} catch {
					// Taken over or removed already; nothing of ours to release.
				}
			};
		}
		let holder: string;
		try {
			holder = readFileSync(path, 'utf8');
		} catch (error) {
			if (errorCode(error) === 'ENOENT') {
				continue;
			}
			throw error;
		}
		if (isAlive(Number(holder))) {
			throw heldError(holder);
		}
		// Move the dead holder's lock aside. If another run replaced it in the meantime, what was
		// moved is that run's live lock: put it back and step aside.
		const tombstone = `${path}.${randomBytes(6).toString('hex')}.dead`;
		try {
			renameSync(path, tombstone);
		} catch (error) {
			if (errorCode(error) === 'ENOENT') {
				continue;
			}
			throw error;
		}
		const moved = readFileSync(tombstone, 'utf8');
		if (moved !== holder) {
			try {
				linkSync(tombstone, path);
			} catch {
				// A third run already holds the lock.
			}
			rmSync(tombstone, { force: true });
			throw heldError(moved);
		}
		rmSync(tombstone, { force: true });
	}
	throw new Error(`Could not acquire ${path}`);
}
