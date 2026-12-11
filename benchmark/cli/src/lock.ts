import { writeNewFileSynced } from './fs.ts';
import { randomBytes } from 'node:crypto';
import { linkSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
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

/** Creates `path` holding `pid`; the link publishes it complete, so no reader sees it empty. */
function publish(path: string, pid: string): boolean {
	const temp = `${path}.${randomBytes(6).toString('hex')}.tmp`;
	try {
		// Synced first: a power loss after the link must not leave an empty lock every run refuses.
		writeNewFileSynced(temp, pid, 0o644);
		try {
			linkSync(temp, path);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
				return false;
			}
			throw error;
		}
		return true;
	} finally {
		try {
			rmSync(temp, { force: true });
		} catch {}
	}
}

/**
 * Allows one benchmark run per cache directory, because two would measure each other. A lock whose
 * holder is gone is not taken over automatically, because concurrent takeovers can leave two runs
 * holding it; the error names the file to delete. Returns the release.
 */
export function acquireRunLock(dir: string): () => void {
	mkdirSync(dir, { recursive: true });
	const path = join(dir, 'run.lock');
	const pid = String(process.pid);
	for (let attempt = 0; attempt < 3; attempt++) {
		if (publish(path, pid)) {
			let released = false;
			return () => {
				if (released) {
					return;
				}
				try {
					if (readFileSync(path, 'utf8') === pid) {
						rmSync(path);
					}
					released = true;
				} catch (error) {
					if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
						released = true;
					} else {
						console.warn(`Could not release ${path}: ${(error as Error).message}`);
					}
				}
			};
		}
		let holder: string;
		try {
			holder = readFileSync(path, 'utf8');
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
				continue;
			}
			throw error;
		}
		if (isAlive(Number(holder))) {
			throw new Error(`Another rocksdb-js-bench run (pid ${holder}) holds ${path}`);
		}
		throw new Error(
			`A rocksdb-js-bench run (pid ${holder}) exited without releasing ${path}; delete it if no other run is in progress`
		);
	}
	throw new Error(`Could not acquire ${path}`);
}
