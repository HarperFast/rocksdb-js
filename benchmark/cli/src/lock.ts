import { randomBytes } from 'node:crypto';
import { linkSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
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
	writeFileSync(temp, pid);
	try {
		linkSync(temp, path);
		return true;
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === 'EEXIST') {
			return false;
		}
		throw error;
	} finally {
		try {
			rmSync(temp, { force: true });
		} catch {}
	}
}

/**
 * Allows one benchmark run per cache directory: two would measure each other, and a run removes installs
 * left in the cache directory on the assumption that no other run owns them. A lock whose holder is gone is not taken over automatically, because concurrent takeovers
 * can leave two runs holding it; the error names the file to delete. Returns the release.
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
			throw new Error(`Another rocksdb-js-bench run (pid ${holder}) is using this machine`);
		}
		throw new Error(
			`A rocksdb-js-bench run (pid ${holder}) exited without releasing ${path}; delete it if no other run is in progress`
		);
	}
	throw new Error(`Could not acquire ${path}`);
}
