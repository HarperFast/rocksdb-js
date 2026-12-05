import { randomBytes } from 'node:crypto';
import { closeSync, fsyncSync, openSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';

/**
 * Writes `path` through a synced temporary sibling and a rename, so a reader never sees a partial
 * file and a result survives power loss once this returns.
 */
export function writeFileAtomic(path: string, contents: string, mode: number = 0o644): void {
	const temp = `${path}.${randomBytes(6).toString('hex')}.tmp`;
	try {
		const fd = openSync(temp, 'wx', mode);
		try {
			writeFileSync(fd, contents);
			fsyncSync(fd);
		} finally {
			closeSync(fd);
		}
		renameSync(temp, path);
	} catch (error) {
		try {
			rmSync(temp, { force: true });
		} catch {}
		throw error;
	}
	syncDirectory(dirname(path));
}

/**
 * Best effort: Windows cannot open a directory, and some filesystems (exFAT, FUSE, network mounts)
 * reject syncing one. The file is already in place, so neither is a reason to report failure.
 */
function syncDirectory(dir: string): void {
	if (process.platform === 'win32') {
		return;
	}
	try {
		const fd = openSync(dir, 'r');
		try {
			fsyncSync(fd);
		} finally {
			closeSync(fd);
		}
	} catch {}
}
