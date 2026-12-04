import { randomBytes } from 'node:crypto';
import { renameSync, rmSync, writeFileSync } from 'node:fs';

/** Writes `path` through a temporary sibling and a rename, so a reader never sees a partial file. */
export function writeFileAtomic(path: string, contents: string, mode: number = 0o644): void {
	const temp = `${path}.${randomBytes(6).toString('hex')}.tmp`;
	try {
		writeFileSync(temp, contents, { mode, flag: 'wx' });
		renameSync(temp, path);
	} catch (error) {
		rmSync(temp, { force: true });
		throw error;
	}
}
