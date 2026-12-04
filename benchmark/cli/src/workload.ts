import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { dirname, relative, resolve, sep } from 'node:path';

const RELATIVE_IMPORT =
	/(?:import|export)\s[^'"]*?from\s*['"](\.{1,2}\/[^'"]+)['"]|import\s*\(\s*['"](\.{1,2}\/[^'"]+)['"]\s*\)|import\s*['"](\.{1,2}\/[^'"]+)['"]/g;

/** Every module reachable from `roots` through relative static or dynamic imports, sorted. */
export function moduleClosure(roots: readonly string[]): string[] {
	const seen = new Set<string>();
	const queue = [...roots];
	while (queue.length > 0) {
		const path = queue.pop()!;
		if (seen.has(path)) {
			continue;
		}
		seen.add(path);
		for (const match of readFileSync(path, 'utf8').matchAll(RELATIVE_IMPORT)) {
			queue.push(resolve(dirname(path), match[1] ?? match[2] ?? match[3]));
		}
	}
	return [...seen].sort();
}

function sha256(value: string): string {
	return createHash('sha256').update(value).digest('hex');
}

/** Hash of the files' paths (relative to `base`) and contents. */
export function filesHash(base: string, files: readonly string[]): string {
	return sha256(
		files
			.map((path) => ({ name: relative(base, path).split(sep).join('/'), path }))
			.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
			.map(({ name, path }) => `${name}\0${readFileSync(path, 'utf8')}`)
			.join('\0')
	);
}

export interface WorkloadIdentity {
	id: string;
	mode: string;
	filesHash: string;
	vitest: string;
	tinybench: string;
}

/**
 * Equal hashes mean the same measured workload: the same benchmark, the same code (suite, harness,
 * data generators, whose seed derives from the id), and the same measurement library versions.
 */
export function workloadHash(identity: WorkloadIdentity): string {
	const { id, mode, filesHash: files, vitest, tinybench } = identity;
	return sha256(JSON.stringify({ id, mode, filesHash: files, vitest, tinybench }));
}
