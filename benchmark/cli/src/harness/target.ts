import type { Store } from './registry.ts';
import { randomBytes } from 'node:crypto';
import { mkdirSync, rmSync, statfsSync } from 'node:fs';
import { isAbsolute, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const TMPFS_MAGIC = 0x01021994;
const RAMFS_MAGIC = 0x858458f6;

let targetPromise: Promise<any> | undefined;

/** The rocksdb-js module under test: a published release installed by the CLI, or the repo's `dist`. */
export function loadTarget(): Promise<any> {
	if (!targetPromise) {
		const path = process.env.ROCKSDB_JS_BENCH_TARGET;
		if (!path) {
			throw new Error('ROCKSDB_JS_BENCH_TARGET must name the rocksdb-js module to benchmark');
		}
		targetPromise = import(pathToFileURL(resolve(path)).href);
	}
	return targetPromise;
}

/**
 * Features the loaded release provides, as resolved by the CLI from its feature table. Unset for
 * `pnpm bench`, where the repo's own build has every feature.
 */
export function availableFeatures(): Set<string> | undefined {
	const list = process.env.ROCKSDB_JS_BENCH_FEATURES;
	return list === undefined ? undefined : new Set(list.split(',').filter(Boolean));
}

function dataDir(): string {
	const dir = process.env.ROCKSDB_JS_BENCH_DATA_DIR || join('benchmark', 'data');
	const absolute = isAbsolute(dir) ? dir : resolve(dir);
	mkdirSync(absolute, { recursive: true });
	if (
		process.platform === 'linux' &&
		[TMPFS_MAGIC, RAMFS_MAGIC].includes(statfsSync(absolute).type)
	) {
		throw new Error(
			`Benchmark data directory ${absolute} is in memory (tmpfs or ramfs); results would measure RAM, not disk`
		);
	}
	return absolute;
}

export function createDbPath(): string {
	return join(dataDir(), `rocksdb-benchmark-${randomBytes(8).toString('hex')}`);
}

export function removeDbPath(path: string): void {
	try {
		rmSync(path, { force: true, recursive: true, maxRetries: 3 });
	} catch (err) {
		console.warn(`Benchmark teardown failed to delete ${path}: ${err}`);
	}
}

export const rocksdbStore: Store = {
	name: 'rocksdb',
	async open(path, options) {
		const { RocksDatabase } = await loadTarget();
		return RocksDatabase.open(path, options);
	},
	async close(db) {
		await db.close();
	},
	async afterClose() {
		const { shutdown } = await loadTarget();
		if (typeof shutdown === 'function') {
			shutdown();
		}
	},
};
