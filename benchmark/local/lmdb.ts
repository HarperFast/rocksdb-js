import { type BenchmarkDefinition, defineBenchmark, type Store } from '../cli/src/harness/index.ts';
import * as lmdb from 'lmdb';

export type LMDBDatabase = lmdb.RootDatabase<any, any> & { path: string };

const lmdbStore: Store<LMDBDatabase, lmdb.RootDatabaseOptions> = {
	name: 'lmdb',
	open: (path, options) => lmdb.open({ path, compression: true, ...options }) as LMDBDatabase,
	close: (db) => db.close(),
};

// Matches how the LMDB worker comparisons have always been measured.
const lmdbWorkerStore: Store<LMDBDatabase, lmdb.RootDatabaseOptions> = {
	name: 'lmdb',
	open: (path, options) => lmdb.open({ path, ...options }) as LMDBDatabase,
	close: (db) => db.close(),
};

/** An LMDB comparison benchmark for `pnpm bench`; never part of the published CLI suite. */
export function lmdbBenchmark(
	definition: BenchmarkDefinition<LMDBDatabase, lmdb.RootDatabaseOptions>
): void {
	defineBenchmark(definition, lmdbStore, 'single');
}

export function lmdbWorkerBenchmark(
	definition: BenchmarkDefinition<LMDBDatabase, lmdb.RootDatabaseOptions>
): void {
	defineBenchmark(definition, lmdbWorkerStore, 'worker');
}
