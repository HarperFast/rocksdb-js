/**
 * The main thread never loads the record filter provider: a worker does, opens a database with its
 * filter, and exits. Node unloads a worker's addons when it exits. An open that failed or was
 * refused pins nothing, so the provider is gone with the worker. One that published the filter for a column
 * family the main thread keeps open leaves `removable_after` in a module that only rocksdb-js's pin
 * keeps mapped, and the compaction the main thread then runs calls it.
 */
import { RocksDatabase } from '../../src/index.ts';
import { createWorkerBootstrapScript } from '../lib/worker-bootstrap.ts';
import { once } from 'node:events';
import { writeFileSync } from 'node:fs';
import { Worker } from 'node:worker_threads';

const dbPath = process.argv[2];

const openInWorker = async (path: string): Promise<{ opened: boolean; code?: string | null }> => {
	const worker = new Worker(
		createWorkerBootstrapScript('./test/workers/compaction-filter-provider-worker.mts'),
		{ eval: true, workerData: { path } }
	);
	const [[message]] = await Promise.all([once(worker, 'message'), once(worker, 'exit')]);
	return message;
};

type Report = { header: { glibcVersionRuntime?: string }; sharedObjects: string[] };
const report = (): Report => process.report.getReport() as unknown as Report;
const providerLoaded = (): boolean =>
	report().sharedObjects.some((file) => file.includes('record_filter_unloadable_provider'));
// musl never unmaps a library, so there only the pin's own effect shows.
const unloads = process.platform !== 'linux' || !!report().header.glibcVersionRuntime;

// A regular file where the database directory would be, so the open fails.
writeFileSync(`${dbPath}-file`, '');
const refusedCold = !(await openInWorker(`${dbPath}-file`)).opened;
const loadedAfterColdRefusal = providerLoaded();

// Opened without the option, so no column family of this database can take a filter.
const plain = RocksDatabase.open(`${dbPath}-plain`, { encoding: false });
let refused: string | null | undefined;
try {
	refused = (await openInWorker(`${dbPath}-plain`)).code;
} finally {
	plain.close();
}
const loadedAfterRefusal = providerLoaded();

const db = RocksDatabase.open(dbPath, { encoding: false, compactionFilter: {} });
try {
	await openInWorker(dbPath);
	const loadedAfterOpen = providerLoaded();

	for (let i = 0; i < 100; i++) {
		db.putSync(`dead-${i}`, Buffer.from('value'));
		db.putSync(`live-${i}`, Buffer.from('value'));
	}
	await db.flush();
	await db.compact();
	const remaining = (prefix: string) =>
		Array.from({ length: 100 }, (_, i) => `${prefix}-${i}`).filter(
			(key) => db.getSync(key) !== undefined
		).length;
	console.log(
		JSON.stringify({
			unloads,
			refusedCold,
			loadedAfterColdRefusal,
			refused,
			loadedAfterRefusal,
			loadedAfterOpen,
			dead: remaining('dead'),
			live: remaining('live'),
		})
	);
} finally {
	db.close();
}
