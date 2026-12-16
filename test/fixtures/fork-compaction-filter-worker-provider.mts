/**
 * The main thread never loads the record filter provider: a worker does, publishes its filter for
 * a column family the main thread keeps open, and exits. Node unloads a worker's addons when it
 * exits, so the compaction the main thread then runs calls `removable_after` in a module that only
 * rocksdb-js's pin keeps mapped.
 */
import { RocksDatabase } from '../../src/index.ts';
import { createWorkerBootstrapScript } from '../lib/worker-bootstrap.ts';
import { once } from 'node:events';
import { Worker } from 'node:worker_threads';

const dbPath = process.argv[2];
const db = RocksDatabase.open(dbPath, { encoding: false, compactionFilter: {} });
try {
	const worker = new Worker(
		createWorkerBootstrapScript('./test/workers/compaction-filter-provider-worker.mts'),
		{ eval: true, workerData: { path: dbPath } }
	);
	const exited = once(worker, 'exit');
	await once(worker, 'message');
	await exited;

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
	console.log(JSON.stringify({ dead: remaining('dead'), live: remaining('live') }));
} finally {
	db.close();
}
