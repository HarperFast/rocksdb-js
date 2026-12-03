import { RocksDatabase } from '../../src/index.ts';
import {
	isFlushDropLatchParkedForTesting,
	isFlushDropLatchReleasedByDropForTesting,
} from '../../src/load-binding.ts';
import { createWorkerBootstrapScript } from '../lib/worker-bootstrap.ts';
import { setTimeout as delay } from 'node:timers/promises';
import { Worker } from 'node:worker_threads';

// A flush snapshots the column families, then hands their handles to RocksDB. A family
// physically dropped in between used to fail the whole atomic flush with "Column family
// dropped" before any memtable was switched, so the live families stayed unflushed.
// ROCKSDB_JS_FLUSH_DROP_LATCH_MS parks the flush after its snapshot until the drop lands.
//   async: db.flush() on a libuv worker, dropSync() on this thread
//   sync:  flushSync() on this thread, dropSync() from a worker_threads env
const path = process.argv[2];
const mode = process.argv[3];

const live = RocksDatabase.open(path, { name: 'live' });
const doomed = RocksDatabase.open(path, { name: 'doomed' });
for (let i = 0; i < 100; i++) {
	live.putSync(`key-${i}`, `value-${i}`);
	doomed.putSync(`key-${i}`, `value-${i}`);
}
const activeEntries = () => live.getDBIntProperty('rocksdb.num-entries-active-mem-table');
if (activeEntries() !== 100)
	throw new Error(`Expected 100 unflushed entries, saw ${activeEntries()}`);

let flushError: unknown;
if (mode === 'async') {
	const flushed = live.flush().then(
		() => undefined,
		(error) => {
			flushError = error;
		}
	);
	const deadline = Date.now() + 5_000;
	while (!isFlushDropLatchParkedForTesting()) {
		if (Date.now() >= deadline) throw new Error('The flush never parked after its column snapshot');
		await delay(1);
	}
	doomed.dropSync();
	await flushed;
} else if (mode === 'sync') {
	const worker = new Worker(createWorkerBootstrapScript('./test/workers/flush-drop-worker.mts'), {
		eval: true,
		workerData: { path },
	});
	const message = (): Promise<any> =>
		new Promise((resolve, reject) => {
			worker.once('message', resolve);
			worker.once('error', reject);
		});
	const ready = await message();
	if (!ready.ready) throw new Error(`Drop worker failed to initialize: ${JSON.stringify(ready)}`);
	const dropped = message();
	worker.postMessage({ drop: true });
	try {
		live.flushSync();
	} catch (error) {
		flushError = error;
	}
	const result = await dropped;
	if (!result.dropped) throw new Error(`Drop worker failed: ${JSON.stringify(result)}`);
	await worker.terminate();
} else {
	throw new Error(`Unknown mode "${mode}"`);
}

if (!isFlushDropLatchReleasedByDropForTesting())
	throw new Error('The drop did not land inside the flush window');
if (flushError) {
	throw new Error(
		`Flush failed after a concurrent drop (${activeEntries()} live entries left unflushed): ${flushError}`
	);
}
if (activeEntries() !== 0)
	throw new Error(`Flush left ${activeEntries()} live entries in the active memtable`);
if (live.columns.includes('doomed')) throw new Error('The dropped family is still listed');
if (live.getSync('key-99') !== 'value-99') throw new Error('Live data was lost');
live.destroy();
