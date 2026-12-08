import { RocksDatabase, Transaction } from '../../src/index.ts';
import {
	forceDropFailureForTesting,
	isDropBeforeNativeDelayedForTesting,
	isFlushDropLatchParkedForTesting,
	isFlushDropLatchReleasedByDropForTesting,
	isTransactionCommitExecuteDelayedForTesting,
} from '../../src/load-binding.ts';
import { createWorkerBootstrapScript } from '../lib/worker-bootstrap.ts';
import { setTimeout as delay } from 'node:timers/promises';
import { Worker } from 'node:worker_threads';

// ROCKSDB_JS_FLUSH_DROP_LATCH_MS parks the flush between its column snapshot and RocksDB's
// Flush() until a snapshotted family is physically dropped. flushSync() blocks this thread,
// so the sync mode drops from a worker. The deferred mode also needs
// ROCKSDB_JS_COMMIT_EXECUTE_DELAY_MS, so an admitted commit keeps a second dropped family
// on disk while the flush runs.
const path = process.argv[2];
const mode = process.argv[3];

const live = RocksDatabase.open(path, { name: 'live' });
const doomed = RocksDatabase.open(path, { name: 'doomed' });
const held = ['deferred', 'attempted', 'failed-attempt'].includes(mode)
	? RocksDatabase.open(path, { name: 'held' })
	: undefined;
const heldReader = held ? RocksDatabase.open(path, { name: 'held' }) : undefined;
for (let i = 0; i < 100; i++) {
	live.putSync(`key-${i}`, `value-${i}`);
	doomed.putSync(`key-${i}`, `value-${i}`);
	held?.putSync(`key-${i}`, `value-${i}`);
}
const activeEntries = (db: RocksDatabase = live) =>
	db.getDBIntProperty('rocksdb.num-entries-active-mem-table');
if (activeEntries() !== 100)
	throw new Error(`Expected 100 unflushed entries, saw ${activeEntries()}`);

async function waitFor(condition: () => boolean, what: string): Promise<void> {
	const deadline = Date.now() + 5_000;
	while (!condition()) {
		if (Date.now() >= deadline) throw new Error(`Timed out waiting for ${what}`);
		await delay(1);
	}
}

let flushError: unknown;
const captureFlush = () =>
	live.flush().then(
		() => undefined,
		(error) => {
			flushError = error;
		}
	);
if (mode === 'async') {
	const flushed = captureFlush();
	await waitFor(isFlushDropLatchParkedForTesting, 'the flush to park after its column snapshot');
	doomed.dropSync();
	await flushed;
} else if (mode === 'post-drop-failure') {
	const flushed = captureFlush();
	await waitFor(isFlushDropLatchParkedForTesting, 'the flush to park after its column snapshot');
	forceDropFailureForTesting(2);
	try {
		doomed.dropSync();
		throw new Error('Expected a post-removal drop failure');
	} catch (error) {
		if (!(error instanceof Error) || !error.message.includes('forced post-drop failure'))
			throw error;
	} finally {
		forceDropFailureForTesting(0);
	}
	await flushed;
} else if (mode === 'deferred') {
	const txn = new Transaction(held!.store);
	txn.putSync('in-flight', 'value');
	const committed = txn.commit();
	await waitFor(isTransactionCommitExecuteDelayedForTesting, 'the commit to be admitted');
	const flushed = captureFlush();
	await waitFor(isFlushDropLatchParkedForTesting, 'the flush to park after its column snapshot');
	held!.dropSync();
	if (live.getStat('columnFamily.pendingReclaims') !== 1)
		throw new Error('The admitted commit did not defer the physical drop of "held"');
	doomed.dropSync();
	await flushed;
	const heldEntries = activeEntries(heldReader);
	// The seam clears its flag before the commit writes, so a set flag proves the read beat it.
	if (!isTransactionCommitExecuteDelayedForTesting())
		throw new Error('The commit finished before the flush was checked; raise its delay');
	if (!flushError && heldEntries !== 0)
		throw new Error(`Flush skipped "held", still on disk, leaving ${heldEntries} entries`);
	await committed;
	await waitFor(() => live.getStat('columnFamily.pendingReclaims') === 0, 'the deferred drop');
	heldReader!.close();
} else if (mode === 'attempted' || mode === 'failed-attempt') {
	const worker = new Worker(createWorkerBootstrapScript('./test/workers/flush-drop-worker.mts'), {
		eval: true,
		workerData: { path, name: 'held' },
	});
	const message = (): Promise<any> =>
		new Promise((resolve, reject) => {
			worker.once('message', resolve);
			worker.once('error', reject);
		});
	const ready = await message();
	if (!ready.ready) throw new Error(`Drop worker failed to initialize: ${JSON.stringify(ready)}`);
	if (mode === 'failed-attempt') forceDropFailureForTesting(1);
	const flushed = captureFlush();
	await waitFor(isFlushDropLatchParkedForTesting, 'the flush to park after its column snapshot');
	const dropped = message();
	worker.postMessage({ drop: true });
	await waitFor(isDropBeforeNativeDelayedForTesting, 'the physical drop to pause before RocksDB');
	forceDropFailureForTesting(0);
	doomed.dropSync();
	await flushed;
	const heldEntries = activeEntries(heldReader);
	if (!isDropBeforeNativeDelayedForTesting())
		throw new Error('The physical drop resumed before the flush was checked; raise its delay');
	if (!flushError && heldEntries !== 0)
		throw new Error(`Flush skipped "held" before its native drop, leaving ${heldEntries} entries`);
	const result = await dropped;
	if (mode === 'failed-attempt') {
		if (!result.error?.includes('forced drop failure'))
			throw new Error(`Expected a pre-removal drop failure: ${JSON.stringify(result)}`);
		if (heldReader!.getSync('key-99') !== 'value-99')
			throw new Error('The failed drop lost held data');
	} else if (!result.dropped) {
		throw new Error(`Drop worker failed: ${JSON.stringify(result)}`);
	}
	await worker.terminate();
	heldReader!.close();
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
