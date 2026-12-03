import { RocksDatabase, backups } from '../../src/index.ts';
import { isFlushCompletedDelayedForTesting } from '../../src/load-binding.ts';
import { existsSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import * as tar from 'tar';

// A backup's txn.state must never be ahead of its table files, or a restore skips
// writes they lack. Behind is tolerated, as in crash recovery, except on a quiet
// database whose backup flushes first: there it must match. Each transaction
// writes one log entry and one key, so in the restored database a transaction is
// present, replayed from txn.state, or both when the position is behind, but never
// neither when it committed before the backup started.

const LOG = 'replay';
const BATCH = 10;
// RocksDB's default level0_file_num_compaction_trigger.
const L0_COMPACTION_TRIGGER = 4;
const report = (event: Record<string, unknown>) => console.log(JSON.stringify(event));

async function commitOne(db: RocksDatabase, i: number, padding?: string): Promise<void> {
	const log = db.useLog(LOG);
	await db.transaction(async (txn) => {
		log.addEntry(Buffer.from(`entry-${i}`), txn.id);
		db.putSync(`txn-${i}`, i, { transaction: txn });
		if (padding) db.putSync(`pad-${i}`, padding, { transaction: txn });
	});
}

async function commit(db: RocksDatabase, from: number, to: number): Promise<void> {
	for (let i = from; i < to; i++) await commitOne(db, i);
}

function replayedCount(db: RocksDatabase): number {
	return Array.from(db.useLog(LOG).query({ startFromLastFlushed: true })).length;
}

/**
 * Transactions below `committedBefore` must be restored, and so must any whose
 * log entry the backup copied, including one whose commit had not resolved in JS
 * when `upTo` was read. `allowBehind` accepts duplicates: a position read before
 * a busy database's listing lags the flushes that listing holds.
 */
function verifyRestored(
	dir: string,
	committedBefore: number,
	upTo = committedBefore,
	allowBehind = false
): void {
	const restored = RocksDatabase.open(dir);
	try {
		const entries = (options: { start: number } | { startFromLastFlushed: true }) =>
			new Set(
				Array.from(restored.useLog(LOG).query(options), (entry) =>
					Buffer.from(entry.data).toString()
				)
			);
		const copied = entries({ start: 0 });
		const replayed = entries({ startFromLastFlushed: true });
		let end = upTo;
		for (const entry of copied) end = Math.max(end, Number(entry.slice('entry-'.length)) + 1);
		let both = 0;
		let neither = 0;
		for (let i = 0; i < end; i++) {
			const present = restored.getSync(`txn-${i}`) === i;
			const isReplayed = replayed.has(`entry-${i}`);
			if (present && isReplayed && !allowBehind) both++;
			else if (!present && !isReplayed && (i < committedBefore || copied.has(`entry-${i}`)))
				neither++;
		}
		if (both || neither) {
			throw new Error(
				`Restored txn.state does not match the table files: ${both} transactions both present and replayed (position behind), ${neither} neither (position ahead)`
			);
		}
	} finally {
		restored.close();
	}
}

async function directoryBackup(
	db: RocksDatabase,
	target: string,
	afterBackup?: () => void
): Promise<string> {
	const id = await db.backup(target, { transactionLogs: true });
	afterBackup?.();
	const restoreDir = `${target}-restore`;
	await backups.restore(target, restoreDir, { backupId: id });
	return restoreDir;
}

/** `afterFilesListed` holds the first chunk, so it runs before the transaction logs are copied. */
async function streamBackup(
	db: RocksDatabase,
	target: string,
	afterFilesListed?: () => Promise<void>,
	flushBeforeBackup?: boolean,
	afterBackup?: () => void
): Promise<string> {
	let firstChunk = true;
	const chunks: Buffer[] = [];
	const stream = new WritableStream<Uint8Array>({
		async write(chunk) {
			if (firstChunk && afterFilesListed) {
				firstChunk = false;
				await afterFilesListed();
			}
			chunks.push(Buffer.from(chunk));
		},
	});
	await db.backup(stream, { transactionLogs: true, flushBeforeBackup });
	afterBackup?.();
	writeFileSync(`${target}.tar`, Buffer.concat(chunks));
	mkdirSync(target, { recursive: true });
	tar.extractSync({ file: `${target}.tar`, cwd: target });
	return target;
}

function removeTargets(target: string): void {
	rmSync(target, { force: true, recursive: true });
	rmSync(`${target}-restore`, { force: true, recursive: true });
	rmSync(`${target}.tar`, { force: true });
}

const path = process.argv[2];
const mode = process.argv[3];
const targets: string[] = [];
const newTarget = () => {
	const target = `${path}-target-${targets.length}`;
	targets.push(target);
	removeTargets(target);
	return target;
};

try {
	// disableWAL makes flushBeforeBackup the default, which is Harper's configuration.
	const db = RocksDatabase.open(path, {
		disableWAL: true,
		...(mode.startsWith('underLoad') ? { writeBufferSize: 64 * 1024 } : {}),
		...(mode === 'underLoadPessimistic' ? { pessimistic: true } : {}),
	});
	let total = 0;

	if (mode === 'directoryBehind' || mode === 'streamBehind') {
		// Flush() returns when its flush thread signals, which is normally after
		// OnFlushCompleted. A compaction finishing signals the same waiter, so leave
		// the backup's own flush to write the L0 file that triggers one: the backup
		// then resumes while that flush's delayed listener has not yet recorded its
		// position, and only the backup's own record keeps the restore exact.
		const fillToTrigger = async (database: RocksDatabase) => {
			let count = 0;
			for (let file = 0; file < L0_COMPACTION_TRIGGER; file++) {
				await commit(database, count, (count += BATCH));
				if (file < L0_COMPACTION_TRIGGER - 1) database.flushSync();
			}
			return count;
		};
		// The same setup with a plain flush must return while its listener is still delayed,
		// or this run cannot reach the interleaving it is testing.
		const probe = RocksDatabase.open(`${path}-probe`, { disableWAL: true });
		let reached: boolean;
		try {
			await fillToTrigger(probe);
			await probe.flush();
			reached = isFlushCompletedDelayedForTesting();
		} finally {
			probe.close();
			rmSync(`${path}-probe`, { force: true, recursive: true });
		}
		if (!reached) throw new Error('Flush() waited for its listener; this case proves nothing');

		total = await fillToTrigger(db);
		const target = newTarget();
		// Only the backup's own record could have written its position in time.
		const listenerStillDelayed = () => {
			if (!isFlushCompletedDelayedForTesting())
				throw new Error(
					"The backup outlasted its flush's delayed listener; this case proves nothing"
				);
		};
		const restored =
			mode === 'directoryBehind'
				? await directoryBackup(db, target, listenerStillDelayed)
				: await streamBackup(db, target, undefined, undefined, listenerStillDelayed);
		verifyRestored(restored, total);
	} else if (mode === 'streamAhead') {
		await commit(db, total, (total += BATCH));
		const restored = await streamBackup(db, newTarget(), async () => {
			await commit(db, total, (total += BATCH));
			await db.flush();
			const deadline = performance.now() + 10_000;
			while (replayedCount(db) !== 0) {
				if (performance.now() > deadline)
					throw new Error('The live txn.state never advanced; this case proves nothing');
				await delay(10);
			}
		});
		verifyRestored(restored, total);
	} else if (mode === 'underLoad' || mode === 'underLoadPessimistic') {
		// Small memtables and a 1 KiB value per transaction keep flushes running
		// back to back; every backup must still converge and never skip a write.
		const padding = 'p'.repeat(1024);
		let writing = true;
		const writer = (async () => {
			while (writing) {
				await commitOne(db, total, padding);
				total++;
				if (total % 200 === 0) await db.flush();
			}
		})();
		while (total < 500) await delay(10);
		for (let round = 0; round < 3; round++) {
			const before = total;
			const [directory, stream] = await Promise.all([
				directoryBackup(db, newTarget()),
				streamBackup(db, newTarget()),
			]);
			const upTo = total;
			verifyRestored(directory, before, upTo, true);
			verifyRestored(stream, before, upTo, true);
		}
		writing = false;
		await writer;
	} else if (mode === 'lateStore') {
		// A store registered after the capture cannot take its live txn.state, which
		// a flush after the listing can advance past writes the files lack.
		await commit(db, total, (total += BATCH));
		let lateFlushed = false;
		const restoredDir = await streamBackup(db, newTarget(), async () => {
			const late = db.useLog('late');
			const replayedLate = () => Array.from(late.query({ startFromLastFlushed: true })).length;
			await db.transaction(async (txn) => {
				late.addEntry(Buffer.from('late-0'), txn.id);
				db.putSync('late-0', 0, { transaction: txn });
			});
			await db.flush();
			const deadline = performance.now() + 10_000;
			while (replayedLate() !== 0) {
				if (performance.now() > deadline)
					throw new Error("The late store's txn.state never advanced; this case proves nothing");
				await delay(10);
			}
			lateFlushed = true;
		});
		if (!lateFlushed) throw new Error('The stream never reached its first chunk');
		verifyRestored(restoredDir, total);
		const restored = RocksDatabase.open(restoredDir);
		try {
			const present = restored.getSync('late-0') === 0;
			const replayed = Array.from(
				restored.useLog('late').query({ startFromLastFlushed: true })
			).length;
			if (!present && replayed === 0)
				throw new Error('The late store was copied with a txn.state ahead of the table files');
		} finally {
			restored.close();
		}
	} else if (mode === 'purgeDuringBackup') {
		// A bound transaction keeps the store alive through an all-segment purge, which
		// voids the txn.state the backup captured before it.
		await commit(db, total, (total += BATCH));
		await db.flush();
		let held: Promise<void> | undefined;
		const restoredDir = await streamBackup(db, newTarget(), async () => {
			let release!: () => void;
			const bound = new Promise<void>((resolve) => {
				release = resolve;
			});
			held = db.transaction(async (txn) => {
				db.useLog(LOG).addEntry(Buffer.from('held'), txn.id);
				await bound;
			});
			db.purgeLogs({ destroy: true, name: LOG });
			release();
			await held;
		});
		if (!held) throw new Error('The stream never reached its first chunk');
		if (existsSync(join(restoredDir, 'transaction_logs', LOG, 'txn.state')))
			throw new Error('The backup copied a txn.state the purge had voided');
	} else if (mode === 'pessimistic') {
		// TransactionDB enables two-phase commit, and RocksDB then flushes inside every file
		// listing, so the capture flushes and records first even without flushBeforeBackup.
		db.close();
		const pessimistic = RocksDatabase.open(path, { disableWAL: true, pessimistic: true });
		try {
			await commit(pessimistic, 0, BATCH);
			const directoryTarget = newTarget();
			const id = await pessimistic.backup(directoryTarget, {
				transactionLogs: true,
				flushBeforeBackup: false,
				checkDiskSpace: false,
			});
			await commit(pessimistic, BATCH, 2 * BATCH);
			const stream = await streamBackup(pessimistic, newTarget(), undefined, false);
			await backups.restore(directoryTarget, `${directoryTarget}-restore`, { backupId: id });
			verifyRestored(`${directoryTarget}-restore`, BATCH);
			verifyRestored(stream, 2 * BATCH);
		} finally {
			pessimistic.close();
		}
	} else {
		throw new Error(`Unknown mode ${mode}`);
	}
	db.close();
	report({ mode, ok: true });
} finally {
	for (const target of targets) removeTargets(target);
}
