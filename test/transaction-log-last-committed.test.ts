import {
	RocksDatabase,
	type TransactionEntry,
	type TransactionLog,
	type TransactionLogLastCommitted,
	type TransactionLogPosition,
	type TransactionLogStats,
} from '../src/index.ts';
import { constants, resetTestSwitchesForTesting } from '../src/load-binding.ts';
import { dbRunner } from './lib/util.ts';
import { createWorkerBootstrapScript } from './lib/worker-bootstrap.ts';
import { Worker } from 'node:worker_threads';
import { afterEach, describe, expect, it } from 'vitest';

const {
	TRANSACTION_LOG_FILE_HEADER_SIZE: FILE_HEADER,
	TRANSACTION_LOG_ENTRY_HEADER_SIZE: ENTRY_HEADER,
} = constants;

type Transaction = { start: TransactionLogPosition; timestamp: number; texts: string[] };

function add(db: RocksDatabase, log: TransactionLog, ...texts: string[]) {
	db.transactionSync((txn) => {
		txn.putSync('key', texts[0]);
		for (const text of texts) log.addEntry(Buffer.from(text), txn.id);
	});
}

function forwardRead(log: TransactionLog): Transaction[] {
	const transactions: Transaction[] = [];
	const iterator = log.query({ start: 0 });
	let current: Transaction | undefined;
	for (const entry of iterator) {
		const { sequence, offset } = iterator.position;
		current ??= {
			start: { sequence, offset: offset - ENTRY_HEADER - entry.data.length },
			timestamp: entry.timestamp,
			texts: [],
		};
		current.texts.push(entry.data.toString());
		if (entry.endTxn) {
			transactions.push(current);
			current = undefined;
		}
	}
	return transactions;
}

function readLastCommitted(log: TransactionLog, stats = log.getStats()): string[] {
	const { lastCommittedTransaction: last, lastCommittedPosition: head } = stats;
	expect(last).toBeDefined();
	const iterator = log.query({ startPosition: last! });
	const entries: TransactionEntry[] = [];
	for (const entry of iterator) {
		entries.push(entry);
		if (entry.endTxn) break;
	}
	expect(entries.length).toBeGreaterThan(0);
	expect(entries.map((entry) => entry.timestamp)).toEqual(entries.map(() => last!.timestamp));
	expect(entries.map((entry) => entry.endTxn)).toEqual(
		entries.map((_, i) => i === entries.length - 1)
	);
	if (head!.sequence === last!.sequence) {
		expect(iterator.position).toEqual(head);
	} else {
		// after a rotation the head is the start of the next segment
		expect(head!.sequence).toBeGreaterThan(last!.sequence);
		expect(head!.offset).toBeLessThanOrEqual(FILE_HEADER);
		expect(iterator.position.sequence).toBe(last!.sequence);
	}
	return entries.map((entry) => entry.data.toString());
}

function expectGetterMatchesStats(log: TransactionLog) {
	const stats = log.getStats();
	const { lastCommittedTransaction: last } = stats;
	expect(log.getLastCommitted()).toEqual({
		endPosition: stats.lastCommittedPosition,
		transaction: last && {
			startPosition: { sequence: last.sequence, offset: last.offset },
			timestamp: last.timestamp,
		},
	});
}

function expectMatchesForwardRead(log: TransactionLog) {
	expectGetterMatchesStats(log);
	const stats = log.getStats();
	const expected = forwardRead(log).at(-1)!;
	expect(stats.lastCommittedTransaction).toEqual({
		...expected.start,
		timestamp: expected.timestamp,
	});
	expect(readLastCommitted(log, stats)).toEqual(expected.texts);
}

describe('Transaction log lastCommittedTransaction stat', () => {
	afterEach(() => {
		RocksDatabase.config({ transactionLogAbortMarkers: false });
		resetTestSwitchesForTesting();
	});

	it('is undefined on an empty log and names a single-entry transaction once it commits', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			expect(log.getStats().lastCommittedTransaction).toBeUndefined();
			expect('lastCommittedTransaction' in log.getStats()).toBe(false);

			add(db, log, 'a');
			const { lastCommittedTransaction } = log.getStats();
			expect(lastCommittedTransaction).toEqual({
				sequence: 1,
				offset: FILE_HEADER,
				timestamp: expect.any(Number),
			});
			expect(readLastCommitted(log)).toEqual(['a']);
			expectMatchesForwardRead(log);
		}));

	it('getLastCommitted() has an end position and no transaction on a log nothing has written to', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			const committed = log.getLastCommitted()!;
			expect(committed).toEqual({
				endPosition: { sequence: 1, offset: FILE_HEADER },
				transaction: undefined,
			});
			expect('transaction' in committed).toBe(true);
			expectGetterMatchesStats(log);

			add(db, log, 'a1', 'a2');
			const { endPosition, transaction } = log.getLastCommitted()!;
			expect(transaction).toEqual({
				startPosition: { sequence: 1, offset: FILE_HEADER },
				timestamp: expect.any(Number),
			});
			const iterator = log.query({ startPosition: transaction!.startPosition });
			expect(Array.from(iterator, (entry) => entry.data.toString())).toEqual(['a1', 'a2']);
			expect(iterator.position).toEqual(endPosition);
			expect(Array.from(log.query({ startPosition: endPosition }))).toEqual([]);

			db.close();
			expect(log.getLastCommitted()).toBeUndefined();
		}));

	it('getLastCommitted() parts agree with each other while commit threads are committing', () =>
		dbRunner(async ({ db }) => {
			const log = db.useLog('foo');
			// one fixed-size entry per transaction, so every transaction starts a whole number of
			// transactions before the head
			const size = ENTRY_HEADER + 8;
			let named = 0;
			const check = () => {
				const { endPosition, transaction } = log.getLastCommitted()!;
				if (!transaction) return;
				named++;
				const { startPosition } = transaction;
				if (
					startPosition.sequence !== endPosition.sequence ||
					endPosition.offset <= startPosition.offset ||
					(endPosition.offset - startPosition.offset) % size !== 0
				) {
					expect({ endPosition, startPosition }).toBe('one publication');
				}
			};
			// in rounds, so that from the second on a transaction is already named while commits run
			for (let round = 0; round < 8; round++) {
				let pending = 50;
				const commits = Array.from({ length: pending }, (_, i) =>
					db
						.transaction(async (txn) => {
							log.addEntry(Buffer.from(String(i).padStart(8, '0')), txn.id);
							await txn.put(`key-${round}-${i}`, 'value');
						})
						.finally(() => pending--)
				);
				while (pending > 0) {
					for (let i = 0; i < 500; i++) check();
					await new Promise((resolve) => setImmediate(resolve));
				}
				await Promise.all(commits);
				check();
			}
			expect(named).toBeGreaterThan(0);
			const { transaction } = log.getLastCommitted()!;
			const first = log
				.query({ startPosition: transaction!.startPosition })
				[Symbol.iterator]()
				.next();
			expect(first.value.timestamp).toBe(transaction!.timestamp);
			expectMatchesForwardRead(log);
		}));

	it('names the first entry of a multi-entry transaction', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a');
			add(db, log, 'b1', 'b2', 'b3');
			expect(readLastCommitted(log)).toEqual(['b1', 'b2', 'b3']);
			expectMatchesForwardRead(log);
			add(db, log, 'c1', 'c2');
			expect(readLastCommitted(log)).toEqual(['c1', 'c2']);
			expectMatchesForwardRead(log);
		}));

	it('stays correct across segment rotations', () =>
		dbRunner({ dbOptions: [{ transactionLogMaxSize: 200 }] }, ({ db }) => {
			const log = db.useLog('foo');
			let firstInSegment = 0;
			for (let i = 0; i < 30; i++) {
				const entries = Array.from({ length: (i % 3) + 1 }, (_, j) => `t${i}e${j}`.padEnd(10, '.'));
				add(db, log, ...entries);
				const stats = log.getStats();
				expect(readLastCommitted(log, stats)).toEqual(entries);
				const last = stats.lastCommittedTransaction!;
				if (last.sequence > 1 && last.offset === FILE_HEADER) firstInSegment++;
			}
			expect(firstInSegment).toBeGreaterThan(0);
			expectMatchesForwardRead(log);

			// a batch that fills its segment rotates after the append, so the head is the next segment
			const filling = 'x'.repeat(300);
			add(db, log, filling);
			const stats = log.getStats();
			expect(stats.lastCommittedPosition!.sequence).toBe(
				stats.lastCommittedTransaction!.sequence + 1
			);
			expect(readLastCommitted(log, stats)).toEqual([filling]);
			expectMatchesForwardRead(log);
			add(db, log, 'next');
			expect(log.getStats().lastCommittedTransaction).toMatchObject({
				sequence: stats.lastCommittedPosition!.sequence,
				offset: FILE_HEADER,
			});
			expectMatchesForwardRead(log);
		}));

	it('matches a forward read after concurrent committers', () =>
		dbRunner(async ({ db }) => {
			const log = db.useLog('foo');
			for (let round = 0; round < 5; round++) {
				await Promise.all(
					Array.from({ length: 20 }, (_, i) =>
						db
							.transaction(async (txn) => {
								log.addEntry(Buffer.from(`r${round}t${i}e0`), txn.id);
								if (i % 2) log.addEntry(Buffer.from(`r${round}t${i}e1`), txn.id);
								await txn.put(`key-${round}-${i}`, 'value');
							})
							.then(() => {
								const stats = log.getStats();
								if (stats.lastCommittedTransaction) readLastCommitted(log, stats);
							})
					)
				);
				expectMatchesForwardRead(log);
			}
		}));

	it('holds at the transaction before a retried commit, which keeps its log position', () =>
		dbRunner(async ({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'first');
			let release!: () => void;
			const gate = new Promise<void>((resolve) => (release = resolve));
			let staged!: () => void;
			const firstStaged = new Promise<void>((resolve) => (staged = resolve));
			let competed!: () => void;
			const competitorCommitted = new Promise<void>((resolve) => (competed = resolve));
			let retried!: () => void;
			const retrying = new Promise<void>((resolve) => (retried = resolve));
			const transaction = db.transaction(async (txn, attempt) => {
				if (attempt === 1) {
					log.addEntry(Buffer.from('retried-1'), txn.id);
					log.addEntry(Buffer.from('retried-2'), txn.id);
					await txn.put('k', 'retried');
					staged();
					await competitorCommitted;
					return;
				}
				const logWritten = txn.logWritten();
				retried();
				expect(logWritten).toBe(true);
				await gate;
			});
			await firstStaged;
			await db.transaction(async (txn) => {
				log.addEntry(Buffer.from('competitor'), txn.id);
				await txn.put('k', 'conflict');
			});
			competed();
			try {
				await Promise.race([retrying, transaction]);

				// the retried batch is logged after the competitor's and pins the head at its position
				expect(readLastCommitted(log)).toEqual(['competitor']);
				const pinnedHead = log.getStats().lastCommittedPosition;
				await db.transaction(async (txn) => {
					log.addEntry(Buffer.from('later'), txn.id);
					await txn.put('other', 'value');
				});
				const pinnedStats = log.getStats();
				expect(pinnedStats.lastCommittedPosition).toEqual(pinnedHead);
				expect(readLastCommitted(log, pinnedStats)).toEqual(['competitor']);
			} finally {
				release();
				await transaction;
			}
			expect(readLastCommitted(log)).toEqual(['later']);
			expect(forwardRead(log).map((transaction) => transaction.texts)).toEqual([
				['first'],
				['competitor'],
				['retried-1', 'retried-2'],
				['later'],
			]);
			expectMatchesForwardRead(log);
		}));

	it('skips a transaction marked aborted', () =>
		dbRunner(async ({ db }) => {
			RocksDatabase.config({ transactionLogAbortMarkers: true });
			const log = db.useLog('foo');
			add(db, log, 'kept');
			let competed!: () => void;
			const competitorCommitted = new Promise<void>((resolve) => (competed = resolve));
			let staged!: () => void;
			const firstStaged = new Promise<void>((resolve) => (staged = resolve));
			const transaction = db.transaction(async (txn, attempt) => {
				if (attempt > 1) throw new Error('give up');
				log.addEntry(Buffer.from('aborted'), txn.id);
				await txn.put('k', 'aborted');
				staged();
				await competitorCommitted;
			});
			await firstStaged;
			await db.transaction(async (txn) => {
				await txn.put('k', 'conflict');
			});
			competed();
			await expect(transaction).rejects.toThrow('give up');

			const stats = log.getStats();
			const expected = forwardRead(log).at(-1)!;
			expect(expected.texts).toEqual(['kept']);
			expect(stats.lastCommittedTransaction).toEqual({
				...expected.start,
				timestamp: expected.timestamp,
			});
			// the aborted batch lies between the transaction's end and the head, and is not returned
			const iterator = log.query({ startPosition: stats.lastCommittedTransaction! });
			expect(Array.from(iterator, (entry) => entry.data.toString())).toEqual(['kept']);
			expect(iterator.position.offset).toBeLessThan(stats.lastCommittedPosition!.offset);
		}));

	it('is undefined after a reopen until a transaction is logged again', () =>
		dbRunner(({ db }) => {
			let log = db.useLog('foo');
			add(db, log, 'a');
			expect(log.getStats().lastCommittedTransaction).toBeDefined();
			db.close();
			db.open();
			log = db.useLog('foo');
			expect(log.getStats().lastCommittedPosition).not.toBeNull();
			expect(log.getStats().lastCommittedTransaction).toBeUndefined();
			add(db, log, 'b1', 'b2');
			expect(readLastCommitted(log)).toEqual(['b1', 'b2']);
		}));

	it('is visible from another handle and another thread of the process', () =>
		dbRunner(async ({ db, dbPath }) => {
			const log = db.useLog('foo');
			add(db, log, 'a');
			add(db, log, 'b1', 'b2');
			const expected = log.getStats().lastCommittedTransaction;

			const other = RocksDatabase.open(dbPath);
			try {
				expect(other.useLog('foo').getStats().lastCommittedTransaction).toEqual(expected);
			} finally {
				other.close();
			}

			const worker = new Worker(
				createWorkerBootstrapScript('./test/workers/transaction-log-stats-worker.mts'),
				{ eval: true, workerData: { path: dbPath, log: 'foo' } }
			);
			type FromWorker = { stats: TransactionLogStats; lastCommitted: TransactionLogLastCommitted };
			const { stats, lastCommitted } = await new Promise<FromWorker>((resolve, reject) => {
				worker.once('message', resolve);
				worker.once('error', reject);
				worker.once('exit', (code) => reject(new Error(`worker exited without stats (${code})`)));
			});
			expect(stats.lastCommittedTransaction).toEqual(expected);
			expect(lastCommitted).toEqual(log.getLastCommitted());
		}));
});
