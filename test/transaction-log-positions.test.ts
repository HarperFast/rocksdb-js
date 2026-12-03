import {
	CorruptFrameError,
	RocksDatabase,
	TransactionLogGapError,
	type TransactionEntry,
	type TransactionLog,
	type TransactionLogIterator,
	type TransactionLogPosition,
} from '../src/index.ts';
import { constants, resetTestSwitchesForTesting } from '../src/load-binding.ts';
import { dbRunner } from './lib/util.ts';
import { readFileSync, truncateSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';

const {
	TRANSACTION_LOG_FILE_HEADER_SIZE: FILE_HEADER,
	TRANSACTION_LOG_ENTRY_HEADER_SIZE: ENTRY_HEADER,
} = constants;

const rotating = { dbOptions: [{ transactionLogMaxSize: 200 }] };

function add(db: RocksDatabase, log: TransactionLog, ...texts: string[]) {
	db.transactionSync((txn) => {
		// a database write too, so a flush has something to flush and retention can purge
		txn.putSync('key', texts[0]);
		for (const text of texts) log.addEntry(Buffer.from(text), txn.id);
	});
}

function texts(iterator: Iterable<TransactionEntry>) {
	return Array.from(iterator, (entry) => entry.data.toString());
}

function fromPosition(log: TransactionLog, startPosition: TransactionLogPosition) {
	return texts(log.query({ startPosition }));
}

function withPositions(iterator: TransactionLogIterator) {
	const read: { text: string; timestamp: number; position: TransactionLogPosition }[] = [];
	for (const entry of iterator) {
		read.push({
			text: entry.data.toString(),
			timestamp: entry.timestamp,
			position: iterator.position,
		});
	}
	return read;
}

function fillSegments(db: RocksDatabase, log: TransactionLog, transactions = 30) {
	for (let i = 0; i < transactions; i++) {
		const entries = Array.from({ length: (i % 3) + 1 }, (_, j) => `t${i}e${j}`.padEnd(10, '.'));
		add(db, log, ...entries);
	}
	const all = withPositions(log.query({ start: 0 }));
	expect(all.at(-1)!.position.sequence).toBeGreaterThan(3);
	return all;
}

// Attempt 1 logs its entries and loses a commit conflict to a transaction that logs `competitor`
// (when given); the retry holds the transaction open with its batch logged but neither committed nor
// marked aborted until `release()`.
async function pinned(
	db: RocksDatabase,
	log: TransactionLog,
	commit: boolean,
	competitor: string | null = 'before'
) {
	RocksDatabase.config({ transactionLogAbortMarkers: true });
	let release!: () => void;
	const gate = new Promise<void>((resolve) => (release = resolve));
	let staged!: () => void;
	const firstStaged = new Promise<void>((resolve) => (staged = resolve));
	let competed!: () => void;
	const competitorCommitted = new Promise<void>((resolve) => (competed = resolve));
	let retried!: () => void;
	const retrying = new Promise<string>((resolve) => (retried = () => resolve('retrying')));
	const transaction = db.transaction(async (txn, attempt) => {
		if (attempt === 1) {
			log.addEntry(Buffer.from('pinned-1'), txn.id);
			log.addEntry(Buffer.from('pinned-2'), txn.id);
			await txn.put('k', 'pinned');
			staged();
			await competitorCommitted;
			return;
		}
		expect(txn.logWritten()).toBe(true);
		retried();
		await gate;
		if (!commit) throw new Error('give up');
	});
	const settled = transaction.then(
		() => new Error('the transaction committed without retrying'),
		(error) => error
	);
	const staging = await Promise.race([firstStaged.then(() => 'staged'), settled]);
	if (staging !== 'staged') throw staging;
	await db.transaction(async (txn) => {
		if (competitor) log.addEntry(Buffer.from(competitor), txn.id);
		await txn.put('k', 'conflict');
	});
	competed();
	const first = await Promise.race([retrying, settled]);
	if (first !== 'retrying') throw first;
	const uncommitted = withPositions(log.query({ start: 0, readUncommitted: true }));
	return {
		transaction,
		release,
		positionAfter: (text: string) => uncommitted.find((entry) => entry.text === text)!.position,
	};
}

describe('Transaction log positions', () => {
	afterEach(() => {
		RocksDatabase.config({ transactionLogAbortMarkers: false });
		resetTestSwitchesForTesting();
	});

	it('reports the position after each entry it returns, which after a transaction is its end', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a1', 'a2');
			add(db, log, 'b1');
			const afterA1 = FILE_HEADER + ENTRY_HEADER + 2;
			const afterA = afterA1 + ENTRY_HEADER + 2;
			const iterator = log.query({ start: 0 });
			expect(iterator.position).toEqual({ sequence: 1, offset: FILE_HEADER });
			const a1 = iterator.next().value!;
			expect(iterator.position).toEqual({ sequence: 1, offset: afterA1 });
			expect(iterator.next().value!.endTxn).toBe(true);
			expect(iterator.position).toEqual({ sequence: 1, offset: afterA });
			iterator.next();
			const end = log.getStats().lastCommittedPosition!;
			expect(iterator.position).toEqual(end);
			expect(iterator.next().done).toBe(true);
			expect(iterator.position).toEqual(end);
			expect(iterator.position).not.toBe(iterator.position);
			expect(Object.keys(a1)).toEqual(['timestamp', 'endTxn', 'data']);

			add(db, log, 'c1');
			expect(fromPosition(log, end)).toEqual(['c1']);
			expect(texts(iterator)).toEqual(['c1']);
			expect(iterator.position).toEqual(log.getStats().lastCommittedPosition);
		}));

	it('moves the position only when next() returns an entry', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a');
			const [a] = Array.from(log.query({ start: 0 }));
			db.transactionSync((txn) => {
				txn.setTimestamp(a.timestamp - 1_000_000);
				log.addEntry(Buffer.from('old'), txn.id);
			});
			add(db, log, 'b');

			const peeking = log.query({ start: 0 });
			const start = peeking.position;
			expect(peeking.peek().value!.data.toString()).toBe('a');
			expect(peeking.position).toEqual(start);
			peeking.next();
			const afterA = peeking.position;
			expect(afterA).not.toEqual(start);
			expect(peeking.peek().value!.data.toString()).toBe('old');
			expect(peeking.position).toEqual(afterA);
			peeking.next();
			expect(fromPosition(log, peeking.position)).toEqual(['b']);

			const filtered = log.query({ startPosition: afterA, end: a.timestamp - 500_000 });
			expect(texts(filtered)).toEqual(['old']);
			expect(filtered.position).toEqual(peeking.position);
		}));

	it('reports where each kind of query starts before its first entry', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const all = fillSegments(db, log);
			for (const options of [
				{},
				{ start: 0 },
				{ start: all[10].timestamp, exactStart: true },
				{ startFromLastFlushed: true },
				{ startPosition: all[4].position },
			]) {
				const query = log.query(options);
				expect(fromPosition(log, query.position), JSON.stringify(options)).toEqual(texts(query));
			}
			expect(log.query({ startPosition: { sequence: 1, offset: 0 } }).position).toEqual({
				sequence: 1,
				offset: FILE_HEADER,
			});
			expect(log.query().position).toEqual(log.getStats().lastCommittedPosition);
		}));

	it('resumes from any entry with exactly the entries after it, across rotations', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const all = fillSegments(db, log);
			const segmentEnds = all.filter(
				(entry, i) => all[i + 1] && all[i + 1].position.sequence !== entry.position.sequence
			);
			expect(segmentEnds.length).toBeGreaterThan(2);
			for (let i = 0; i < all.length; i++) {
				expect(fromPosition(log, all[i].position), `after entry ${i}`).toEqual(
					all.slice(i + 1).map((entry) => entry.text)
				);
			}
			const everything = all.map((entry) => entry.text);
			expect(fromPosition(log, { sequence: 1, offset: 0 })).toEqual(everything);
			expect(fromPosition(log, { sequence: 1, offset: FILE_HEADER })).toEqual(everything);
		}));

	it('starts at the committed watermark of an idle log, then yields the next commit', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'before');
			const iterator = log.query({ startPosition: log.getStats().lastCommittedPosition! });
			expect(iterator.next().done).toBe(true);
			add(db, log, 'next-1', 'next-2');
			expect(texts(iterator)).toEqual(['next-1', 'next-2']);
			expect(iterator.next().done).toBe(true);
		}));

	it('starts at the watermark of a log nothing was written to or read from yet', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			const position = log.getStats().lastCommittedPosition!;
			expect(position).toEqual({ sequence: 1, offset: FILE_HEADER });
			expect(log.getLogFileSize(1)).toBe(0);
			const iterator = log.query({ startPosition: position });
			expect(iterator.next().done).toBe(true);
			add(db, log, 'first');
			expect(texts(iterator)).toEqual(['first']);
		}));

	it('starts at a watermark at the end of a segment, then reads past the rotation', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			// 10-byte entries fill 8 frames of a 200-byte segment; the 9th rotates before it is written
			for (let i = 0; i < 8; i++) add(db, log, `e${i}`.padEnd(10, '.'));
			const position = log.getStats().lastCommittedPosition!;
			expect(position).toEqual({ sequence: 1, offset: log.getLogFileSize(1) });
			expect(log.getLogFileSize(2)).toBe(0);
			const iterator = log.query({ startPosition: position });
			expect(iterator.next().done).toBe(true);
			add(db, log, 'next'.padEnd(10, '.'));
			expect(log.getLogFileSize(2)).toBeGreaterThan(0);
			expect(texts(iterator)).toEqual(['next'.padEnd(10, '.')]);
		}));

	it('starts at a watermark that names a segment not created yet', () =>
		dbRunner({ dbOptions: [{ transactionLogMaxSize: 500 }] }, ({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'x'.repeat(600));
			const position = log.getStats().lastCommittedPosition!;
			expect(position).toEqual({ sequence: 2, offset: 0 });
			expect(() => log.query({ startPosition: { sequence: 3, offset: 0 } })).toThrow(RangeError);
			const iterator = log.query({ startPosition: position });
			expect(iterator.next().done).toBe(true);
			add(db, log, 'later');
			expect(texts(iterator)).toEqual(['later']);
		}));

	it('returns a transaction with an earlier timestamp that committed after the position', () =>
		dbRunner(async ({ db }) => {
			const log = db.useLog('foo');
			let release!: () => void;
			const gate = new Promise<void>((resolve) => (release = resolve));
			let started!: () => void;
			const earlyStarted = new Promise<void>((resolve) => (started = resolve));
			const early = db.transaction(async (txn) => {
				log.addEntry(Buffer.from('early'), txn.id);
				started();
				await gate;
			});
			await earlyStarted;
			await db.transaction(async (txn) => {
				log.addEntry(Buffer.from('late'), txn.id);
			});
			const position = log.getStats().lastCommittedPosition!;
			const [late] = Array.from(log.query({ start: 0 }));
			release();
			await early;

			const entries = Array.from(log.query({ startPosition: position }));
			expect(texts(entries)).toEqual(['early']);
			expect(entries[0].timestamp).toBeLessThan(late.timestamp);
			expect(texts(log.query({ start: late.timestamp, exclusiveStart: true }))).toEqual([]);
		}));

	it('separates transactions that share a timestamp', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			const timestamp = Date.now() - 60_000;
			for (const entries of [['a1', 'a2'], ['b1'], ['c1']]) {
				db.transactionSync((txn) => {
					txn.setTimestamp(timestamp);
					for (const text of entries) log.addEntry(Buffer.from(text), txn.id);
				});
			}
			const [a1, a2, b1] = withPositions(log.query({ start: 0 }));
			expect(new Set([a1, a2, b1].map((entry) => entry.timestamp))).toEqual(new Set([timestamp]));
			expect(fromPosition(log, a1.position)).toEqual(['a2', 'b1', 'c1']);
			expect(fromPosition(log, a2.position)).toEqual(['b1', 'c1']);
			expect(fromPosition(log, b1.position)).toEqual(['c1']);
			expect(texts(log.query({ start: timestamp, exactStart: true }))).toEqual([
				'a1',
				'a2',
				'b1',
				'c1',
			]);
		}));

	it('follows a log whose transactions arrive with out-of-order timestamps', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const base = Date.now() - 3_600_000;
			const replicate = (text: string, offset: number) =>
				db.transactionSync((txn) => {
					txn.setTimestamp(base + offset);
					txn.putSync(text, offset);
					log.addEntry(Buffer.from(text.padEnd(10, '.')), txn.id);
				});
			const offsets = [5000, 1000, 3000, 1000, 2000, 9000, 4000, 1500, 8000, 2500, 7000, 500];
			offsets.forEach((offset, i) => replicate(`r${i}`, offset));
			const all = withPositions(log.query({ start: 0 }));
			expect(all.at(-1)!.position.sequence).toBeGreaterThan(1);
			for (let i = 0; i < all.length; i++) {
				expect(fromPosition(log, all[i].position)).toEqual(
					all.slice(i + 1).map((entry) => entry.text)
				);
			}
			const tail = log.getStats().lastCommittedPosition!;
			replicate('oldest', 1);
			expect(fromPosition(log, tail)).toEqual(['oldest'.padEnd(10, '.')]);
		}));

	it.skipIf(process.platform === 'win32').each([false, true])(
		'starts the watermark at the bytes the flushed segment has when the flushed state is past them (later segment: %s)',
		(laterSegment) =>
			dbRunner(async ({ db, dbPath }) => {
				let log = db.useLog('foo');
				for (let i = 0; i < 5; i++) add(db, log, `t${i}`);
				const read = withPositions(log.query({ start: 0 }));
				const end = read.at(-1)!.position;
				db.flushSync();
				await vi.waitFor(() => expect(log.getStats().lastFlushedPosition).toEqual(end), {
					timeout: 5000,
				});
				db.close();
				// a power loss that kept txn.state but not the last two transactions' bytes
				const directory = join(dbPath, 'transaction_logs', 'foo');
				const cut = read[2].position;
				truncateSync(join(directory, '1.txnlog'), cut.offset);
				if (laterSegment) {
					writeFileSync(
						join(directory, '2.txnlog'),
						readFileSync(join(directory, '1.txnlog')).subarray(0, FILE_HEADER)
					);
				}
				db.open();
				log = db.useLog('foo');
				const { lastCommittedPosition, lastFlushedPosition } = log.getStats();
				expect(lastFlushedPosition).toEqual(end);
				expect(lastCommittedPosition).toEqual(cut);
				add(db, log, 'after');
				expect(fromPosition(log, lastCommittedPosition!)).toEqual(['after']);
			})
	);

	it.skipIf(process.platform === 'win32')(
		'starts the watermark at the next segment when the flushed segment is gone',
		() =>
			dbRunner(async ({ db, dbPath }) => {
				let log = db.useLog('foo');
				for (let i = 0; i < 3; i++) add(db, log, `t${i}`);
				const read = withPositions(log.query({ start: 0 }));
				const end = read.at(-1)!.position;
				db.flushSync();
				await vi.waitFor(() => expect(log.getStats().lastFlushedPosition).toEqual(end), {
					timeout: 5000,
				});
				db.close();
				// retention removed segment 1 after a crash left segment 2 with only its header
				const directory = join(dbPath, 'transaction_logs', 'foo');
				writeFileSync(
					join(directory, '2.txnlog'),
					readFileSync(join(directory, '1.txnlog')).subarray(0, FILE_HEADER)
				);
				unlinkSync(join(directory, '1.txnlog'));
				db.open();
				log = db.useLog('foo');
				const { lastCommittedPosition, lastFlushedPosition } = log.getStats();
				expect(lastFlushedPosition).toEqual(end);
				expect(lastCommittedPosition).toEqual({ sequence: 2, offset: 0 });
				const tail = log.query({ startPosition: lastCommittedPosition! });
				expect(tail.next().done).toBe(true);
				const saved = log.query({ startPosition: read[0].position });
				expect(() => saved.next()).toThrow(TransactionLogGapError);
				add(db, log, 'after');
				expect(texts(tail)).toEqual(['after']);
				expect(texts(saved)).toEqual(['after']);
			})
	);

	it.skipIf(process.platform === 'win32')(
		'hides a transaction still committing after a restart lost bytes the flushed state covers',
		() =>
			dbRunner(async ({ db, dbPath }) => {
				let log = db.useLog('foo');
				for (let i = 0; i < 5; i++) add(db, log, `t${i}`);
				const end = log.getStats().lastCommittedPosition;
				db.flushSync();
				await vi.waitFor(() => expect(log.getStats().lastFlushedPosition).toEqual(end), {
					timeout: 5000,
				});
				db.close();
				// a power loss that kept txn.state but not the last two transactions' bytes
				truncateSync(
					join(dbPath, 'transaction_logs', 'foo', '1.txnlog'),
					FILE_HEADER + 3 * (ENTRY_HEADER + 2)
				);
				db.open();
				log = db.useLog('foo');
				// its batch lands on the lost offsets, below the flushed position
				const { transaction, release } = await pinned(db, log, true, null);
				expect(texts(log.query({ start: 0 }))).toEqual(['t0', 't1', 't2']);
				release();
				await transaction;
				expect(texts(log.query({ start: 0 }))).toEqual(['t0', 't1', 't2', 'pinned-1', 'pinned-2']);
			})
	);

	it('waits at one past the newest segment, then reads the entries written there', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			fillSegments(db, log);
			const next = log.getStats().currentSequenceNumber + 1;
			const iterator = log.query({ startPosition: { sequence: next, offset: 0 } });
			expect(iterator.next().done).toBe(true);
			for (let i = 0; i < 20; i++) add(db, log, `w${i}`.padEnd(10, '.'));
			expect(log.getStats().currentSequenceNumber).toBeGreaterThan(next);
			const fromNext = withPositions(log.query({ start: 0 }))
				.filter((entry) => entry.position.sequence >= next)
				.map((entry) => entry.text);
			expect(fromNext.length).toBeGreaterThan(0);
			expect(texts(iterator)).toEqual(fromNext);
		}));

	it('reports a gap for a position in a missing segment, then continues at the survivor', () =>
		dbRunner(rotating, ({ db, dbPath }) => {
			let log = db.useLog('foo');
			const all = fillSegments(db, log);
			const inSegment2 = all.find(
				(entry, i) => entry.position.sequence === 2 && all[i + 1]?.position.sequence === 2
			)!;
			const survivors = all.filter((entry) => entry.position.sequence >= 3);
			db.close();
			unlinkSync(join(dbPath, 'transaction_logs', 'foo', '2.txnlog'));
			db.open();
			log = db.useLog('foo');
			for (const position of [inSegment2.position, { sequence: 2, offset: 0 }]) {
				const iterator = log.query({ startPosition: position });
				expect(() => iterator.next()).toThrow(
					expect.objectContaining({ name: 'TransactionLogGapError', resumeLogId: 3 })
				);
				expect(texts(iterator)).toEqual(survivors.map((entry) => entry.text));
			}
		}));

	it('reports a gap for a missing start segment before its successor can be mapped', () =>
		dbRunner(rotating, ({ db, dbPath }) => {
			let log = db.useLog('foo');
			const all = fillSegments(db, log);
			const position = all.find((entry) => entry.position.sequence === 2)!.position;
			const survivors = all.filter((entry) => entry.position.sequence >= 3);
			db.close();
			unlinkSync(join(dbPath, 'transaction_logs', 'foo', '2.txnlog'));
			db.open();
			log = db.useLog('foo');
			const original = log._getMemoryMapOfFile;
			const map = vi
				.spyOn(log, '_getMemoryMapOfFile')
				.mockImplementation((sequence) =>
					sequence === 3 ? undefined : original.call(log, sequence)
				);
			let iterator!: TransactionLogIterator;
			try {
				iterator = log.query({ startPosition: position });
				expect(() => iterator.next()).toThrow(
					expect.objectContaining({ name: 'TransactionLogGapError', resumeLogId: 3 })
				);
				expect(iterator.next().done).toBe(true);
			} finally {
				map.mockRestore();
			}
			expect(texts(iterator)).toEqual(survivors.map((entry) => entry.text));
		}));

	it.skipIf(process.platform === 'win32')(
		'reports one gap, resuming past a registered successor that is gone from disk',
		() =>
			dbRunner(rotating, ({ db, dbPath }) => {
				let log = db.useLog('foo');
				const all = fillSegments(db, log);
				const position = all.find((entry) => entry.position.sequence === 2)!.position;
				const survivors = all.filter((entry) => entry.position.sequence >= 4);
				const logDirectory = join(dbPath, 'transaction_logs', 'foo');
				db.close();
				unlinkSync(join(logDirectory, '2.txnlog'));
				db.open();
				log = db.useLog('foo');
				// registered at open, then deleted out of band
				unlinkSync(join(logDirectory, '3.txnlog'));
				const original = log._getMemoryMapOfFile;
				const map = vi
					.spyOn(log, '_getMemoryMapOfFile')
					.mockImplementation((sequence) =>
						sequence === 4 ? undefined : original.call(log, sequence)
					);
				let iterator!: TransactionLogIterator;
				try {
					iterator = log.query({ startPosition: position });
					expect(() => iterator.next()).toThrow(
						expect.objectContaining({
							name: 'TransactionLogGapError',
							resumeLogId: 4,
							unavailableLogCount: 2,
						})
					);
					expect(iterator.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
				expect(texts(iterator)).toEqual(survivors.map((entry) => entry.text));
			})
	);

	it.skipIf(process.platform === 'win32')(
		'reports a gap for a position in a segment retention purged',
		() =>
			dbRunner(
				{ dbOptions: [rotating.dbOptions[0], rotating.dbOptions[0]] },
				async ({ db }, { db: reader }) => {
					const log = db.useLog('foo');
					const all = fillSegments(db, log);
					const position = all[2].position;
					const committed = log.getStats().lastCommittedPosition;
					db.flushSync();
					await vi.waitFor(() => expect(log.getStats().lastFlushedPosition).toEqual(committed), {
						timeout: 5000,
					});
					add(db, log, 'after-flush');
					db.purgeLogs({ name: 'foo', before: Date.now() + 1000 });
					expect(log.getLogFileSize(position.sequence)).toBe(0);
					// `log` may still map the purged segment and read it (invariant 30); this handle does not
					const iterator = reader.useLog('foo').query({ startPosition: position });
					expect(() => iterator.next()).toThrow(TransactionLogGapError);
					expect(texts(iterator)).toContain('after-flush');
				}
			)
	);

	it.skipIf(process.platform === 'win32')(
		'reports a gap for a purged position before anything is written after it',
		() =>
			dbRunner(
				{ dbOptions: [rotating.dbOptions[0], rotating.dbOptions[0]] },
				async ({ db }, { db: reader }) => {
					const log = db.useLog('foo');
					const all = fillSegments(db, log);
					const position = all[2].position;
					const committed = log.getStats().lastCommittedPosition;
					db.flushSync();
					await vi.waitFor(() => expect(log.getStats().lastFlushedPosition).toEqual(committed), {
						timeout: 5000,
					});
					db.purgeLogs({ name: 'foo', before: Date.now() + 1000 });
					const { fileCount, currentSequenceNumber, lastCommittedPosition } = log.getStats();
					expect(fileCount).toBe(0);
					const readerLog = reader.useLog('foo');
					const iterator = readerLog.query({ startPosition: position });
					expect(() => iterator.next()).toThrow(
						expect.objectContaining({
							name: 'TransactionLogGapError',
							resumeLogId: currentSequenceNumber,
						})
					);
					expect(iterator.next().done).toBe(true);
					const uncommitted = readerLog.query({ startPosition: position, readUncommitted: true });
					expect(() => uncommitted.next()).toThrow(TransactionLogGapError);
					const tail = readerLog.query({ startPosition: lastCommittedPosition! });
					expect(tail.next().done).toBe(true);
					add(db, log, 'later');
					expect(texts(iterator)).toEqual(['later']);
					expect(texts(tail)).toEqual(['later']);
				}
			)
	);

	it('rejects the offsets it can check without reading the segment', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			fillSegments(db, log);
			const committed = log.getStats().lastCommittedPosition!;
			const extent = log.getLogFileSize(1);
			for (const bad of [
				{ sequence: 1, offset: 1 },
				{ sequence: 1, offset: FILE_HEADER - 1 },
				{ sequence: 1, offset: extent + 1 },
				{ sequence: 1, offset: 0xffffffff },
				{ sequence: committed.sequence + 1, offset: FILE_HEADER + ENTRY_HEADER + 1 },
				{ sequence: 1000, offset: 0 },
			]) {
				expect(() => log.query({ startPosition: bad }), JSON.stringify(bad)).toThrow(RangeError);
			}
			// one past the writer's segment is the frontier a rotation publishes; further is not
			const current = log.getStats().currentSequenceNumber;
			expect(log.query({ startPosition: { sequence: current + 1, offset: 0 } }).next().done).toBe(
				true
			);
			expect(() => log.query({ startPosition: { sequence: current + 2, offset: 0 } })).toThrow(
				RangeError
			);
		}));

	it('rejects startPosition with a timestamp start or a malformed position', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a');
			const startPosition = { sequence: 1, offset: 0 };
			for (const options of [
				{ start: 0 },
				{ start: 1, exactStart: true },
				{ exactStart: true },
				{ exclusiveStart: true },
				{ startFromLastFlushed: true },
			]) {
				expect(() => log.query({ startPosition, ...options }), JSON.stringify(options)).toThrow(
					TypeError
				);
			}
			expect(
				texts(
					log.query({
						startPosition,
						start: undefined,
						exactStart: false,
						exclusiveStart: false,
						startFromLastFlushed: false,
					})
				)
			).toEqual(['a']);
			for (const bad of [
				null,
				5,
				{},
				{ sequence: 0, offset: 0 },
				{ sequence: 1.5, offset: 0 },
				{ sequence: 1, offset: -1 },
				{ sequence: 1, offset: Number.NaN },
				{ sequence: 2 ** 32, offset: 0 },
				{ sequence: '1', offset: 0 },
			]) {
				expect(
					() => log.query({ startPosition: bad as unknown as TransactionLogPosition }),
					JSON.stringify(bad)
				).toThrow(TypeError);
			}
		}));

	it('filters by end and stops at until as a timestamp start does', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a');
			const [a] = withPositions(log.query({ start: 0 }));
			db.transactionSync((txn) => {
				txn.setTimestamp(a.timestamp - 1_000_000);
				log.addEntry(Buffer.from('old'), txn.id);
			});
			add(db, log, 'b');
			expect(texts(log.query({ startPosition: a.position, end: a.timestamp - 500_000 }))).toEqual([
				'old',
			]);

			const live = log.query();
			const replay = log.query({ startPosition: a.position, until: live });
			expect(texts(replay)).toEqual(['old', 'b']);
			add(db, log, 'c');
			expect(replay.next().done).toBe(true);
			expect(texts(live)).toEqual(['c']);
			expect(texts(replay)).toEqual(['c']);
		}));

	it('round-trips a serialized position across a reopen', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const all = fillSegments(db, log);
			const saved = JSON.stringify(all[5].position);
			db.close();
			db.open();
			expect(fromPosition(db.useLog('foo'), JSON.parse(saved))).toEqual(
				all.slice(6).map((entry) => entry.text)
			);
		}));

	describe('starting inside a transaction that is not resolved yet', () => {
		it('skips a batch marked aborted from a start before it', () =>
			dbRunner(async ({ db }) => {
				const log = db.useLog('foo');
				const { transaction, release, positionAfter } = await pinned(db, log, false);
				const before = positionAfter('before');
				release();
				await expect(transaction).rejects.toThrow('give up');
				add(db, log, 'after');
				expect(texts(log.query({ start: 0 }))).toEqual(['before', 'after']);
				expect(fromPosition(log, before)).toEqual(['after']);
			}));

		it('waits at a start inside the batch until it commits, then reads the rest of it', () =>
			dbRunner(async ({ db }) => {
				const log = db.useLog('foo');
				const { transaction, release, positionAfter } = await pinned(db, log, true);
				const inside = positionAfter('pinned-1');
				const iterator = log.query({ startPosition: inside });
				expect(texts(log.query({ startPosition: inside, readUncommitted: true }))).toEqual([
					'pinned-2',
				]);
				await db.transaction(async (txn) => {
					log.addEntry(Buffer.from('after'), txn.id);
					await txn.put('other', 'v');
				});
				expect(iterator.next().done).toBe(true);
				release();
				await transaction;
				expect(texts(iterator)).toEqual(['pinned-2', 'after']);
			}));

		// the abort flag is on the batch's first entry, which a start inside the batch does not read
		it('reads the rest of an aborted batch from an uncommitted position inside it', () =>
			dbRunner(async ({ db }) => {
				const log = db.useLog('foo');
				const { transaction, release, positionAfter } = await pinned(db, log, false);
				const inside = positionAfter('pinned-1');
				release();
				await expect(transaction).rejects.toThrow('give up');
				add(db, log, 'after');
				expect(fromPosition(log, inside)).toEqual(['pinned-2', 'after']);
			}));
	});

	describe('with a segment that cannot be mapped at query time', () => {
		function unmappable(log: TransactionLog) {
			log._logBuffers?.clear();
			log._currentLogBuffer = undefined;
			return vi.spyOn(log, '_getMemoryMapOfFile').mockReturnValue(undefined);
		}

		it('reads from the position once the segment maps', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				add(db, log, 'a1', 'a2');
				add(db, log, 'b');
				const [a1] = withPositions(log.query({ start: 0 }));
				const map = unmappable(log);
				let iterator!: TransactionLogIterator;
				try {
					iterator = log.query({ startPosition: a1.position });
					expect(iterator.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
				expect(texts(iterator)).toEqual(['a2', 'b']);
			}));

		it('rejects an offset past an older segment that maps only after query()', () =>
			dbRunner(rotating, ({ db }) => {
				const log = db.useLog('foo');
				fillSegments(db, log);
				const end = log.getLogFileSize(1);
				log._logBuffers?.clear();
				log._currentLogBuffer = undefined;
				const map = vi.spyOn(log, '_getMemoryMapOfFile').mockReturnValueOnce(undefined);
				try {
					const past = log.query({ startPosition: { sequence: 1, offset: end + 1 } });
					expect(() => past.next()).toThrow(RangeError);
					expect(past.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
			}));

		it('continues at the next segment from the end of an older one that stays unmappable, and rejects past it', () =>
			dbRunner(rotating, ({ db }) => {
				const log = db.useLog('foo');
				const all = fillSegments(db, log);
				const end = log.getLogFileSize(1);
				const fromSegment2 = all
					.filter((entry) => entry.position.sequence >= 2)
					.map((entry) => entry.text);
				const original = log._getMemoryMapOfFile;
				log._logBuffers?.clear();
				log._currentLogBuffer = undefined;
				const map = vi
					.spyOn(log, '_getMemoryMapOfFile')
					.mockImplementation((sequence) =>
						sequence === 1 ? undefined : original.call(log, sequence)
					);
				try {
					expect(fromPosition(log, { sequence: 1, offset: end })).toEqual(fromSegment2);
					const past = log.query({ startPosition: { sequence: 1, offset: end + 1 } });
					expect(() => past.next()).toThrow(RangeError);
					expect(past.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
			}));
	});

	describe('with a damaged frame before the position', () => {
		// a follower's view of the file; the writer keeps the intact one
		function damaged(log: TransactionLog, damage: (copy: Buffer) => void) {
			const real = log._getMemoryMapOfFile(1)!;
			const copy = Buffer.from(new ArrayBuffer(real.length));
			real.copy(copy);
			Object.defineProperty(copy, 'readableExtent', { value: real.readableExtent });
			damage(copy);
			log._logBuffers?.clear();
			log._currentLogBuffer = undefined;
			return vi.spyOn(log, '_getMemoryMapOfFile').mockReturnValue(copy as typeof real);
		}

		it('resumes from the positions a reader yields past the break', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				for (let i = 0; i < 20; i++) add(db, log, `${i % 10}`);
				const frame = (i: number) => FILE_HEADER + i * (ENTRY_HEADER + 1);
				const map = damaged(log, (copy) => {
					for (let i = 2; i < 6; i++) copy.writeUInt32BE(0, frame(i) + 8);
				});
				try {
					const reader = log.query({ start: 0 });
					const past: { text: string; position: TransactionLogPosition }[] = [];
					let breaks = 0;
					for (let step = 0; step < 40; step++) {
						try {
							const result = reader.next();
							if (result.done) break;
							past.push({ text: result.value.data.toString(), position: reader.position });
						} catch (error) {
							expect(error).toBeInstanceOf(CorruptFrameError);
							breaks++;
						}
					}
					expect(breaks).toBe(1);
					const resumed = past.findIndex((entry) => entry.position.offset > frame(6));
					expect(resumed).toBeGreaterThan(1);
					for (let i = resumed; i < past.length; i++) {
						expect(fromPosition(log, past[i].position)).toEqual(
							past.slice(i + 1).map((entry) => entry.text)
						);
					}
				} finally {
					map.mockRestore();
				}
			}));
	});
});
