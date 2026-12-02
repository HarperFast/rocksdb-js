import {
	CorruptFrameError,
	RocksDatabase,
	TransactionLogGapError,
	TransactionLogUntilUnreachedError,
	type PositionedTransactionEntry,
	type TransactionEntry,
	type TransactionLog,
	type TransactionLogIterator,
	type TransactionLogPosition,
} from '../src/index.ts';
import { constants, resetTestSwitchesForTesting } from '../src/load-binding.ts';
import { dbRunner } from './lib/util.ts';
import { unlinkSync } from 'node:fs';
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

function fillSegments(db: RocksDatabase, log: TransactionLog, transactions = 30) {
	for (let i = 0; i < transactions; i++) {
		const entries = Array.from({ length: (i % 3) + 1 }, (_, j) => `t${i}e${j}`.padEnd(10, '.'));
		add(db, log, ...entries);
	}
	const all = Array.from(log.query({ start: 0 }), (entry) => ({
		text: entry.data.toString(),
		endTxn: entry.endTxn,
		nextPosition: entry.nextPosition,
	}));
	expect(all.at(-1)!.nextPosition.sequence).toBeGreaterThan(3);
	return all;
}

describe('Transaction log positions', () => {
	afterEach(() => {
		RocksDatabase.config({ transactionLogAbortMarkers: false });
		resetTestSwitchesForTesting();
	});

	it('gives each entry the position after it, which after a transaction is the end of it', () =>
		dbRunner(({ db }) => {
			const log = db.useLog('foo');
			add(db, log, 'a1', 'a2');
			add(db, log, 'b1');
			const [a1, a2, b1] = Array.from(log.query({ start: 0 }));
			const afterA1 = FILE_HEADER + ENTRY_HEADER + 2;
			const afterA = afterA1 + ENTRY_HEADER + 2;
			expect([a1.endTxn, a2.endTxn, b1.endTxn]).toEqual([false, true, true]);
			expect(a1.nextPosition).toEqual({ sequence: 1, offset: afterA1 });
			expect(a2.nextPosition).toEqual({ sequence: 1, offset: afterA });
			expect(b1.nextPosition).toEqual(log.getStats().lastCommittedPosition);
			expect(Object.keys(a1)).toEqual(['timestamp', 'endTxn', 'data']);
			expect(JSON.parse(JSON.stringify(a1))).not.toHaveProperty('nextPosition');
			expect(a1.nextPosition).not.toBe(a1.nextPosition);
			for (const replacement of [Buffer.from('a2'), b1.data, a2.data.subarray(1)]) {
				a2.data = replacement;
				expect(() => a2.nextPosition).toThrow(TypeError);
			}
			const peeking = log.query({ start: 0 });
			expect(peeking.peek().value!.nextPosition).toEqual(a1.nextPosition);
			expect(peeking.next().value!.nextPosition).toEqual(a1.nextPosition);
		}));

	it('resumes from any entry with exactly the entries after it, across rotations', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const all = fillSegments(db, log);
			const segmentEnds = all.filter(
				(entry, i) => all[i + 1] && all[i + 1].nextPosition.sequence !== entry.nextPosition.sequence
			);
			expect(segmentEnds.length).toBeGreaterThan(2);
			for (let i = 0; i < all.length; i++) {
				expect(fromPosition(log, all[i].nextPosition), `after entry ${i}`).toEqual(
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
			const [a1, a2, b1] = Array.from(log.query({ start: 0 }));
			expect(new Set([a1, a2, b1].map((entry) => entry.timestamp))).toEqual(new Set([timestamp]));
			expect(fromPosition(log, a1.nextPosition)).toEqual(['a2', 'b1', 'c1']);
			expect(fromPosition(log, a2.nextPosition)).toEqual(['b1', 'c1']);
			expect(fromPosition(log, b1.nextPosition)).toEqual(['c1']);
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
			const all = Array.from(log.query({ start: 0 }), (entry) => ({
				text: entry.data.toString(),
				nextPosition: entry.nextPosition,
			}));
			expect(all.at(-1)!.nextPosition.sequence).toBeGreaterThan(1);
			for (let i = 0; i < all.length; i++) {
				expect(fromPosition(log, all[i].nextPosition)).toEqual(
					all.slice(i + 1).map((entry) => entry.text)
				);
			}
			const tail = log.getStats().lastCommittedPosition!;
			replicate('oldest', 1);
			expect(fromPosition(log, tail)).toEqual(['oldest'.padEnd(10, '.')]);
		}));

	it('reports a gap for a position in a missing segment, then continues at the survivor', () =>
		dbRunner(rotating, ({ db, dbPath }) => {
			let log = db.useLog('foo');
			const all = fillSegments(db, log);
			const inSegment2 = all.find(
				(entry, i) => entry.nextPosition.sequence === 2 && all[i + 1]?.nextPosition.sequence === 2
			)!;
			const survivors = all.filter((entry) => entry.nextPosition.sequence >= 3);
			db.close();
			unlinkSync(join(dbPath, 'transaction_logs', 'foo', '2.txnlog'));
			db.open();
			log = db.useLog('foo');
			for (const position of [inSegment2.nextPosition, { sequence: 2, offset: 0 }]) {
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
			const position = all.find((entry) => entry.nextPosition.sequence === 2)!.nextPosition;
			const survivors = all.filter((entry) => entry.nextPosition.sequence >= 3);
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
				const position = all.find((entry) => entry.nextPosition.sequence === 2)!.nextPosition;
				const survivors = all.filter((entry) => entry.nextPosition.sequence >= 4);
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
				({ db }, { db: reader }) => {
					const log = db.useLog('foo');
					const all = fillSegments(db, log);
					const position = all[2].nextPosition;
					db.flushSync();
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
				({ db }, { db: reader }) => {
					const log = db.useLog('foo');
					const all = fillSegments(db, log);
					const position = all[2].nextPosition;
					db.flushSync();
					db.purgeLogs({ name: 'foo', before: Date.now() + 1000 });
					const { fileCount, currentSequenceNumber } = log.getStats();
					expect(fileCount).toBe(0);
					const iterator = reader.useLog('foo').query({ startPosition: position });
					expect(() => iterator.next()).toThrow(
						expect.objectContaining({
							name: 'TransactionLogGapError',
							resumeLogId: currentSequenceNumber,
						})
					);
					expect(iterator.next().done).toBe(true);
					add(db, log, 'later');
					expect(texts(iterator)).toEqual(['later']);
				}
			)
	);

	it('rejects an offset that is not an entry boundary', () =>
		dbRunner(rotating, ({ db }) => {
			const log = db.useLog('foo');
			const all = fillSegments(db, log);
			const { sequence, offset } = all[1].nextPosition;
			const committed = log.getStats().lastCommittedPosition!;
			const extent = log.getLogFileSize(1);
			for (const bad of [
				{ sequence, offset: offset + 1 },
				{ sequence, offset: offset + ENTRY_HEADER },
				{ sequence: 1, offset: 1 },
				{ sequence: 1, offset: FILE_HEADER - 1 },
				{ sequence: 1, offset: FILE_HEADER + 1 },
				{ sequence: 1, offset: extent + 1 },
				{ sequence: 1, offset: 0xffffffff },
				{ sequence: committed.sequence, offset: committed.offset + 1 },
				{ sequence: committed.sequence + 1, offset: FILE_HEADER + ENTRY_HEADER + 1 },
				{ sequence: 1000, offset: 0 },
			]) {
				expect(() => log.query({ startPosition: bad }), JSON.stringify(bad)).toThrow(RangeError);
			}
			const head = log.getStats().currentSequenceNumber;
			for (const bad of [
				{ sequence: head + 1, offset: 0 },
				{ sequence: head + 2, offset: 0 },
			]) {
				expect(() => log.query({ startPosition: bad }), JSON.stringify(bad)).toThrow(RangeError);
			}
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
			const [a] = Array.from(log.query({ start: 0 }));
			db.transactionSync((txn) => {
				txn.setTimestamp(a.timestamp - 1_000_000);
				log.addEntry(Buffer.from('old'), txn.id);
			});
			add(db, log, 'b');
			expect(
				texts(log.query({ startPosition: a.nextPosition, end: a.timestamp - 500_000 }))
			).toEqual(['old']);

			const live = log.query();
			const replay = log.query({ startPosition: a.nextPosition, until: live });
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
			const saved = JSON.stringify(all[5].nextPosition);
			db.close();
			db.open();
			expect(fromPosition(db.useLog('foo'), JSON.parse(saved))).toEqual(
				all.slice(6).map((entry) => entry.text)
			);
		}));

	describe('starting inside a transaction that is not resolved yet', () => {
		// Attempt 1 logs both entries and loses a commit conflict; the retry holds the transaction
		// open with its batch logged but neither committed nor marked aborted.
		async function pinned(db: RocksDatabase, log: TransactionLog, commit: boolean) {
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
				log.addEntry(Buffer.from('before'), txn.id);
				await txn.put('k', 'conflict');
			});
			competed();
			const first = await Promise.race([retrying, settled]);
			if (first !== 'retrying') throw first;
			const uncommitted = Array.from(log.query({ start: 0, readUncommitted: true }));
			const positionAfter = (text: string) =>
				uncommitted.find((entry) => entry.data.toString() === text)!.nextPosition;
			return {
				transaction,
				release,
				before: positionAfter('before'),
				inside: positionAfter('pinned-1'),
			};
		}

		it('skips a batch already marked aborted from a start before or inside it', () =>
			dbRunner(async ({ db }) => {
				const log = db.useLog('foo');
				const { transaction, release, before, inside } = await pinned(db, log, false);
				release();
				await expect(transaction).rejects.toThrow('give up');
				add(db, log, 'after');
				expect(texts(log.query({ start: 0 }))).toEqual(['before', 'after']);
				expect(fromPosition(log, before)).toEqual(['after']);
				expect(fromPosition(log, inside)).toEqual(['after']);
			}));

		it.each([
			{ commit: false, expected: ['after'] },
			{ commit: true, expected: ['pinned-2', 'after'] },
		])(
			'decides whether the batch was aborted only once it is committed past (commit: $commit)',
			({ commit, expected }) =>
				dbRunner(async ({ db }) => {
					const log = db.useLog('foo');
					const { transaction, release, inside } = await pinned(db, log, commit);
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
					if (commit) {
						await transaction;
					} else {
						await expect(transaction).rejects.toThrow('give up');
					}
					expect(texts(iterator)).toEqual(expected);
				})
		);
	});

	describe('with a segment that cannot be mapped at query time', () => {
		function unmappable(log: TransactionLog) {
			log._logBuffers?.clear();
			log._currentLogBuffer = undefined;
			return vi.spyOn(log, '_getMemoryMapOfFile').mockReturnValue(undefined);
		}

		it('proves the position once the segment maps, then reads from it', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				add(db, log, 'a1', 'a2');
				add(db, log, 'b');
				const [a1] = Array.from(log.query({ start: 0 }));
				const map = unmappable(log);
				let iterator!: TransactionLogIterator;
				try {
					iterator = log.query({ startPosition: a1.nextPosition });
					expect(iterator.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
				expect(texts(iterator)).toEqual(['a2', 'b']);
			}));

		it('proves a position in an older segment from its size while it stays unmappable', () =>
			dbRunner(rotating, ({ db }) => {
				const log = db.useLog('foo');
				const all = fillSegments(db, log);
				const end = log.getLogFileSize(1);
				const fromSegment2 = all
					.filter((entry) => entry.nextPosition.sequence >= 2)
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
					const past = log.query({ startPosition: { sequence: 1, offset: end + 1 } });
					expect(() => past.next()).toThrow(RangeError);
					expect(past.next().done).toBe(true);
					expect(texts(log.query({ startPosition: { sequence: 1, offset: end } }))).toEqual(
						fromSegment2
					);
				} finally {
					map.mockRestore();
				}
			}));

		it('does not let an unproved start position serve as an until bound', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				add(db, log, 'a1', 'a2');
				add(db, log, 'b');
				const [a1] = Array.from(log.query({ start: 0 }));
				const map = unmappable(log);
				let bound!: TransactionLogIterator;
				try {
					bound = log.query({ startPosition: { sequence: 1, offset: a1.nextPosition.offset + 1 } });
				} finally {
					map.mockRestore();
				}
				const follower = log.query({ start: 0, until: bound });
				expect(() => follower.next()).toThrow(TransactionLogUntilUnreachedError);
				expect(() => bound.next()).toThrow(RangeError);
				expect(texts(follower)).toEqual(['a1', 'a2', 'b']);
			}));

		it('rejects an offset that is not a boundary once the segment maps', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				add(db, log, 'a1', 'a2');
				const [a1] = Array.from(log.query({ start: 0 }));
				const map = unmappable(log);
				let iterator!: TransactionLogIterator;
				try {
					iterator = log.query({
						startPosition: { sequence: 1, offset: a1.nextPosition.offset + 1 },
					});
					expect(iterator.next().done).toBe(true);
				} finally {
					map.mockRestore();
				}
				expect(() => iterator.next()).toThrow(RangeError);
				expect(iterator.next().done).toBe(true);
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

		it.each([
			['a zero', 0],
			['a NaN', Number.NaN],
		])('rejects a position past %s timestamp, where the reader stops', (_, timestamp) =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				for (let i = 0; i < 20; i++) add(db, log, `${i % 10}`);
				const frame = (i: number) => FILE_HEADER + i * (ENTRY_HEADER + 1);
				const map = damaged(log, (copy) => copy.writeDoubleBE(timestamp, frame(3)));
				try {
					expect(texts(log.query({ start: 0 }))).toEqual(['0', '1', '2']);
					expect(fromPosition(log, { sequence: 1, offset: frame(3) })).toEqual([]);
					expect(() => log.query({ startPosition: { sequence: 1, offset: frame(5) } })).toThrow(
						RangeError
					);
				} finally {
					map.mockRestore();
				}
			})
		);

		it('starts at the live watermark without walking the frames before it', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				for (let i = 0; i < 20; i++) add(db, log, `${i % 10}`);
				const frame = (i: number) => FILE_HEADER + i * (ENTRY_HEADER + 1);
				const watermark = log.getStats().lastCommittedPosition!;
				expect(watermark).toEqual({ sequence: 1, offset: frame(20) });
				// no framing resumes after frame 2, so a walk to any later offset fails
				const map = damaged(log, (copy) => {
					for (let i = 2; i < 20; i++) copy.writeUInt32BE(0, frame(i) + 8);
				});
				try {
					expect(log.query({ startPosition: watermark }).next().done).toBe(true);
					expect(() => log.query({ startPosition: { sequence: 1, offset: frame(19) } })).toThrow(
						RangeError
					);
				} finally {
					map.mockRestore();
				}
			}));

		it('accepts the positions a reader yields past the break and rejects ones inside it', () =>
			dbRunner(({ db }) => {
				const log = db.useLog('foo');
				for (let i = 0; i < 20; i++) add(db, log, `${i % 10}`);
				const frame = (i: number) => FILE_HEADER + i * (ENTRY_HEADER + 1);
				const map = damaged(log, (copy) => {
					for (let i = 2; i < 6; i++) copy.writeUInt32BE(0, frame(i) + 8);
				});
				try {
					const reader = log.query({ start: 0 });
					const past: PositionedTransactionEntry[] = [];
					let breaks = 0;
					for (let step = 0; step < 40; step++) {
						try {
							const result = reader.next();
							if (result.done) break;
							past.push(result.value);
						} catch (error) {
							expect(error).toBeInstanceOf(CorruptFrameError);
							breaks++;
						}
					}
					expect(breaks).toBe(1);
					const resumed = past.findIndex((entry) => entry.nextPosition.offset > frame(6));
					expect(resumed).toBeGreaterThan(1);
					for (let i = resumed; i < past.length; i++) {
						expect(fromPosition(log, past[i].nextPosition)).toEqual(texts(past.slice(i + 1)));
					}
					for (const inside of [frame(3), frame(4) + 1]) {
						expect(() => log.query({ startPosition: { sequence: 1, offset: inside } })).toThrow(
							RangeError
						);
					}
				} finally {
					map.mockRestore();
				}
			}));
	});
});
