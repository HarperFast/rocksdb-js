import {
	benchmark,
	type BenchmarkContext,
	concurrent,
	describe,
	random,
} from '../src/harness/index.ts';
import { setImmediate as rest } from 'node:timers/promises';

describe('Transaction log', () => {
	const ENTRY_COUNT = 1000;
	const data = Buffer.alloc(100, 'a');

	benchmark({
		name: 'create an unbounded transaction-log query',
		mode: 'essential',
		setup(ctx: BenchmarkContext) {
			ctx.log = ctx.db.useLog('0');
			ctx.db.transactionSync((txn) => ctx.log.addEntry(data, txn.id));
		},
		bench({ log }) {
			log.query({ start: 0 });
		},
	});

	benchmark({
		name: 'drain a transaction-log query that filters every entry',
		mode: 'essential',
		setup(ctx: BenchmarkContext) {
			ctx.log = ctx.db.useLog('0');
			ctx.db.transactionSync((txn) => {
				txn.setTimestamp(10_000);
				for (let i = 0; i < 10_000; i++) ctx.log.addEntry(Buffer.from('x'), txn.id);
			});
		},
		bench({ log }) {
			log.query({ start: 0, end: 1 }).next();
		},
	});

	function writeDrainLog(ctx: BenchmarkContext) {
		if (ctx.log) return;
		ctx.log = ctx.db.useLog('0');
		for (let t = 0; t < 1000; t++) {
			ctx.db.transactionSync((txn) => {
				for (let i = 0; i < 10; i++) ctx.log.addEntry(data, txn.id);
			});
		}
	}

	benchmark({
		name: 'drain a 10,000-entry transaction-log query',
		mode: 'essential',
		setup: writeDrainLog,
		bench({ log }) {
			let _last: number | undefined;
			for (const entry of log.query({ start: 0 })) _last = entry.timestamp;
		},
	});

	benchmark({
		name: 'drain a 10,000-entry transaction-log query, reading every position',
		requires: ['logPosition'],
		setup: writeDrainLog,
		bench({ log }) {
			let _last: number | undefined;
			const iterator = log.query({ start: 0 });
			for (const _entry of iterator) _last = iterator.position.offset;
		},
	});

	benchmark({
		name: 'drain a 10,000-entry transaction-log query, reading the position at each transaction end',
		requires: ['logPosition'],
		setup: writeDrainLog,
		bench({ log }) {
			let _last: number | undefined;
			const iterator = log.query({ start: 0 });
			for (const entry of iterator) {
				if (entry.endTxn) _last = iterator.position.offset;
			}
		},
	});

	benchmark({
		name: 'start a transaction-log query near the end of a full 16 MB segment',
		requires: ['logPosition'],
		timeout: 120_000,
		setup(ctx: BenchmarkContext) {
			if (ctx.log) return;
			const log = ctx.db.useLog('0');
			ctx.log = log;
			while (log.getLogFileSize(1) < 16 * 1024 * 1024 - 20_000 && log.getLogFileSize(2) === 0) {
				ctx.db.transactionSync((txn) => {
					for (let i = 0; i < 100; i++) log.addEntry(data, txn.id);
				});
			}
			let last;
			const iterator = log.query({ start: 0 });
			for (const _entry of iterator) {
				if (iterator.position.sequence !== 1) break;
				ctx.position = last;
				last = iterator.position;
			}
		},
		bench({ log, position }) {
			log.query({ startPosition: position }).next();
		},
	});

	benchmark({
		name: 'write with a transaction-bound log',
		mode: 'essential',
		bench({ db }: BenchmarkContext) {
			db.transactionSync((txn) => txn.useLog('0').addEntry(data));
		},
	});

	describe('write log with 100 byte records', () => {
		benchmark(
			concurrent({
				async setup(ctx: BenchmarkContext) {
					const db = ctx.db;
					const log = db.useLog('0');
					ctx.log = log;
				},
				async bench({ db, log }) {
					await db.transaction((txn) => {
						log.addEntry(data, txn.id);
					});
					await rest();
				},
			})
		);
	});
	describe('read 100 iterators while write log with 100 byte records', () => {
		benchmark(
			concurrent({
				mode: 'essential',
				async setup(ctx: BenchmarkContext) {
					const db = ctx.db;
					const log = db.useLog('0');
					ctx.log = log;
					ctx.iterators = Array(100)
						.fill(null)
						.map(() => log.query({ start: 1 }));
				},
				bench({ db, iterators, log }) {
					let _last: number | undefined;
					for (let iterator of iterators) {
						for (let entry of iterator) {
							_last = entry.timestamp;
						}
					}
					return db.transaction((txn) => {
						log.addEntry(data, txn.id);
					}) as Promise<void>;
				},
				concurrencyMaximum: 2,
			})
		);
	});
	describe('read one entry from random position from log with 1000 100 byte records', () => {
		benchmark({
			mode: 'essential',
			async setup(ctx: BenchmarkContext) {
				const db = ctx.db;
				const log = db.useLog('0');
				ctx.log = log;
				const value = Buffer.alloc(100, 'a');
				ctx.start = Date.now();
				for (let i = 0; i < ENTRY_COUNT; i++) {
					await db.transaction(async (txn) => {
						log.addEntry(value, txn.id);
					});
					await new Promise((resolve) => setTimeout(resolve, 1));
				}
				ctx.duration = Date.now() - ctx.start;
			},
			async bench({ log, start, duration }) {
				for (let _entry of log.query({ start: start + random() * duration })) {
					break; // read just one
				}
			},
		});
	});
});
