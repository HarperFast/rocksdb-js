import { type BenchmarkContext, concurrent, describe, random } from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark, type LMDBDatabase } from './lmdb.ts';

describe('Transaction log', () => {
	const ENTRY_COUNT = 1000;
	const data = Buffer.alloc(100, 'a');

	describe('write log with 100 byte records', () => {
		benchmark(
			concurrent({
				async setup(ctx: BenchmarkContext<LMDBDatabase>) {
					let start = Date.now();
					ctx.index = start;
				},
				bench(ctx: BenchmarkContext<LMDBDatabase>) {
					const { db } = ctx;
					return db.put(String(ctx.index++), data) as unknown as Promise<void>;
				},
			})
		);
	});
	describe('read 100 iterators while write log with 100 byte records', () => {
		benchmark(
			concurrent({
				mode: 'essential',
				async setup(ctx: BenchmarkContext<LMDBDatabase>) {
					let start = Date.now();
					ctx.index = start;
					ctx.last = 0;
				},
				bench(ctx: BenchmarkContext<LMDBDatabase>) {
					const { db } = ctx;
					for (let i = 0; i < 100; i++) {
						for (let { key } of db.getRange({ start: ctx.last })) {
							ctx.last = key + 1;
						}
					}
					return db.put(String(ctx.index++), data) as unknown as Promise<void>;
				},
				concurrencyMaximum: 2,
			})
		);
	});
	describe('read one entry from random position from log with 1000 100 byte records', () => {
		benchmark({
			mode: 'essential',
			async setup(ctx: BenchmarkContext<LMDBDatabase>) {
				let start = Date.now();
				const value = Buffer.alloc(100, 'a');
				ctx.start = start;
				for (let i = 0; i < ENTRY_COUNT; i++) {
					ctx.db.putSync((start + i) as unknown as string, value);
				}
				ctx.duration = ENTRY_COUNT;
			},
			async bench({ db, start, duration }) {
				for (let _entry of db.getRange({ start: start + random() * duration })) {
					break; // read just one
				}
			},
		});
	});
});
