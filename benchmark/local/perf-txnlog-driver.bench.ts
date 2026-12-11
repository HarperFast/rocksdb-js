import { type BenchmarkContext, concurrent, describe } from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark, type LMDBDatabase } from './lmdb.ts';

describe('Transaction log perf driver', () => {
	const data = Buffer.alloc(100, 0xab);

	describe('write log with 100 byte records (WAL disabled, tight loop)', () => {
		benchmark(
			concurrent({
				async setup(ctx: BenchmarkContext<LMDBDatabase>) {
					ctx.index = Date.now();
				},
				bench(ctx: BenchmarkContext<LMDBDatabase>) {
					const { db } = ctx;
					return db.put(String(ctx.index++), data) as unknown as Promise<void>;
				},
				restEachTurn: false,
			})
		);
	});
});
