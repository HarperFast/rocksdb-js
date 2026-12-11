import { type BenchmarkContext, concurrent, describe } from '../cli/src/harness/index.ts';
import { lmdbWorkerBenchmark as benchmark, type LMDBDatabase } from './lmdb.ts';

describe('Transaction log with workers', () => {
	const data = Buffer.alloc(100, 'a');

	describe('write log with 100 byte records', () => {
		benchmark(
			concurrent({
				mode: 'essential',
				numWorkers: 4,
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
});
