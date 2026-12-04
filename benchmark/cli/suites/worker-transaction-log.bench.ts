import {
	workerBenchmark as benchmark,
	type BenchmarkContext,
	concurrent,
	describe,
} from '../src/harness/index.ts';

describe('Transaction log with workers', () => {
	const data = Buffer.alloc(100, 'a');

	describe('write log with 100 byte records', () => {
		benchmark(
			concurrent({
				mode: 'essential',
				numWorkers: 4,
				async setup(ctx: BenchmarkContext) {
					const db = ctx.db;
					const log = db.useLog('0');
					ctx.log = log;
				},
				bench({ db, log }) {
					return db.transaction((txn) => {
						log.addEntry(data, txn.id);
					}) as Promise<void>;
				},
			})
		);
	});
});
