import { benchmark, type BenchmarkContext, concurrent, describe } from '../src/harness/index.ts';

describe('Transaction log perf driver', () => {
	const data = Buffer.alloc(100, 0xab);

	describe('write log with 100 byte records (WAL disabled, tight loop)', () => {
		benchmark(
			concurrent({
				dbOptions: { disableWAL: true },
				async setup(ctx: BenchmarkContext) {
					ctx.log = ctx.db.useLog('perf');
				},
				async bench({ db, log }) {
					await db.transaction((txn) => {
						log.addEntry(data, txn.id);
					});
				},
				restEachTurn: false,
			})
		);
	});
});
