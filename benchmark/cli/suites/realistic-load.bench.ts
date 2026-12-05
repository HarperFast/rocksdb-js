import {
	workerBenchmark as benchmark,
	type BenchmarkContext,
	concurrent,
	describe,
	random,
} from '../src/harness/index.ts';

const DELETE_RATIO = 0.2;
const NUM_KEYS = 5_000;

describe('Realistic write load with workers', () => {
	const aaaa = Buffer.alloc(1500, 'a');
	const ITERATIONS = 100;
	describe('write variable records with transaction log', () => {
		benchmark(
			concurrent({
				mode: 'essential',
				numWorkers: 4,
				concurrencyMaximum: 32,
				dbOptions: { disableWAL: true },
				setup(ctx: BenchmarkContext) {
					const db = ctx.db;
					const log = db.useLog('0');
					ctx.log = log;
				},
				async bench({ db, log }) {
					for (let i = 0; i < ITERATIONS; i++) {
						await db
							.transaction((txn) => {
								const key = Math.floor(random() * NUM_KEYS).toString();
								if (random() < DELETE_RATIO) {
									log.addEntry(aaaa.subarray(0, 30), txn.id);
									db.removeSync(key, { transaction: txn });
								} else {
									const data = aaaa.subarray(0, random() * 1500);
									log.addEntry(data, txn.id);
									db.putSync(key, data, { transaction: txn });
								}
							})
							.catch((error) => {
								// Conflicts are part of this workload; anything else fails the benchmark.
								if (error.code !== 'ERR_BUSY' && error.code !== 'ERR_TRANSACTION_ABANDONED') {
									throw error;
								}
							});
					}
				},
			})
		);
	});
});
