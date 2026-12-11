import { type BenchmarkContext, describe, generateRandomKeys } from '../cli/src/harness/index.ts';
import { lmdbWorkerBenchmark as benchmark } from './lmdb.ts';

describe('getSync()', () => {
	const SMALL_DATASET = 100;

	function setup(ctx: BenchmarkContext) {
		ctx.data = generateRandomKeys(SMALL_DATASET);
		for (const key of ctx.data) {
			ctx.db.putSync(key, 'test-value');
		}
	}

	for (const numWorkers of [1, 2, 10]) {
		const label = numWorkers === 1 ? '1 worker' : `${numWorkers} workers`;
		describe(`random keys - small key size (100 records, ${label})`, () => {
			benchmark({
				numWorkers,
				setup,
				bench({ data, db }) {
					for (const key of data) {
						db.get(key);
					}
				},
			});
		});
	}
});
