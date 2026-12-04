import { generateRandomKeys, describe } from '../cli/src/harness/index.ts';
import { lmdbWorkerBenchmark as benchmark } from './lmdb.ts';

describe('putSync()', () => {
	const SMALL_DATASET = 100;

	describe('random keys - small key size (100 records, 1 worker)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET);
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value');
				}
			},
		});
	});

	describe('random keys - small key size (100 records, 2 workers)', () => {
		benchmark({
			numWorkers: 2,
			setup(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET);
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value');
				}
			},
		});
	});

	describe('random keys - small key size (100 records, 10 workers)', () => {
		benchmark({
			mode: 'essential',
			numWorkers: 10,
			setup(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET);
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value');
				}
			},
		});
	});
});
