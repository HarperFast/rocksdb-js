import {
	generateTestData,
	generateRandomKeys,
	generateSequentialKeys,
	random,
	describe,
} from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark } from './lmdb.ts';

const SMALL_DATASET = 100;

// Each iteration removes every key, so the next one needs them back; beforeEach is not measured.
function insertKeys({ data, db }) {
	for (const key of data) {
		db.putSync(key, 'test-value');
	}
}

describe('removeSync()', () => {
	describe('random keys - small key size (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET);
			},
			beforeEach: insertKeys,
			bench({ data, db }) {
				for (const key of data) {
					db.removeSync(key);
				}
			},
		});
	});

	describe('sequential keys - small key size (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = generateSequentialKeys(SMALL_DATASET);
			},
			beforeEach: insertKeys,
			bench({ data, db }) {
				for (const key of data) {
					db.removeSync(key);
				}
			},
		});
	});

	describe('random keys - max 1978 lmdb key size (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET, 1978);
			},
			beforeEach: insertKeys,
			bench({ data, db }) {
				for (const key of data) {
					db.removeSync(key);
				}
			},
		});
	});

	describe('random access pattern (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.items = generateTestData(SMALL_DATASET, 20, 100);
				ctx.data = ctx.items.map((item) => item.key).sort(() => random() - 0.5);
			},
			beforeEach({ db, items }) {
				for (const item of items) {
					db.putSync(item.key, item.value);
				}
			},
			bench({ data, db }) {
				for (const key of data) {
					db.removeSync(key);
				}
			},
		});
	});

	describe('non-existent keys (100 records)', () => {
		function setup(ctx) {
			ctx.data = generateRandomKeys(SMALL_DATASET);
		}

		benchmark({
			setup,
			bench({ data, db }) {
				for (const key of data) {
					db.removeSync(key);
				}
			},
		});
	});
});
