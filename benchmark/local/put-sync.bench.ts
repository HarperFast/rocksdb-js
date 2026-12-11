import {
	generateRandomKeys,
	generateSequentialKeys,
	randomString,
	random,
	describe,
} from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark } from './lmdb.ts';

describe('putSync()', () => {
	const SMALL_DATASET = 100;

	describe('random keys - insert - small key size (100 records)', () => {
		benchmark({
			// New keys every iteration, so each one inserts rather than overwrites; not measured.
			beforeEach(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET);
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value');
				}
			},
		});
	});

	describe('random keys - update - small key size (100 records)', () => {
		function setup(ctx) {
			const data = generateRandomKeys(SMALL_DATASET);
			for (const key of data) {
				ctx.db.putSync(key, 'test-value');
			}
			ctx.data = data.sort(() => random() - 0.5);
		}

		benchmark({
			setup,
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value-updated');
				}
			},
		});
	});

	describe('random keys - insert - max 1978 lmdb key size (100 records)', () => {
		benchmark({
			// New keys every iteration, so each one inserts rather than overwrites; not measured.
			beforeEach(ctx) {
				ctx.data = generateRandomKeys(SMALL_DATASET, 1978);
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value');
				}
			},
		});
	});

	describe('random keys - update - max 1978 lmdb key size (100 records)', () => {
		function setup(ctx) {
			const data = generateRandomKeys(SMALL_DATASET, 1978);
			for (const key of data) {
				ctx.db.putSync(key, 'test-value');
			}
			ctx.data = data.sort(() => random() - 0.5);
		}

		benchmark({
			setup,
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value-updated');
				}
			},
		});
	});

	describe('sequential keys - update (100 records)', () => {
		benchmark({
			setup(ctx) {
				ctx.data = generateSequentialKeys(SMALL_DATASET);
				for (const key of ctx.data) {
					ctx.db.putSync(key, 'test-value');
				}
			},
			bench({ data, db }) {
				for (const key of data) {
					db.putSync(key, 'test-value-updated');
				}
			},
		});
	});

	describe('put 100KB value (100 records)', () => {
		const value = randomString(100 * 1024);

		function setup(ctx) {
			ctx.data = generateRandomKeys(SMALL_DATASET);
		}

		benchmark({
			setup,
			bench({ db, data }) {
				for (const key of data) {
					db.putSync(key, value);
				}
			},
		});
	});

	describe('put 1MB value (100 records)', () => {
		const value = randomString(1024 * 1024);

		function setup(ctx) {
			ctx.data = generateRandomKeys(SMALL_DATASET);
		}

		benchmark({
			setup,
			bench({ db, data }) {
				for (const key of data) {
					db.putSync(key, value);
				}
			},
		});
	});

	describe('put 10MB value (100 records)', () => {
		const value = randomString(10 * 1024 * 1024);

		function setup(ctx) {
			ctx.data = generateRandomKeys(SMALL_DATASET);
		}

		benchmark({
			setup,
			bench({ db, data }) {
				for (const key of data) {
					db.putSync(key, value);
				}
			},
		});
	});
});
