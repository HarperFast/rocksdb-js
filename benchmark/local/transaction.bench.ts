import { generateTestData, describe } from '../cli/src/harness/index.ts';
import { lmdbBenchmark as benchmark } from './lmdb.ts';
import { ABORT } from 'lmdb';

describe('transaction', () => {
	const SMALL_DATASET = 100;
	// Generated per benchmark, after the harness seeds it from the benchmark id.
	const smallDataset = () => generateTestData(SMALL_DATASET, 20, 100);

	describe('optimistic', () => {
		describe('simple put operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					for (const item of data) {
						await db.transaction(async () => {
							await db.put(item.key, item.value);
						});
					}
				},
			});
		});

		describe('batch operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					await db.transaction(async () => {
						for (const item of data) {
							await db.put(item.key, item.value);
						}
					});
				},
			});
		});

		describe('read-write operations (100 records)', () => {
			// Seeded, and written back at the same size, so every iteration reads and writes the same records.
			function setup(ctx) {
				ctx.data = smallDataset();
				for (const item of ctx.data) {
					ctx.db.putSync(item.key, item.value);
				}
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					for (let i = 0; i < SMALL_DATASET; i++) {
						const key = data[i].key;
						await db.transaction(async () => {
							await db.get(key);
							await db.put(key, data[i].value);
						});
					}
				},
			});
		});

		describe('concurrent non-conflicting operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					await Promise.all(
						data.map(async (item, i) => {
							await db.transaction(async () => {
								db.putSync(`${item.key}-${i}`, item.value);
							});
						})
					);
				},
			});
		});

		describe('rollback operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					await db.transaction(async () => {
						for (const item of data) {
							await db.put(item.key, item.value);
						}
						return ABORT;
					});
				},
			});
		});

		describe('lmdb - large transaction vs many small', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				name: 'large transaction',
				setup,
				async bench({ db, data }) {
					await db.transaction(async () => {
						for (const item of data) {
							await db.put(item.key, item.value);
						}
					});
				},
			});

			benchmark({
				name: 'many small transactions',
				setup,
				async bench({ db, data }) {
					for (const item of data) {
						await db.transaction(async () => {
							await db.put(item.key, item.value);
						});
					}
				},
			});
		});

		describe('empty transaction overhead', () => {
			benchmark({
				async bench({ db }) {
					await db.transaction(async () => {});
				},
			});
		});

		describe('transaction with only reads (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
				for (const item of ctx.data) {
					ctx.db.putSync(item.key, item.value);
				}
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					for (let i = 0; i < SMALL_DATASET; i++) {
						await db.transaction(async () => {
							for (let j = 0; j < 10; j++) {
								const item = data[j % data.length];
								db.get(item.key);
							}
						});
					}
				},
			});
		});
	});

	describe('pessimistic', () => {
		describe('simple put operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				async bench({ db, data }) {
					for (const item of data) {
						await db.transaction(async () => {
							await db.put(item.key, item.value);
						});
					}
				},
			});
		});
	});
});
