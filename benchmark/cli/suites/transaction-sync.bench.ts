import { benchmark, generateTestData, describe } from '../src/harness/index.ts';

describe('transaction sync', () => {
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
				bench({ db, data }) {
					for (const item of data) {
						db.transactionSync((txn) => {
							txn.putSync(item.key, item.value);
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
				bench({ db, data }) {
					db.transactionSync((txn) => {
						for (const item of data) {
							txn.putSync(item.key, item.value);
						}
					});
				},
			});
		});

		describe('read-write operations (100 records)', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				setup,
				bench({ db, data }) {
					for (let i = 0; i < SMALL_DATASET; i++) {
						const key = data[i].key;
						db.transactionSync((txn) => {
							const existing = txn.getSync(key);
							txn.putSync(key, `modified-${existing}`);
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
							db.transactionSync((txn) => {
								txn.putSync(`${item.key}-${i}`, item.value);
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
				bench({ db, data }) {
					db.transactionSync((txn) => {
						for (const item of data) {
							txn.putSync(item.key, item.value);
						}
						txn.abort();
					});
				},
			});
		});

		describe('rocksdb - large transaction vs many small', () => {
			function setup(ctx) {
				ctx.data = smallDataset();
			}

			benchmark({
				name: 'large transaction',
				setup,
				bench({ db, data }) {
					db.transactionSync((txn) => {
						for (const item of data) {
							txn.putSync(item.key, item.value);
						}
					});
				},
			});

			benchmark({
				name: 'many small transactions',
				setup,
				bench({ db, data }) {
					for (const item of data) {
						db.transactionSync((txn) => {
							txn.putSync(item.key, item.value);
						});
					}
				},
			});
		});

		describe('empty transaction overhead', () => {
			benchmark({
				bench({ db }) {
					db.transactionSync(() => {});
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
				bench({ db, data }) {
					for (let i = 0; i < SMALL_DATASET; i++) {
						db.transactionSync((txn) => {
							for (let j = 0; j < 10; j++) {
								const item = data[j % data.length];
								txn.getSync(item.key);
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
				dbOptions: { pessimistic: true },
				setup,
				bench({ db, data }) {
					for (const item of data) {
						db.transactionSync((txn) => {
							txn.putSync(item.key, item.value);
						});
					}
				},
			});
		});
	});
});
