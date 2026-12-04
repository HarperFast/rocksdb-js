import { RocksDatabase } from '../src/index.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { rmSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

/**
 * Clears column families whose files a background compaction may hold.
 *
 * Each round fills three column families of every database, writes once more to
 * the default family, and takes and releases a snapshot, so the oldest snapshot
 * moves past the filled families' sequence numbers. From RocksDB 11.14 every
 * version install then reconciles the oldest snapshot, so the trivial move that
 * ends `clear()`'s manual compaction can schedule a bottommost-files compaction
 * of the file it moved. `DeleteFilesInRange()` skips a file a compaction holds,
 * so a clear relying on it alone kept every entry (HarperFast/harper#5223).
 *
 * The default background-job limit leaves RocksDB one compaction thread for the
 * whole process, so clearing several databases at once queues the
 * background compaction behind the others; the manual compaction then wins the
 * file, which is the losing order. Returns each round whose clear kept entries
 * or left SST files.
 */
async function clearWhileCompactionsQueue(
	clear: (stores: RocksDatabase[]) => Promise<void>,
	{ pessimistic = false, rounds = 30, databaseCount = 4 } = {}
): Promise<{ round: number; kept: number[]; sstBytes: number[] }[]> {
	const databases = Array.from({ length: databaseCount }, () => {
		const path = generateDBPath();
		return {
			path,
			root: RocksDatabase.open(path, { pessimistic }),
			stores: ['primary', 'tagA', 'tagB'].map((name) =>
				RocksDatabase.open(path, { name, pessimistic })
			),
		};
	});
	const failures: { round: number; kept: number[]; sstBytes: number[] }[] = [];
	try {
		for (let round = 0; round < rounds; round++) {
			await Promise.all(
				databases.map(async ({ root, stores }) => {
					for (const store of stores) {
						for (let i = 0; i < 30; i++) {
							store.putSync(`k${i}`, `v${i}`);
						}
					}
					root.putSync('marker', round);
					for (const store of stores) {
						await store.transaction(async (txn) => {
							await txn.get('k0');
						});
					}
					await clear(stores);
					const kept = stores.map((store) => Array.from(store.getRange({})).length);
					// the space too: a clear that only hid the keys would leave the files
					const sstBytes = stores.map(
						(store) => store.getDBIntProperty('rocksdb.live-sst-files-size') ?? 0
					);
					if ([...kept, ...sstBytes].some((value) => value > 0)) {
						failures.push({ round, kept, sstBytes });
					}
				})
			);
		}
	} finally {
		for (const { path, root, stores } of databases) {
			for (const store of stores) {
				store.close();
			}
			root.close();
			rmSync(path, { recursive: true, force: true });
		}
	}
	return failures;
}

describe('Clear', () => {
	describe('clear()', () => {
		it('should error if database is not open', () =>
			dbRunner({ skipOpen: true }, async ({ db }) => {
				await expect(db.clear()).rejects.toThrow('Database not open');
			}));

		it('should clear all data in a database', () =>
			dbRunner(async ({ db }) => {
				for (let i = 0; i < 1000; ++i) {
					db.putSync(`foo-${i}`, `bar-${i}`);
				}
				expect(db.getSync('foo-0')).toBe('bar-0');
				await db.clear();
				expect(db.getSync('foo-0')).toBeUndefined();
				expect(db.getSync('foo-900')).toBeUndefined();
				expect(Array.from(db.getRange({})).length).toBe(0);
			}));

		it('should clear a database with no data', () =>
			dbRunner(async ({ db }) => {
				await db.clear();
				expect(Array.from(db.getRange({})).length).toBe(0);
			}));

		it(
			'should cancel clear if database closed while clearing',
			() =>
				dbRunner(async ({ db }) => {
					for (let i = 0; i < 100_000; ++i) {
						db.putSync(`foo-${i}`, `bar-${i}`);
					}
					const promise = db.clear();
					db.close();
					// Now that we are using a fast DeleteFilesInRange operation, this expectation no longer reliable, since it normally
					// completes before the database is closed. So we just run the test to make sure nothing crashes
					// await expect(promise).rejects.toThrow('Database closed during clear operation');
					promise.catch(() => {}); // silence expected error (that might happen depending on timing)
				}),
			10_000
		);

		it('should succeed when column family has been dropped', () =>
			dbRunner({ dbOptions: [{ name: 'test' }] }, async ({ db }) => {
				db.putSync('key', 'value');
				db.dropSync();
				await expect(db.clear()).resolves.toBeUndefined();
			}));

		it('should leave no entries when a background compaction holds the files', async () => {
			expect(
				await clearWhileCompactionsQueue(async (stores) => {
					for (const store of stores) {
						await store.clear();
					}
				})
			).toEqual([]);
		}, 60_000);

		it('should leave no entries when concurrent clears race a background compaction', async () => {
			expect(
				await clearWhileCompactionsQueue((stores) =>
					Promise.all(stores.map((store) => store.clear())).then(() => {})
				)
			).toEqual([]);
		}, 60_000);

		it('should leave no entries in a pessimistic database when a background compaction holds the files', async () => {
			// TransactionDB refuses DeleteRange() just as OptimisticTransactionDB does
			expect(
				await clearWhileCompactionsQueue(
					async (stores) => {
						for (const store of stores) {
							await store.clear();
						}
					},
					{ pessimistic: true }
				)
			).toEqual([]);
		}, 60_000);

		it('should only remove entries in one column family', () =>
			dbRunner({ dbOptions: [{}, { name: 'second' }] }, async ({ db }, { db: db2 }) => {
				for (let i = 0; i < 10; i++) {
					db.putSync(i, i);
					db2.putSync(i, i);
				}

				await db.clear();
				for (let i = 0; i < 10; i++) {
					expect(db.getSync(i)).toBeUndefined();
					expect(db2.getSync(i)).toBe(i);
				}
			}));
	});

	describe('clearSync()', () => {
		it('should error if database is not open', () =>
			dbRunner({ skipOpen: true }, async ({ db }) => {
				expect(() => db.clearSync()).toThrow('Database not open');
			}));

		it('should clear all data in a database', () =>
			dbRunner(async ({ db }) => {
				for (let i = 0; i < 1000; ++i) {
					db.putSync(`foo-${i}`, `bar-${i}`);
				}
				expect(db.getSync('foo-0')).toBe('bar-0');
				db.clearSync();
				expect(db.getSync('foo-0')).toBeUndefined();
				expect(db.getSync('foo-900')).toBeUndefined();
				expect(Array.from(db.getRange({})).length).toBe(0);
			}));

		it('should clear a database with no data', () =>
			dbRunner(async ({ db }) => {
				db.clearSync();
				expect(Array.from(db.getRange({})).length).toBe(0);
			}));

		it('should leave no entries when a background compaction holds the files', async () => {
			expect(
				await clearWhileCompactionsQueue(async (stores) => {
					for (const store of stores) {
						store.clearSync();
					}
				})
			).toEqual([]);
		}, 60_000);
	});
});
