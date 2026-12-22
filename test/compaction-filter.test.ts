import { RocksDatabase, type RocksDatabaseOptions } from '../src/index.ts';
import { NativeDatabase } from '../src/load-binding.ts';
import { normalizeCompactionFilter } from '../src/store.ts';
import {
	DAY,
	expired,
	HEADER_TOMBSTONE_FLAG,
	live,
	type MalformedKind,
	newFilter,
	provider,
	record,
	tombstone,
	uniqueFilterId,
} from './lib/record-filter-provider.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { createWorkerBootstrapScript } from './lib/worker-bootstrap.ts';
import { spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Worker } from 'node:worker_threads';
import { describe, expect, it, vi } from 'vitest';

const INVALIDATED = 1;
const raw = { encoding: false } as const;
const bothRules = { expiration: true, tombstone: true, tombstoneRetentionMs: DAY } as const;

const nodeExecutable =
	process.env.NODE_BINARY ??
	(process.versions.bun || process.versions.deno
		? (process.env.npm_node_execpath ?? 'node')
		: process.execPath);

async function putAll(db: RocksDatabase, values: Record<string, Buffer>): Promise<void> {
	for (const [key, value] of Object.entries(values)) {
		await db.put(key, value);
	}
	await db.flush();
}

function present(db: RocksDatabase, keys: string[]): string[] {
	return keys.filter((key) => db.getSync(key) !== undefined);
}

describe('Compaction filter', () => {
	it('removes nothing unless the option is set', () =>
		dbRunner({ dbOptions: [raw] }, async ({ db }) => {
			await putAll(db, { expired: expired(), tombstone: tombstone(30 * DAY) });
			await db.compact({ bottommost: true });
			expect(present(db, ['expired', 'tombstone'])).toEqual(['expired', 'tombstone']);
		}));

	it('removes what the provider says was removable before now, and keeps the rest', () => {
		const native = newFilter({
			...bothRules,
			expirationGraceMs: 60_000,
			excludeFlags: INVALIDATED,
		});
		return dbRunner({ dbOptions: [{ ...raw, compactionFilter: { native } }] }, async ({ db }) => {
			const now = Date.now();
			const removed = {
				expired: expired(),
				oldTombstone: tombstone(2 * DAY),
			};
			const kept = {
				live: live(),
				noExpiry: record(),
				withinGrace: record({ expiresAt: now - 30_000 }),
				recentTombstone: tombstone(DAY / 2),
				excludedExpired: expired({ flags: INVALIDATED }),
				excludedTombstone: tombstone(2 * DAY, { flags: HEADER_TOMBSTONE_FLAG | INVALIDATED }),
				noHeader: Buffer.from('plain value with no header at all'),
				empty: Buffer.alloc(0),
			};
			await putAll(db, { ...removed, ...kept });
			await db.compact();

			expect(present(db, Object.keys(removed))).toEqual([]);
			expect(present(db, Object.keys(kept))).toEqual(Object.keys(kept));
			expect(db.getSync('live')).toEqual(kept.live);

			const stats = provider.stats(native);
			expect(stats.calls).toBeGreaterThanOrEqual(
				Object.keys(removed).length + Object.keys(kept).length
			);
			expect(stats.emptyValues).toBeGreaterThanOrEqual(1);
		});
	});

	it('removes a value only for a finite time that has passed', async () => {
		const answers: [removableAfter: number, removed: boolean][] = [
			[0, true],
			[-1, true],
			[Date.now() - DAY, true],
			[Date.now() + DAY, false],
			[Number.MAX_VALUE, false],
			[Infinity, false],
			[-Infinity, false],
			[NaN, false],
		];
		for (const [deadline, removed] of answers) {
			const native = newFilter({ mode: 'constant', deadline });
			await dbRunner({ dbOptions: [{ ...raw, compactionFilter: { native } }] }, async ({ db }) => {
				await putAll(db, { a: expired(), b: live() });
				await db.compact();
				expect(present(db, ['a', 'b']), `removable after ${deadline}`).toEqual(
					removed ? [] : ['a', 'b']
				);
				expect(provider.stats(native).calls).toBeGreaterThanOrEqual(2);
			});
		}
	});

	it('gives the provider the stored key', () => {
		const native = newFilter({ mode: 'keyPrefix', keyPrefix: Buffer.from('dead') });
		return dbRunner({ dbOptions: [{ ...raw, compactionFilter: { native } }] }, async ({ db }) => {
			await putAll(db, { 'dead-1': live(), 'dead-2': live(), 'live-1': expired() });
			await db.compact();
			expect(present(db, ['dead-1', 'dead-2', 'live-1'])).toEqual(['live-1']);
		});
	});

	it('filters through compactSync() and through a later compaction of the bottommost level', () =>
		dbRunner(
			{ dbOptions: [{ ...raw, compactionFilter: { native: newFilter(bothRules) } }] },
			async ({ db }) => {
				const soon = Date.now() + 3000;
				await putAll(db, {
					expired: expired(),
					expiresSoon: record({ expiresAt: soon }),
					live: live(),
				});
				db.compactSync();
				expect(present(db, ['expired', 'expiresSoon', 'live'])).toEqual(['expiresSoon', 'live']);

				await delay(soon - Date.now() + 50);
				db.compactSync();
				expect(present(db, ['expiresSoon', 'live'])).toEqual(['live']);
			}
		));

	it('keeps an older version hidden when it removes the newest one', () =>
		dbRunner(
			{ dbOptions: [{ ...raw, compactionFilter: { native: newFilter(bothRules) } }] },
			async ({ db }) => {
				await putAll(db, { deleted: live(), expiredLater: live(), untouched: live() });
				await db.compact();
				await putAll(db, { deleted: tombstone(2 * DAY), expiredLater: expired() });

				await db.compact();
				expect(present(db, ['deleted', 'expiredLater', 'untouched'])).toEqual(['untouched']);
				await db.compact({ bottommost: true });
				expect(present(db, ['deleted', 'expiredLater', 'untouched'])).toEqual(['untouched']);
			}
		));

	it('asks each column family its own filter', () =>
		dbRunner(
			{
				dbOptions: [
					{ ...raw, compactionFilter: {} },
					{
						...raw,
						name: 'expiring',
						compactionFilter: { native: newFilter({ expiration: true }) },
					},
					{
						...raw,
						name: 'deleting',
						compactionFilter: {
							native: newFilter({ tombstone: true, tombstoneRetentionMs: DAY }),
						},
					},
					{ ...raw, name: 'plain' },
				],
			},
			async ({ db: root }, { db: expiring }, { db: deleting }, { db: plain }) => {
				const keys = ['expired', 'tombstone', 'live'];
				for (const db of [root, expiring, deleting, plain]) {
					await putAll(db, { expired: expired(), tombstone: tombstone(2 * DAY), live: live() });
					await db.compact({ bottommost: true });
				}
				expect(present(root, keys)).toEqual(keys);
				expect(present(plain, keys)).toEqual(keys);
				expect(present(expiring, keys)).toEqual(['tombstone', 'live']);
				expect(present(deleting, keys)).toEqual(['expired', 'live']);
			}
		));

	it('asks about blob-stored values only with readBlobValues', async () => {
		for (const readBlobValues of [false, true]) {
			await dbRunner(
				{
					dbOptions: [
						{
							...raw,
							minBlobSize: 2048,
							compactionFilter: { native: newFilter({ expiration: true }), readBlobValues },
						},
					],
				},
				async ({ db }) => {
					await putAll(db, {
						largeExpired: expired({ bodySize: 8192 }),
						largeLive: live({ bodySize: 8192 }),
						smallExpired: expired(),
					});
					await db.compact();
					expect(present(db, ['largeExpired', 'largeLive', 'smallExpired'])).toEqual(
						readBlobValues ? ['largeLive'] : ['largeExpired', 'largeLive']
					);
				}
			);
		}
	});

	it('stops the verification table answering for a record it removed', () =>
		dbRunner(
			{
				dbOptions: [
					{ ...raw, verificationTable: true, compactionFilter: { native: newFilter(bothRules) } },
				],
			},
			async ({ db }) => {
				const version = Date.now() - 2 * DAY;
				const liveVersion = version + 1;
				await putAll(db, {
					expired: expired({ version }),
					live: live({ version: liveVersion }),
				});
				db.populateVersion('expired', version);
				expect(db.verifyVersion('expired', version)).toBe(true);

				await db.compact();
				expect(present(db, ['expired', 'live'])).toEqual(['live']);
				await vi.waitFor(() => expect(db.verifyVersion('expired', version)).toBe(false));

				// Nothing removed: a later compaction leaves the table alone.
				db.populateVersion('live', liveVersion);
				await db.compact();
				expect(db.verifyVersion('live', liveVersion)).toBe(true);
			}
		));

	it.skipIf(!globalThis.gc)('keeps asking a filter whose external was collected', () => {
		const id = uniqueFilterId();
		return dbRunner({ dbOptions: [{ ...raw, compactionFilter: {} }] }, async ({ db, dbPath }) => {
			// A raw open, so that no Store keeps the option, and in a scope that keeps no local.
			(() => {
				const handle = new NativeDatabase();
				handle.open(dbPath, {
					compactionFilter: { native: provider.filter(id, { expiration: true }) },
				});
				handle.close();
			})();
			await vi.waitFor(
				() => {
					globalThis.gc!();
					expect(provider.stats(id).collected).toBe(1);
				},
				{ timeout: 10_000, interval: 20 }
			);

			await putAll(db, { expired: expired(), live: live() });
			await db.compact();
			expect(present(db, ['expired', 'live'])).toEqual(['live']);
			expect(provider.stats(id).calls).toBeGreaterThanOrEqual(2);
		});
	});

	describe('snapshots', () => {
		for (const pessimistic of [false, true]) {
			it(`keeps what became removable after ${pessimistic ? 'a pessimistic' : 'an optimistic'} transaction's snapshot was taken`, () => {
				const native = newFilter(bothRules);
				return dbRunner(
					{ dbOptions: [{ ...raw, pessimistic, compactionFilter: { native } }] },
					async ({ db }) => {
						const expiresAt = Date.now() + 3000;
						await putAll(db, {
							expiresDuringSnapshot: record({ expiresAt }),
							tombstoneAgesOutDuringSnapshot: tombstone(DAY - 3000),
							expiredBeforeSnapshot: expired(),
							live: live(),
						});

						let afterFirstCompaction: string[] = [];
						await db.transaction(async (txn) => {
							expect(txn.getSync('expiresDuringSnapshot')).toBeDefined();
							expect(Date.now(), 'setup outran the expiry').toBeLessThan(expiresAt);
							await delay(expiresAt - Date.now() + 1100);

							await db.compact();
							afterFirstCompaction = present(db, [
								'expiresDuringSnapshot',
								'tombstoneAgesOutDuringSnapshot',
								'expiredBeforeSnapshot',
								'live',
							]);
							expect(txn.getSync('expiresDuringSnapshot')).toBeDefined();
							expect(txn.getSync('tombstoneAgesOutDuringSnapshot')).toBeDefined();
						});
						// The cutoff is the snapshot's time, not zero: what had expired before it goes.
						expect(afterFirstCompaction).toEqual([
							'expiresDuringSnapshot',
							'tombstoneAgesOutDuringSnapshot',
							'live',
						]);
						expect(provider.stats(native).calls).toBeGreaterThan(0);

						await db.compact();
						expect(
							present(db, ['expiresDuringSnapshot', 'tombstoneAgesOutDuringSnapshot', 'live'])
						).toEqual(['live']);
					}
				);
			});
		}
	});

	describe('open', () => {
		const conflict = expect.objectContaining({ code: 'ERR_COMPACTION_FILTER_CONFLICT' });

		it('rejects a filter on a database that was opened without one', () =>
			dbRunner({ dbOptions: [raw] }, async ({ dbPath }) => {
				for (const name of [undefined, 'other']) {
					expect(() =>
						RocksDatabase.open(dbPath, {
							...raw,
							name,
							compactionFilter: { native: newFilter(bothRules) },
						})
					).toThrow(expect.objectContaining({ code: 'ERR_COMPACTION_FILTER_UNAVAILABLE' }));
				}
			}));

		it('rejects a different struct for an open column family and inherits when omitted', () => {
			const id = uniqueFilterId();
			const native = provider.filter(id, bothRules);
			return dbRunner(
				{ dbOptions: [{ ...raw, compactionFilter: { native } }] },
				async ({ db, dbPath }) => {
					// The same rules in another struct are still another filter.
					expect(() =>
						RocksDatabase.open(dbPath, {
							...raw,
							compactionFilter: { native: newFilter(bothRules) },
						})
					).toThrow(conflict);
					expect(() => RocksDatabase.open(dbPath, { ...raw, compactionFilter: {} })).toThrow(
						conflict
					);
					expect(() =>
						RocksDatabase.open(dbPath, {
							...raw,
							compactionFilter: { native, readBlobValues: true },
						})
					).toThrow(conflict);
					expect(() =>
						RocksDatabase.open(dbPath, {
							...raw,
							compactionFilter: {},
							createColumnFamilies: ['sibling'],
						})
					).toThrow(conflict);
					expect(db.columns).not.toContain('sibling');

					// Another external for the same struct is the same filter.
					const same = RocksDatabase.open(dbPath, {
						...raw,
						compactionFilter: { native: provider.filter(id) },
					});
					const inherits = RocksDatabase.open(dbPath, raw);
					try {
						await putAll(inherits, { expired: expired(), live: live() });
						await inherits.compact();
						expect(present(db, ['expired', 'live'])).toEqual(['live']);
					} finally {
						same.close();
						inherits.close();
					}
				}
			);
		});

		it('accepts the same struct from another thread and rejects a different one', () => {
			const id = uniqueFilterId();
			return dbRunner(
				{ dbOptions: [{ ...raw, compactionFilter: { native: provider.filter(id, bothRules) } }] },
				async ({ dbPath }) => {
					const openInWorker = async (filterId: string) => {
						const worker = new Worker(
							createWorkerBootstrapScript('./test/workers/compaction-filter-worker.mts'),
							{ eval: true, workerData: { path: dbPath, filterId, filterOptions: bothRules } }
						);
						const [[message]] = await Promise.all([once(worker, 'message'), once(worker, 'exit')]);
						return message;
					};
					expect(await openInWorker(id)).toEqual({ opened: true });
					expect(await openInWorker(uniqueFilterId())).toMatchObject({
						code: 'ERR_COMPACTION_FILTER_CONFLICT',
					});
				}
			);
		});

		it('records no transaction log entry from an open refused for its filter', () =>
			dbRunner(
				{
					dbOptions: [
						{ ...raw, compactionFilter: { native: provider.filter(uniqueFilterId(), bothRules) } },
					],
				},
				async ({ dbPath }) => {
					expect(() =>
						RocksDatabase.open(dbPath, {
							...raw,
							compactionFilter: { native: provider.filter(uniqueFilterId(), bothRules) },
							transactionLogOptions: { later: { retention: '1h' } },
						})
					).toThrow(conflict);
					// A recorded entry would refuse this different one for the same log.
					RocksDatabase.open(dbPath, {
						...raw,
						transactionLogOptions: { later: { retention: '90d' } },
					}).close();
				}
			));

		it('lets an open column family with no filter take one from a later open', () =>
			dbRunner(
				{
					dbOptions: [
						{ ...raw, compactionFilter: {} },
						{ ...raw, name: 'table' },
						{ ...raw, name: 'blobsOnly', compactionFilter: { readBlobValues: true } },
					],
				},
				async ({ db: root, dbPath }, { db: table }, { db: blobsOnly }) => {
					const native = newFilter(bothRules);
					const opened = [undefined, 'table', 'blobsOnly'].map((name) =>
						RocksDatabase.open(dbPath, { ...raw, name, compactionFilter: { native } })
					);
					try {
						for (const db of [root, table, blobsOnly]) {
							await putAll(db, { expired: expired(), live: live() });
							await db.compact();
							expect(present(db, ['expired', 'live'])).toEqual(['live']);
						}
					} finally {
						for (const db of opened) {
							db.close();
						}
					}
				}
			));

		it('replaces the filter of a column family that no handle has open', () =>
			dbRunner({ dbOptions: [{ ...raw, compactionFilter: {} }] }, async ({ dbPath }) => {
				let table = RocksDatabase.open(dbPath, {
					...raw,
					name: 'table',
					compactionFilter: { native: newFilter({ tombstone: true, tombstoneRetentionMs: DAY }) },
				});
				table.close();

				table = RocksDatabase.open(dbPath, {
					...raw,
					name: 'table',
					compactionFilter: { native: newFilter({ expiration: true }) },
				});
				try {
					await putAll(table, { expired: expired(), tombstone: tombstone(2 * DAY) });
					await table.compact();
					expect(present(table, ['expired', 'tombstone'])).toEqual(['tombstone']);
				} finally {
					table.close();
				}
			}));

		it('does not hand the filter to a column family opened with use()', () =>
			dbRunner(
				{ dbOptions: [{ ...raw, compactionFilter: { native: newFilter(bothRules) } }] },
				async ({ db }) => {
					const inherited = db.use('inherited');
					const explicit = db.use('explicit', {
						compactionFilter: { native: newFilter({ expiration: true }) },
					});
					try {
						for (const view of [inherited, explicit]) {
							await putAll(view, { expired: expired(), tombstone: tombstone(2 * DAY) });
							await view.compact({ bottommost: true });
						}
						expect(present(inherited, ['expired', 'tombstone'])).toEqual(['expired', 'tombstone']);
						expect(present(explicit, ['expired', 'tombstone'])).toEqual(['tombstone']);
					} finally {
						inherited.close();
						explicit.close();
					}
				}
			));

		it('reopens with or without the option, and forgets the filter once closed', async () => {
			const path = generateDBPath();
			const native = newFilter(bothRules);
			try {
				let db = RocksDatabase.open(path, { ...raw, compactionFilter: { native } });
				await putAll(db, { live: live() });
				db.close();

				db = RocksDatabase.open(path, raw);
				await putAll(db, { expired: expired() });
				await db.compact({ bottommost: true });
				expect(present(db, ['expired', 'live'])).toEqual(['expired', 'live']);
				db.close();

				db = RocksDatabase.open(path, { ...raw, readOnly: true, compactionFilter: { native } });
				expect(present(db, ['expired', 'live'])).toEqual(['expired', 'live']);
				db.close();

				db = RocksDatabase.open(path, { ...raw, compactionFilter: { native } });
				await db.compact();
				expect(present(db, ['expired', 'live'])).toEqual(['live']);
				db.close();
			} finally {
				rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			}
		});

		it('rejects anything that is not a provider filter of this ABI version', () => {
			const path = generateDBPath();
			const kinds: MalformedKind[] = [
				'untagged',
				'wrongTag',
				'taggedObject',
				'nullPointer',
				'abiVersion',
				'reserved',
				'noRemovableAfter',
			];
			const notFilters: unknown[] = [
				...kinds.map((kind) => provider.malformed(kind)),
				{},
				Buffer.alloc(32),
				() => 1,
				1,
				'filter',
				true,
				null,
			];
			try {
				for (const native of notFilters) {
					const label = kinds[notFilters.indexOf(native)] ?? String(native);
					expect(
						() =>
							new NativeDatabase().open(path, { compactionFilter: { native: native as never } }),
						`native binding: ${label}`
					).toThrow(TypeError);
					expect(
						() =>
							RocksDatabase.open(path, { ...raw, compactionFilter: { native: native as never } }),
						`open: ${label}`
					).toThrow(TypeError);
				}
				const bad: unknown[] = [
					[],
					'filter',
					1,
					{ nativ: newFilter() },
					{ expiration: {} },
					{ readBlobValues: 1 },
					{ readBlobValues: null },
				];
				for (const compactionFilter of bad) {
					expect(
						() => new NativeDatabase().open(path, { compactionFilter: compactionFilter as never }),
						`native binding: ${JSON.stringify(compactionFilter)}`
					).toThrow(TypeError);
					expect(
						() =>
							normalizeCompactionFilter(
								compactionFilter as RocksDatabaseOptions['compactionFilter']
							),
						JSON.stringify(compactionFilter)
					).toThrow(TypeError);
				}
			} finally {
				rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			}

			expect(normalizeCompactionFilter(undefined)).toBeUndefined();
			expect(normalizeCompactionFilter({})).toEqual({});
			expect(normalizeCompactionFilter({ native: undefined, readBlobValues: undefined })).toEqual(
				{}
			);
		});

		it('reads only own enumerable keys of the option', () =>
			dbRunner({ skipOpen: true }, async ({ dbPath }) => {
				const inherited = Object.create({ native: provider.malformed('untagged'), typo: 1 });
				const hidden = Object.defineProperty({}, 'native', {
					value: provider.malformed('untagged'),
					enumerable: false,
				});
				for (const compactionFilter of [inherited, hidden]) {
					const native = new NativeDatabase();
					native.open(dbPath, { compactionFilter });
					native.close();
					expect(normalizeCompactionFilter(compactionFilter)).toEqual({});
				}

				// A getter that removes or hides a later own key must not expose the prototype's.
				const shifting = (change: (option: object) => void) => {
					const option = Object.create({ readBlobValues: 'inherited' });
					Object.defineProperty(option, 'native', {
						enumerable: true,
						get() {
							change(option);
							return undefined;
						},
					});
					option.readBlobValues = true;
					return option;
				};
				const removes = () =>
					shifting((option) => Reflect.deleteProperty(option, 'readBlobValues'));
				const hides = () =>
					shifting((option) =>
						Object.defineProperty(option, 'readBlobValues', { enumerable: false, value: 'hidden' })
					);
				expect(Object.keys(removes())).toEqual(['native', 'readBlobValues']);
				expect(normalizeCompactionFilter(removes())).toEqual({});
				expect(normalizeCompactionFilter(hides())).toEqual({});
				for (const compactionFilter of [removes(), hides()]) {
					const native = new NativeDatabase();
					native.open(dbPath, { compactionFilter });
					native.close();
				}
			}));

		it('rejects the filter passed as the option itself', () => {
			const path = generateDBPath();
			const native = newFilter(bothRules);
			try {
				expect(() => normalizeCompactionFilter(native as never)).toThrow(TypeError);
				expect(() =>
					RocksDatabase.open(path, { ...raw, compactionFilter: native as never })
				).toThrow(TypeError);
				expect(() =>
					new NativeDatabase().open(path, { compactionFilter: native as never })
				).toThrow(TypeError);
			} finally {
				rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			}
		});

		it('validates the option on a read-only open and then ignores it', () =>
			dbRunner({ dbOptions: [raw] }, async ({ db, dbPath }) => {
				await putAll(db, { expired: expired() });
				db.close();
				expect(() =>
					RocksDatabase.open(dbPath, {
						...raw,
						readOnly: true,
						compactionFilter: { native: provider.malformed('abiVersion') },
					})
				).toThrow(TypeError);
				const reader = RocksDatabase.open(dbPath, {
					...raw,
					readOnly: true,
					compactionFilter: { native: newFilter(bothRules) },
				});
				try {
					expect(present(reader, ['expired'])).toEqual(['expired']);
				} finally {
					reader.close();
				}
			}));
	});

	it('keeps a provider that only an exited worker loaded, once an open has used it', () => {
		const dbPath = generateDBPath();
		try {
			const result = spawnSync(
				nodeExecutable,
				[
					join(import.meta.dirname, 'fixtures', 'fork-compaction-filter-worker-provider.mts'),
					dbPath,
				],
				{ encoding: 'utf8', timeout: 60_000 }
			);
			expect(result.status, `${result.signal ?? ''}\n${result.stderr}`).toBe(0);
			const observed = JSON.parse(result.stdout.trim().split('\n').pop()!);
			const unloaded = observed.unloads ? false : expect.any(Boolean);
			expect(observed).toEqual({
				unloads: expect.any(Boolean),
				refusedCold: true,
				loadedAfterColdRefusal: unloaded,
				refused: 'ERR_COMPACTION_FILTER_UNAVAILABLE',
				loadedAfterRefusal: unloaded,
				loadedAfterOpen: true,
				dead: 0,
				live: 100,
			});
		} finally {
			if (!process.env.KEEP_FILES) {
				for (const path of [dbPath, `${dbPath}-plain`, `${dbPath}-file`]) {
					rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
				}
			}
		}
	});
});
