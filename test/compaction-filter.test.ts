import { constants, RocksDatabase, type RocksDatabaseOptions } from '../src/index.ts';
import { NativeDatabase } from '../src/load-binding.ts';
import { normalizeCompactionFilter } from '../src/store.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { rmSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { describe, expect, it, vi } from 'vitest';

const { RECORD_EXPIRATION_FLAG, RECORD_TOMBSTONE_FLAG } = constants;
const HEADER_TAG = 0x0e;
const DAY = 24 * 60 * 60 * 1000;
const INVALIDATED = 1;

type RecordFields = {
	version?: number;
	flags?: number;
	expiresAt?: number;
	tag?: number;
	bodySize?: number;
	bodyByte?: number;
};

function record({
	version = Date.now(),
	flags = 0,
	expiresAt,
	tag = HEADER_TAG,
	bodySize = 4,
	bodyByte = 0xab,
}: RecordFields = {}): Buffer {
	const hasExpiry = expiresAt !== undefined;
	const header = Buffer.alloc(hasExpiry ? 20 : 12);
	header.writeDoubleBE(version, 0);
	header.writeUInt32BE(
		(((tag << 24) >>> 0) | flags | (hasExpiry ? RECORD_EXPIRATION_FLAG : 0)) >>> 0,
		8
	);
	if (hasExpiry) {
		header.writeDoubleBE(expiresAt, 12);
	}
	return Buffer.concat([header, Buffer.alloc(bodySize, bodyByte)]);
}

const expired = (fields: RecordFields = {}) => record({ expiresAt: Date.now() - DAY, ...fields });
const live = (fields: RecordFields = {}) => record({ expiresAt: Date.now() + DAY, ...fields });
const tombstone = (ageMs: number, fields: RecordFields = {}) =>
	record({
		version: Date.now() - ageMs,
		flags: RECORD_TOMBSTONE_FLAG,
		bodySize: 1,
		bodyByte: 0xc0,
		...fields,
	});

const raw = { encoding: false } as const;
const bothRules = {
	expiration: {},
	tombstone: { retentionMs: DAY },
};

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

	it('removes expired records and old tombstones, and keeps everything else', () =>
		dbRunner(
			{
				dbOptions: [
					{
						...raw,
						compactionFilter: {
							expiration: { graceMs: 60_000, excludeFlags: INVALIDATED },
							tombstone: { retentionMs: DAY, excludeFlags: INVALIDATED },
						},
					},
				],
			},
			async ({ db }) => {
				const now = Date.now();
				const removed = {
					expired: expired(),
					expiredAtEpoch: record({ expiresAt: 0 }),
					oldTombstone: tombstone(2 * DAY),
					oldTombstoneWithLaterExpiry: tombstone(2 * DAY, { expiresAt: now + DAY }),
				};
				const kept = {
					live: live(),
					noExpiry: record(),
					withinGrace: record({ expiresAt: now - 30_000 }),
					recentTombstone: tombstone(DAY / 2),
					expiredTombstoneInRetention: tombstone(DAY / 2, { expiresAt: now - DAY }),
					excludedExpired: expired({ flags: INVALIDATED }),
					excludedTombstone: tombstone(2 * DAY, { flags: RECORD_TOMBSTONE_FLAG | INVALIDATED }),
					tombstoneWithBody: tombstone(2 * DAY, { bodySize: 4, bodyByte: 0xab }),
					otherTag: expired({ tag: 0x0d }),
					noHeader: Buffer.from('plain value with no header at all'),
					tooShort: expired().subarray(0, 11),
					expiryCutOff: expired().subarray(0, 19),
					nanExpiry: record({ expiresAt: NaN }),
					negativeExpiry: record({ expiresAt: -1 }),
					zeroVersion: expired({ version: 0 }),
					empty: Buffer.alloc(0),
				};
				await putAll(db, { ...removed, ...kept });
				await db.compact();

				expect(present(db, Object.keys(removed))).toEqual([]);
				expect(present(db, Object.keys(kept))).toEqual(Object.keys(kept));
				expect(db.getSync('live')).toEqual(kept.live);
			}
		));

	it('filters through compactSync() and through a later compaction of the bottommost level', () =>
		dbRunner({ dbOptions: [{ ...raw, compactionFilter: bothRules }] }, async ({ db }) => {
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
		}));

	it('keeps an older version hidden when it removes the newest one', () =>
		dbRunner({ dbOptions: [{ ...raw, compactionFilter: bothRules }] }, async ({ db }) => {
			await putAll(db, { deleted: live(), expiredLater: live(), untouched: live() });
			await db.compact();
			await putAll(db, { deleted: tombstone(2 * DAY), expiredLater: expired() });

			await db.compact();
			expect(present(db, ['deleted', 'expiredLater', 'untouched'])).toEqual(['untouched']);
			await db.compact({ bottommost: true });
			expect(present(db, ['deleted', 'expiredLater', 'untouched'])).toEqual(['untouched']);
		}));

	it('applies each column family its own rules', () =>
		dbRunner(
			{
				dbOptions: [
					{ ...raw, compactionFilter: {} },
					{ ...raw, name: 'expiring', compactionFilter: { expiration: {} } },
					{ ...raw, name: 'deleting', compactionFilter: { tombstone: { retentionMs: DAY } } },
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

	it('judges blob-stored values only with readBlobValues', async () => {
		for (const readBlobValues of [false, true]) {
			await dbRunner(
				{ dbOptions: [{ ...raw, compactionFilter: { expiration: {}, readBlobValues } }] },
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
			{ dbOptions: [{ ...raw, verificationTable: true, compactionFilter: bothRules }] },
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

	describe('snapshots', () => {
		for (const pessimistic of [false, true]) {
			it(`keeps a record that was live when a ${pessimistic ? 'pessimistic' : 'optimistic'} transaction's snapshot was taken`, () =>
				dbRunner(
					{ dbOptions: [{ ...raw, pessimistic, compactionFilter: bothRules }] },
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

						await db.compact();
						expect(
							present(db, ['expiresDuringSnapshot', 'tombstoneAgesOutDuringSnapshot', 'live'])
						).toEqual(['live']);
					}
				));
		}
	});

	describe('open', () => {
		const conflict = expect.objectContaining({ code: 'ERR_COMPACTION_FILTER_CONFLICT' });

		it('rejects a filter on a database that was opened without one', () =>
			dbRunner({ dbOptions: [raw] }, async ({ dbPath }) => {
				for (const name of [undefined, 'other']) {
					expect(() =>
						RocksDatabase.open(dbPath, { ...raw, name, compactionFilter: bothRules })
					).toThrow(expect.objectContaining({ code: 'ERR_COMPACTION_FILTER_UNAVAILABLE' }));
				}
			}));

		it('rejects different rules for an open column family and inherits when omitted', () =>
			dbRunner({ dbOptions: [{ ...raw, compactionFilter: bothRules }] }, async ({ db, dbPath }) => {
				expect(() =>
					RocksDatabase.open(dbPath, { ...raw, compactionFilter: { expiration: { graceMs: 1 } } })
				).toThrow(conflict);
				expect(() => RocksDatabase.open(dbPath, { ...raw, compactionFilter: {} })).toThrow(
					conflict
				);
				expect(() =>
					RocksDatabase.open(dbPath, {
						...raw,
						compactionFilter: {},
						createColumnFamilies: ['sibling'],
					})
				).toThrow(conflict);
				expect(db.columns).not.toContain('sibling');

				const same = RocksDatabase.open(dbPath, { ...raw, compactionFilter: { ...bothRules } });
				const inherits = RocksDatabase.open(dbPath, raw);
				try {
					await putAll(inherits, { expired: expired(), live: live() });
					await inherits.compact();
					expect(present(db, ['expired', 'live'])).toEqual(['live']);
				} finally {
					same.close();
					inherits.close();
				}
			}));

		it('lets an open column family with no rules, or empty ones, take them from a later open', () =>
			dbRunner(
				{
					dbOptions: [
						{ ...raw, compactionFilter: {} },
						{ ...raw, name: 'table' },
					],
				},
				async ({ db: root, dbPath }, { db: table }) => {
					const opened = [undefined, 'table'].map((name) =>
						RocksDatabase.open(dbPath, { ...raw, name, compactionFilter: bothRules })
					);
					try {
						for (const db of [root, table]) {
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

		it('replaces the rules of a column family that no handle has open', () =>
			dbRunner({ dbOptions: [{ ...raw, compactionFilter: {} }] }, async ({ dbPath }) => {
				const tombstonesOnly = { tombstone: { retentionMs: DAY } };
				let table = RocksDatabase.open(dbPath, {
					...raw,
					name: 'table',
					compactionFilter: tombstonesOnly,
				});
				table.close();

				table = RocksDatabase.open(dbPath, {
					...raw,
					name: 'table',
					compactionFilter: { expiration: {} },
				});
				try {
					await putAll(table, { expired: expired(), tombstone: tombstone(2 * DAY) });
					await table.compact();
					expect(present(table, ['expired', 'tombstone'])).toEqual(['tombstone']);
				} finally {
					table.close();
				}
			}));

		it('does not hand the rules to a column family opened with use()', () =>
			dbRunner({ dbOptions: [{ ...raw, compactionFilter: bothRules }] }, async ({ db }) => {
				const inherited = db.use('inherited');
				const explicit = db.use('explicit', { compactionFilter: { expiration: {} } });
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
			}));

		it('rejects rules the native layer would otherwise wrap or default', () => {
			const path = generateDBPath();
			const rules = {
				expiration: true,
				expirationGraceMs: 0,
				expirationExcludeFlags: 0,
				tombstone: false,
				tombstoneRetentionMs: 0,
				tombstoneExcludeFlags: 0,
				readBlobValues: false,
			};
			try {
				const bad: Record<string, unknown>[] = [
					...[2 ** 32 + 1, 1.5, -1, NaN].map((mask) => ({ expirationExcludeFlags: mask })),
					{ tombstone: true, tombstoneRetentionMs: undefined },
					{ tombstone: true, tombstoneRetentionMs: null },
					{ expirationGraceMs: null },
					{ expirationGraceMs: '5' },
					{ expirationExcludeFlags: null },
					{ tombstoneExcludeFlags: null },
					{ expirationExcludeFlag: 1 },
				];
				for (const fields of bad) {
					const native = new NativeDatabase();
					expect(
						() => native.open(path, { compactionFilter: { ...rules, ...fields } as never }),
						JSON.stringify(fields)
					).toThrow(/compactionFilter/);
				}
				expect(() => new NativeDatabase().open(path, { compactionFilter: [] as never })).toThrow(
					TypeError
				);
			} finally {
				rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			}
		});

		it('reopens with or without the option, and forgets the rules once closed', async () => {
			const path = generateDBPath();
			try {
				let db = RocksDatabase.open(path, { ...raw, compactionFilter: bothRules });
				await putAll(db, { live: live() });
				db.close();

				db = RocksDatabase.open(path, raw);
				await putAll(db, { expired: expired() });
				await db.compact({ bottommost: true });
				expect(present(db, ['expired', 'live'])).toEqual(['expired', 'live']);
				db.close();

				db = RocksDatabase.open(path, { ...raw, readOnly: true, compactionFilter: bothRules });
				expect(present(db, ['expired', 'live'])).toEqual(['expired', 'live']);
				db.close();

				db = RocksDatabase.open(path, { ...raw, compactionFilter: bothRules });
				await db.compact();
				expect(present(db, ['expired', 'live'])).toEqual(['live']);
				db.close();
			} finally {
				rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			}
		});

		it('rejects malformed rules', () => {
			const bad: [unknown, typeof TypeError | typeof RangeError][] = [
				['expired', TypeError],
				[[], TypeError],
				[{ expire: {} }, TypeError],
				[{ expiration: true }, TypeError],
				[{ expiration: { flag: 1 } }, TypeError],
				[{ expiration: { graceMs: -1 } }, RangeError],
				[{ expiration: { graceMs: Infinity } }, RangeError],
				[{ expiration: { graceMs: '5' } }, RangeError],
				[{ expiration: { excludeFlags: 0x1000000 } }, RangeError],
				[{ expiration: { excludeFlags: 1.5 } }, RangeError],
				[{ expiration: { excludeFlags: RECORD_EXPIRATION_FLAG } }, RangeError],
				[{ tombstone: {} }, RangeError],
				[{ tombstone: { retentionMs: NaN } }, RangeError],
				[{ tombstone: { retentionMs: DAY, excludeFlags: RECORD_TOMBSTONE_FLAG } }, RangeError],
				[{ readBlobValues: 1 }, TypeError],
			];
			for (const [compactionFilter, errorType] of bad) {
				expect(
					() =>
						normalizeCompactionFilter(compactionFilter as RocksDatabaseOptions['compactionFilter']),
					JSON.stringify(compactionFilter)
				).toThrow(errorType);
			}
			expect(normalizeCompactionFilter(undefined)).toBeUndefined();
			expect(normalizeCompactionFilter({})).toMatchObject({ expiration: false, tombstone: false });
		});
	});
});
