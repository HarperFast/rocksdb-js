import { RocksDatabase } from '../src/index.ts';
import { constants } from '../src/load-binding.ts';
import { Transaction } from '../src/transaction.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { spawnSync } from 'node:child_process';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';

const { POPULATE_VERSION_FLAG, FRESH_VERSION_FLAG, VERSION_NOT_UNIQUE_FLAG } = constants;

const VERSION_HEADER_TAG = 0x0e;

/**
 * A value carrying the version header: 8-byte big-endian version, then the 4-byte big-endian
 * metadata word (tag byte + 24 flag bits) a producer writes when it has flags to declare.
 */
function valueWithHeader(version: number, flags = 0, tag = VERSION_HEADER_TAG): Buffer {
	const value = Buffer.alloc(16);
	value.writeDoubleBE(version, 0);
	value.writeUInt32BE((((tag << 24) >>> 0) | flags) >>> 0, 8);
	return value;
}

describe('Verification Table', () => {
	describe('verifyVersion() / populateVersion()', () => {
		it('returns false on an unseeded slot', () =>
			dbRunner(async ({ db }) => {
				expect(db.verifyVersion('never-written', 1.5e12)).toBe(false);
			}));

		it('returns true after populateVersion with the same version', () =>
			dbRunner(async ({ db }) => {
				const version = 1700000000000;
				db.populateVersion('foo', version);
				expect(db.verifyVersion('foo', version)).toBe(true);
			}));

		it('returns false after populateVersion with a different version', () =>
			dbRunner(async ({ db }) => {
				db.populateVersion('foo', 1700000000000);
				expect(db.verifyVersion('foo', 1700000000001)).toBe(false);
			}));

		it('overwrites a prior version', () =>
			dbRunner(async ({ db }) => {
				db.populateVersion('foo', 1.0e12);
				db.populateVersion('foo', 2.0e12);
				expect(db.verifyVersion('foo', 1.0e12)).toBe(false);
				expect(db.verifyVersion('foo', 2.0e12)).toBe(true);
			}));

		it('isolates entries by key', () =>
			dbRunner(async ({ db }) => {
				db.populateVersion('alpha', 1.1e12);
				db.populateVersion('beta', 2.2e12);
				expect(db.verifyVersion('alpha', 1.1e12)).toBe(true);
				expect(db.verifyVersion('alpha', 2.2e12)).toBe(false);
				expect(db.verifyVersion('beta', 2.2e12)).toBe(true);
				expect(db.verifyVersion('beta', 1.1e12)).toBe(false);
			}));

		it('treats version 0 as not-fresh', () =>
			dbRunner(async ({ db }) => {
				// 0 means "empty/unknown" in the slot encoding. Populating with 0
				// is a no-op; verifying against 0 always returns false.
				db.populateVersion('foo', 0);
				expect(db.verifyVersion('foo', 0)).toBe(false);
				db.populateVersion('foo', 1.5e12);
				expect(db.verifyVersion('foo', 0)).toBe(false);
				expect(db.verifyVersion('foo', 1.5e12)).toBe(true);
			}));

		it('isolates entries between different databases', async () => {
			await dbRunner(
				{
					dbOptions: [{}, { path: generateDBPath() }],
				},
				async ({ db: db1 }, { db: db2 }) => {
					// The db pointer is mixed into the slot hash, so the same key in two
					// different databases maps to different slots. Populate many keys in
					// db1 and confirm db2 sees (almost) none of them as fresh.
					//
					// Asserted statistically rather than on a single key: the VT is
					// process-global with a fixed slot count, so a stray hash collision —
					// or a freed database's address being reused for db2 with leftover slot
					// state — can make an individual key spuriously verify. That is by
					// design (collisions cause false invalidations, never incorrect
					// results). Per-key distinct versions avoid cross-test contamination,
					// and the threshold still fails loudly if the db pointer were NOT mixed
					// into the hash — then every key would leak.
					const N = 100;
					let leaked = 0;
					for (let i = 0; i < N; i++) {
						const key = `cross-db-iso-${i}`;
						const version = 1.5e12 + i;
						db1.populateVersion(key, version);
						if (db2.verifyVersion(key, version)) leaked++;
					}
					expect(leaked).toBeLessThan(N / 4);
				}
			);
		});
	});

	describe('getSync() with expectedVersion fast path', () => {
		it('returns FRESH_VERSION_FLAG when slot matches', () =>
			dbRunner(async ({ db }) => {
				const key = Buffer.from('hot-key');
				const version = 1.7e12;
				db.populateVersion(key, version);

				// Bypass the Store wrapper to access the native getSync directly
				// with the optional expectedVersion 4th arg. This is the path Harper
				// will use after a JS-side WeakMap cache hit.
				const native = (db as any).store.db;
				const result = native.getSync(key, 0, undefined, version);
				expect(result).toBe(FRESH_VERSION_FLAG);
			}));

		it('falls through to a normal read when slot does not match', () =>
			dbRunner({ dbOptions: [{ encoding: false }] }, async ({ db }) => {
				const key = 'cold-key';
				const value = Buffer.alloc(16);
				value.writeDoubleBE(1.7e12, 0);
				value.writeUInt32BE(0xdeadbeef, 8);
				await db.put(key, value);

				const native = (db as any).store.db;
				// expectedVersion does NOT match what's in the slot (slot is empty);
				// getSync falls through to a normal read and returns the value.
				const result = native.getSync(Buffer.from(key), 0, undefined, 9.9e12);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
				expect(result).toBeDefined();
			}));

		it('seeds the slot when POPULATE_VERSION_FLAG is set on a successful read', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'populate-key';
				const valueVersion = 1.7e12;
				const value = Buffer.alloc(16);
				value.writeDoubleBE(valueVersion, 0);
				value.writeUInt32BE(0xdeadbeef, 8);
				await db.put(key, value);

				expect(db.verifyVersion(key, valueVersion)).toBe(false);

				const native = (db as any).store.db;
				native.getSync(Buffer.from(key), POPULATE_VERSION_FLAG, undefined, undefined);

				expect(db.verifyVersion(key, valueVersion)).toBe(true);
			}));
	});

	describe('config({ verificationTableEntries })', () => {
		it('throws when set to a negative value', () => {
			expect(() => RocksDatabase.config({ verificationTableEntries: -1 })).toThrow(
				'Verification table entries must be a positive integer or 0 to disable verification'
			);
		});

		it('throws if changed after the table is materialized', () =>
			dbRunner(async ({ db }) => {
				// Touching populateVersion materializes the verification table.
				db.populateVersion('any-key', 1e12);
				expect(() => RocksDatabase.config({ verificationTableEntries: 64 })).toThrow(
					'Verification table size cannot be changed after the first database is opened'
				);
			}));
	});

	// The single-accessible-version invariant: a getSync populate may only mark a
	// slot fresh when the key's LATEST version is the single accessible value —
	// no read snapshot older than that latest write is still open. This is gated
	// in vtPopulateIfSettled, which reads the latest version itself (so a
	// transactional/snapshot read cannot publish a stale value) and compares the
	// oldest active snapshot's wall-clock time against the version's ms timestamp.
	// (db.populateVersion is the separate low-level primitive and is NOT gated.)
	const makeValue = (versionMs: number): Buffer => {
		const value = Buffer.alloc(16);
		value.writeDoubleBE(versionMs, 0);
		return value;
	};

	describe('snapshot-gated populate (single-version invariant)', () => {
		it('a transactional read seeds the VT when the key is settled', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('txn-seeds');
				const version = 1.7e12; // a settled (well in the past) version
				await db.put(key, makeValue(version));
				expect(db.verifyVersion(key, version)).toBe(false); // not seeded yet

				// A read INSIDE a transaction must still seed the cache when settled —
				// this is the whole point: Harper's reads are transactional.
				await db.transaction(async (txn: Transaction) => {
					txn.getBinarySync(key, { populateVersion: true } as any);
				});

				expect(db.verifyVersion(key, version)).toBe(true);
			}));

		it('an async read seeds the VT when the key is settled', () =>
			dbRunner(
				{ dbOptions: [{ encoding: false, verificationTable: true, noBlockCache: true }] },
				async ({ db }) => {
					const key = Buffer.from('async-seeds');
					const version = 1.7e12;
					await db.put(key, makeValue(version));
					await db.flush();
					expect(db.verifyVersion(key, version)).toBe(false);

					const result = db.getBinary(key, { expectedVersion: version } as any);
					expect(result).toBeInstanceOf(Promise);
					expect(await result).toBe(FRESH_VERSION_FLAG);
					expect(db.verifyVersion(key, version)).toBe(true);
				}
			));

		it('suppresses seeding while a snapshot older than the latest version is open', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('gated');
				// Craft a version timestamp in the future so it is unambiguously newer
				// than the snapshot we open now (second-granularity safe).
				const futureVersion = (Math.floor(Date.now() / 1000) + 30) * 1000;
				await db.put(key, makeValue(futureVersion));

				// Open a read snapshot now — older than the (future-dated) latest write.
				const snap = new Transaction(db.store);
				snap.getBinarySync(Buffer.from('anchor')); // forces SetSnapshot
				try {
					expect(db.getOldestSnapshotTimestamp()).toBeGreaterThan(0);
					// A non-transactional populate read: vtPopulateIfSettled sees an
					// open snapshot older than the latest version → suppresses.
					const native = (db as any).store.db;
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, futureVersion)).toBe(false);
				} finally {
					snap.abort();
				}

				// Once the snapshot closes, a populate read settles the slot.
				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, futureVersion)).toBe(true);
			}));

		// FIX D: Sequence-number gate for backdated replicated versions.
		// A version whose wall-clock timestamp predates the oldest open snapshot's
		// creation time passes Gate 1 (the original wall-clock check), but if that
		// version was written locally AFTER the snapshot was taken (i.e. its write
		// sequence number > oldest_snapshot_seq), the snapshot cannot see it.
		// Gate 2 (sequence-number check) blocks publication in that case.
		//
		// This case uses a sentinel write so the snapshot sits at sequence >= 1;
		// the following test covers a snapshot taken at sequence 0 (fresh DB).
		it('suppresses seeding for backdated version written after the open snapshot (FIX D)', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('backdated-key');
				// A very old timestamp (2001-09-09) that pre-dates any plausible local
				// snapshot creation time → Gate 1 passes for this version, even with
				// a snapshot open right now.
				const backdatedVersion = 1.0e12;

				// Sentinel write so the snapshot is taken at a non-zero sequence.
				await db.put(Buffer.from('sentinel'), makeValue(1.5e12));

				// Open a snapshot to pin the current DB sequence (S1 >= 1).
				const snap = new Transaction(db.store);
				snap.getBinarySync(Buffer.from('sentinel')); // forces SetSnapshot

				try {
					// Write the backdated version AFTER the snapshot is open (seq S2 > S1).
					// This models a replicated write: origin timestamp is old but the local
					// apply sequence is newer than the open snapshot.
					await db.put(key, makeValue(backdatedVersion));

					// Attempt to seed the VT. Gate 1 would pass (backdatedVersion << now).
					// Gate 2 must block because oldest_snapshot_seq (S1) < latest_seq (S2).
					const native = (db as any).store.db;
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, backdatedVersion)).toBe(false);
				} finally {
					snap.abort();
				}

				// After snapshot drains, the sequence gate passes and the slot settles.
				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, backdatedVersion)).toBe(true);
			}));

		it('suppresses async seeding while an older snapshot is open', () =>
			dbRunner(
				{ dbOptions: [{ encoding: false, verificationTable: true, noBlockCache: true }] },
				async ({ db }) => {
					const key = Buffer.from('async-backdated-key');
					const backdatedVersion = 1.0e12;
					await db.put(Buffer.from('async-sentinel'), makeValue(1.5e12));

					const snap = new Transaction(db.store);
					snap.getBinarySync(Buffer.from('async-sentinel'));
					try {
						await db.put(key, makeValue(backdatedVersion));
						await db.flush();

						const result = db.getBinary(key, { expectedVersion: backdatedVersion } as any);
						expect(result).toBeInstanceOf(Promise);
						expect(await result).toBe(FRESH_VERSION_FLAG);
						expect(db.verifyVersion(key, backdatedVersion)).toBe(false);
					} finally {
						snap.abort();
					}
				}
			));

		// A snapshot taken on a fresh DB legitimately has sequence 0; Gate 2 must
		// still protect it (no `oldestSnapshotSeq != 0` exemption — a backdated
		// write at seq > 0 would otherwise publish past the seq-0 snapshot).
		it('suppresses seeding for a backdated write past a snapshot taken at sequence 0 (FIX D)', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('backdated-seq0');
				const backdatedVersion = 1.0e12;

				// No sentinel write: the snapshot is taken on the fresh DB at seq 0.
				const snap = new Transaction(db.store);
				snap.getBinarySync(Buffer.from('missing')); // forces SetSnapshot at seq 0

				try {
					// Backdated write after the snapshot (seq > 0).
					await db.put(key, makeValue(backdatedVersion));

					const native = (db as any).store.db;
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, backdatedVersion)).toBe(false);
				} finally {
					snap.abort();
				}

				// Snapshot drained → publication resumes.
				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, backdatedVersion)).toBe(true);
			}));
	});

	// FIX A: clear() must invalidate the VT.
	describe('VT invalidation on clear()', () => {
		it('verifyVersion returns false after clearSync() on a VT-enabled store', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('clear-me');
				const version = 1.7e12;
				await db.put(key, makeValue(version));

				// Seed the VT slot with the version.
				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(true);

				// Synchronous clear: VT sweep must follow the data delete.
				db.clearSync();

				// Slot should be advanced to settled-empty; stale version no longer fresh.
				expect(db.verifyVersion(key, version)).toBe(false);
			}));

		it('verifyVersion returns false after async clear() on a VT-enabled store', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('clear-me-async');
				const version = 1.71e12;
				await db.put(key, makeValue(version));

				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(true);

				await db.clear();

				expect(db.verifyVersion(key, version)).toBe(false);
			}));

		it('a stale expectedVersion read after clearSync does not return FRESH', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('stale-after-clear');
				const version = 1.72e12;
				await db.put(key, makeValue(version));

				const native = (db as any).store.db;
				// Seed the slot.
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(true);

				db.clearSync();

				// A getSync with expectedVersion (the harper "check cache freshness" path)
				// must fall through to a DB read (key not found), not return FRESH.
				const result = native.getSync(key, 0, undefined, version);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
				expect(result).toBeUndefined();
			}));
	});

	// Drop of a non-default column family bulk-deletes like clear() and must
	// sweep the VT the same way (default-CF drop routes to clear(), covered above).
	describe('VT invalidation on drop of a non-default column family', () => {
		it('verifyVersion returns false after dropSync()', () =>
			dbRunner(
				{ dbOptions: [{ name: 'droppable', encoding: false, verificationTable: true }] },
				async ({ db }) => {
					const key = Buffer.from('drop-me');
					const version = 1.73e12;
					await db.put(key, makeValue(version));

					const native = (db as any).store.db;
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, version)).toBe(true);

					db.dropSync();

					expect(db.verifyVersion(key, version)).toBe(false);
				}
			));

		it('verifyVersion returns false after async drop()', () =>
			dbRunner(
				{ dbOptions: [{ name: 'droppable-async', encoding: false, verificationTable: true }] },
				async ({ db }) => {
					const key = Buffer.from('drop-me-async');
					const version = 1.74e12;
					await db.put(key, makeValue(version));

					const native = (db as any).store.db;
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, version)).toBe(true);

					await db.drop();

					expect(db.verifyVersion(key, version)).toBe(false);
				}
			));
	});

	// FIX B: non-transactional putSync/removeSync must invalidate the VT.
	describe('VT invalidation on non-transactional putSync/removeSync', () => {
		it('putSync advances the slot so a stale expectedVersion is no longer FRESH', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('non-txn-put');
				const v1 = 1.7e12;
				const v2 = 1.8e12;
				await db.put(key, makeValue(v1));

				const native = (db as any).store.db;
				// Seed the slot with v1.
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, v1)).toBe(true);

				// Non-transactional putSync with a new version.
				native.putSync(key, makeValue(v2));

				// v1 must no longer verify as FRESH (slot advanced by the write).
				expect(db.verifyVersion(key, v1)).toBe(false);

				// A getSync with stale expectedVersion must NOT return FRESH_VERSION_FLAG.
				const result = native.getSync(key, 0, undefined, v1);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
			}));

		it('removeSync advances the slot so a stale expectedVersion is no longer FRESH', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('non-txn-remove');
				const v1 = 1.7e12;
				await db.put(key, makeValue(v1));

				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, v1)).toBe(true);

				// Non-transactional removeSync invalidates the slot.
				native.removeSync(key);

				expect(db.verifyVersion(key, v1)).toBe(false);

				// Key is gone and slot is settled-empty; FRESH_VERSION_FLAG must NOT fire.
				const result = native.getSync(key, 0, undefined, v1);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
				expect(result).toBeUndefined();
			}));
	});

	// #1864: VT slot identity uses the DBDescriptor's per-open epoch, not its heap
	// pointer. A descriptor pointer is freed on close and routinely re-used by the
	// allocator on the next open of the same (or another) path, while RocksDB keeps
	// cfId stable across reopens — so before the epoch, a version cached by a prior
	// in-process incarnation could be addressed (and trusted, as a spurious FRESH)
	// by a later one, resolving present/absent keys wrongly until the slots settled.
	// A fresh empty DB opened right after a close is the most likely address-reuse
	// victim; these tests exercise the end-to-end read paths across a close/reopen.
	describe('VT identity across DB open/close lifecycle (#1864)', () => {
		const settledVersion = 1.5e12; // well in the past → immediately cacheable

		it('a version cached before close never leaks into a later incarnation (non-resurrection)', async () => {
			const key = Buffer.from('reused-slot-key');
			// Loop so allocator address-reuse (the real-world trigger) is very likely
			// to occur at least once; the epoch makes every iteration read cold.
			for (let i = 0; i < 40; i++) {
				const db = new RocksDatabase(generateDBPath(), {
					encoding: false,
					verificationTable: true,
				});
				db.open();
				try {
					const native = (db as any).store.db;
					// This incarnation is a brand-new, empty DB: the key does not exist
					// here. A stale slot from the just-closed prior incarnation (which
					// seeded `settledVersion` below) must NOT surface as FRESH — it must
					// read through and report not-found.
					const stale = native.getSync(key, 0, undefined, settledVersion);
					expect(stale).not.toBe(FRESH_VERSION_FLAG);
					expect(stale).toBeUndefined();
					expect(db.verifyVersion(key, settledVersion)).toBe(false);

					// Seed this incarnation's slot so the NEXT iteration's (likely
					// address-reusing) descriptor would observe it without the epoch.
					await db.put(key, makeValue(settledVersion));
					native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
					expect(db.verifyVersion(key, settledVersion)).toBe(true);
				} finally {
					db.close();
				}
			}
		}, 60_000);

		it('a transactional point-get after write/flush/close/reopen returns the persisted value and agrees with range/raw', async () => {
			const path = generateDBPath();
			const key = Buffer.from('persisted-key');
			const value = makeValue(settledVersion);

			// Incarnation 1: persist + flush to disk, seed the VT slot, then close.
			{
				const db = new RocksDatabase(path, { encoding: false, verificationTable: true });
				db.open();
				const native = (db as any).store.db;
				await db.put(key, value);
				await db.flush();
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, settledVersion)).toBe(true);
				db.close();
			}

			// Incarnation 2: reopen the same path (pre-existing persisted data). A
			// transactional point-get must return the actual persisted bytes,
			// agreeing with getRange and raw getBinarySync. (A cache-freshness read
			// carrying the pre-close version may legitimately answer FRESH when the
			// descriptor was reused for the same unchanged data; the false-positive
			// paths — absent/deleted keys — are covered by the other two tests.)
			{
				const db = new RocksDatabase(path, { encoding: false, verificationTable: true });
				db.open();
				try {
					const raw = db.getBinarySync(key) as Buffer;
					expect(raw).toBeDefined();
					expect(Buffer.from(raw).equals(value)).toBe(true);

					const fromRange = [...db.getRange()].map((e: any) => e.value as Buffer);
					expect(fromRange.length).toBe(1);
					expect(Buffer.from(fromRange[0]).equals(value)).toBe(true);

					await db.transaction(async (txn: Transaction) => {
						const got = txn.getBinarySync(key);
						expect(got).toBeDefined();
						expect(Buffer.from(got as Buffer).equals(value)).toBe(true);
					});
				} finally {
					db.close();
				}
			}
		});

		it('a delete in a reopened incarnation is not resurrected by a stale slot and holds under a snapshot', async () => {
			const path = generateDBPath();
			const key = Buffer.from('delete-me');
			const value = makeValue(settledVersion);

			// Incarnation 1: write + seed the slot, close (slot may hold the version).
			{
				const db = new RocksDatabase(path, { encoding: false, verificationTable: true });
				db.open();
				const native = (db as any).store.db;
				await db.put(key, value);
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, settledVersion)).toBe(true);
				db.close();
			}

			// Incarnation 2: reopen, delete the record, then confirm no read path
			// resurrects it via a stale slot — including a transactional read carrying
			// the old version, and a snapshot opened after the delete.
			{
				const db = new RocksDatabase(path, { encoding: false, verificationTable: true });
				db.open();
				try {
					const native = (db as any).store.db;
					expect(db.getBinarySync(key)).toBeDefined(); // persisted row is present
					native.removeSync(key);

					expect(db.verifyVersion(key, settledVersion)).toBe(false);
					expect(db.getBinarySync(key)).toBeUndefined();
					expect([...db.getRange()].length).toBe(0);

					await db.transaction(async (txn: Transaction) => {
						const got = txn.getBinarySync(key, { expectedVersion: settledVersion } as any);
						expect(got).not.toBe(FRESH_VERSION_FLAG);
						expect(got).toBeUndefined();
					});
				} finally {
					db.close();
				}
			}
		});
	});

	describe('VERSION_NOT_UNIQUE_FLAG', () => {
		// The flag is the producer telling us it has stored more than one distinct value under this
		// version, which is the one thing that invalidates version equality as evidence.
		const version = 1.7e12;

		it('does not answer FRESH for a marked value whose version matches expectedVersion', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'not-unique-no-fresh';
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));

				const native = (db as any).store.db;
				const result = native.getSync(Buffer.from(key), 0, undefined, version);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
				expect(result).toBeDefined();
			}));

		it('answers FRESH for the same value once the flag is cleared', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'not-unique-control';
				await db.put(key, valueWithHeader(version));

				const native = (db as any).store.db;
				expect(native.getSync(Buffer.from(key), 0, undefined, version)).toBe(FRESH_VERSION_FLAG);
			}));

		it('does not publish a marked value’s version to a slot', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'not-unique-no-populate';
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));

				const native = (db as any).store.db;
				native.getSync(Buffer.from(key), POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(false);

				// ...and a read carrying expectedVersion does not publish it either, which is what
				// would otherwise let a second holder of a differing value verify against it.
				native.getSync(Buffer.from(key), 0, undefined, version);
				expect(db.verifyVersion(key, version)).toBe(false);
			}));

		it('caches again once a later write gives the value a version of its own', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'not-unique-recovers';
				const native = (db as any).store.db;
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));
				native.getSync(Buffer.from(key), POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(false);

				const advanced = version + 1;
				await db.put(key, valueWithHeader(advanced));
				native.getSync(Buffer.from(key), POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, advanced)).toBe(true);
			}));

		it('reads the flag only from a tagged metadata word', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				// Same bit, but the word is not tagged as a metadata word — it is the value's own
				// payload, so it must not be interpreted. Producers that write no header keep the
				// behaviour they had.
				const key = 'not-unique-untagged';
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG, 0xab));

				const native = (db as any).store.db;
				expect(native.getSync(Buffer.from(key), 0, undefined, version)).toBe(FRESH_VERSION_FLAG);
			}));

		it('does not answer FRESH on the transactional path either', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = Buffer.from('not-unique-txn');
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));

				const txn = new Transaction(db.store, { coordinatedRetry: true });
				try {
					const result = txn.getBinarySync(key, { expectedVersion: version } as any);
					expect(result).not.toBe(FRESH_VERSION_FLAG);
					expect(result).toBeDefined();
					expect(db.verifyVersion(key, version)).toBe(false);
				} finally {
					txn.abort();
				}
			}));

		it('does not answer FRESH from a snapshot value when the latest is marked', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				// The value in hand is not the evidence — the consumer's cached copy may have come from
				// the newer value that made the version ambiguous, which the snapshot cannot see.
				const key = Buffer.from('not-unique-behind-snapshot');
				await db.put(key, valueWithHeader(version));

				const txn = new Transaction(db.store, { coordinatedRetry: true });
				try {
					// Pin the snapshot on the pre-marked value, then mark it under the same version.
					expect(txn.getBinarySync(key, {} as any)).toBeDefined();
					await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));

					const result = txn.getBinarySync(key, { expectedVersion: version } as any);
					expect(result).not.toBe(FRESH_VERSION_FLAG);
					expect(db.verifyVersion(key, version)).toBe(false);
				} finally {
					txn.abort();
				}
			}));

		it('does not publish from an async transactional snapshot read while its snapshot is behind', () =>
			dbRunner(
				{ dbOptions: [{ encoding: false, verificationTable: true, noBlockCache: true }] },
				async ({ db }) => {
					const key = Buffer.from('async-behind-snapshot');
					const latestVersion = version + 1;
					await db.put(key, valueWithHeader(version));

					const txn = new Transaction(db.store, { coordinatedRetry: true });
					try {
						// Pin a snapshot on the first value before advancing it. Flushing then forces
						// the second read through TransactionHandle's async kReadAllTier fallback.
						expect(txn.getBinarySync(key, {} as any)).toBeDefined();
						await db.put(key, valueWithHeader(latestVersion));
						await db.flush();

						const result = txn.getBinary(key, { expectedVersion: version } as any);
						expect(result).toBeInstanceOf(Promise);
						expect(await result).toBe(FRESH_VERSION_FLAG);
						expect(db.verifyVersion(key, version)).toBe(false);
						expect(db.verifyVersion(key, latestVersion)).toBe(false);
					} finally {
						txn.abort();
					}
				}
			));

		it('does not answer FRESH on the async path either', () =>
			dbRunner({ dbOptions: [{ encoding: false, verificationTable: true }] }, async ({ db }) => {
				const key = 'not-unique-async';
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));

				const result = await db.getBinary(key, { expectedVersion: version } as any);
				expect(result).not.toBe(FRESH_VERSION_FLAG);
				expect(result).toBeDefined();
				expect(db.verifyVersion(key, version)).toBe(false);
			}));

		it('does not answer FRESH on the async transactional path either', () =>
			dbRunner(
				{ dbOptions: [{ encoding: false, verificationTable: true, noBlockCache: true }] },
				async ({ db }) => {
					const key = Buffer.from('not-unique-async-txn');
					await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));
					await db.flush();

					const txn = new Transaction(db.store, { coordinatedRetry: true });
					try {
						const result = txn.getBinary(key, { expectedVersion: version } as any);
						expect(result).toBeInstanceOf(Promise);
						const value = await result;
						expect(value).not.toBe(FRESH_VERSION_FLAG);
						expect(value).toBeDefined();
						expect(db.verifyVersion(key, version)).toBe(false);
					} finally {
						txn.abort();
					}
				}
			));
	});

	describe('participation is per column family (#998)', () => {
		const cachedOptions = { name: 'cached', encoding: false, verificationTable: true } as const;
		const plainOptions = { name: 'cached', encoding: false } as const;

		function seed(db: RocksDatabase, key: Buffer, version: number): void {
			db.getSync(key, { populateVersion: true });
			expect(db.getSync(key, { expectedVersion: version })).toBe(FRESH_VERSION_FLAG);
		}

		function expectStale(db: RocksDatabase, key: Buffer, version: number, current?: number): void {
			expect(db.verifyVersion(key, version)).toBe(false);
			const result = db.getSync(key, { expectedVersion: version });
			if (current === undefined) {
				expect(result).toBeUndefined();
			} else {
				expect(Buffer.from(result).readDoubleBE(0)).toBe(current);
			}
		}

		it('a putSync through a handle opened without the option invalidates the slot', () =>
			dbRunner(
				{ dbOptions: [cachedOptions, plainOptions] },
				async ({ db: cached }, { db: plain }) => {
					const key = Buffer.from('plain-put-sync');
					await cached.put(key, makeValue(1.5e12));
					seed(cached, key, 1.5e12);
					plain.putSync(key, makeValue(1.6e12));
					expectStale(cached, key, 1.5e12, 1.6e12);
				}
			));

		it('a removeSync through a handle opened without the option invalidates the slot', () =>
			dbRunner(
				{ dbOptions: [cachedOptions, plainOptions] },
				async ({ db: cached }, { db: plain }) => {
					const key = Buffer.from('plain-remove-sync');
					await cached.put(key, makeValue(1.5e12));
					seed(cached, key, 1.5e12);
					plain.removeSync(key);
					expectStale(cached, key, 1.5e12);
				}
			));

		it('a transactional write through a handle opened without the option invalidates the slot', () =>
			dbRunner(
				{ dbOptions: [cachedOptions, plainOptions] },
				async ({ db: cached }, { db: plain }) => {
					const key = Buffer.from('plain-txn');
					await cached.put(key, makeValue(1.5e12));
					seed(cached, key, 1.5e12);
					await plain.put(key, makeValue(1.6e12));
					expectStale(cached, key, 1.5e12, 1.6e12);

					seed(cached, key, 1.6e12);
					await cached.transaction(async (txn: Transaction) => {
						plain.putSync(key, makeValue(1.7e12), { transaction: txn });
					});
					expectStale(cached, key, 1.6e12, 1.7e12);
				}
			));

		it('rejects an explicit verificationTable: false only while a handle on the column family participates', async () => {
			const conflict = expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' });
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const cached = new RocksDatabase(path, cachedOptions).open();
			const inherited = new RocksDatabase(path, plainOptions).open();
			const optOut = new RocksDatabase(path, { ...plainOptions, verificationTable: false });
			const reopened = new RocksDatabase(path, cachedOptions);
			try {
				const key = Buffer.from('explicit-false');
				await cached.put(key, makeValue(1.5e12));
				seed(cached, key, 1.5e12);
				expect(() => optOut.open()).toThrow(conflict);
				cached.close();
				expect(() => optOut.open()).toThrow(conflict);
				inherited.close();

				optOut.open();
				optOut.putSync(key, makeValue(1.6e12));
				expect(() => reopened.open()).toThrow(conflict);
				optOut.close();
				reopened.open();
				expectStale(reopened, key, 1.5e12, 1.6e12);
			} finally {
				reopened.close();
				optOut.close();
				inherited.close();
				cached.close();
				keepAlive.close();
			}
		});

		it('keeps participating after every opted-in handle closes', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const cached = new RocksDatabase(path, cachedOptions).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			try {
				const key = Buffer.from('outlives-handle');
				await cached.put(key, makeValue(1.5e12));
				seed(cached, key, 1.5e12);
				cached.close();
				plain.putSync(key, makeValue(1.6e12));
				cached.open();
				expectStale(cached, key, 1.5e12, 1.6e12);
			} finally {
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('rejects opting in while a handle without the option is open on the column family', async () => {
			const path = generateDBPath();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			const other = new RocksDatabase(path, { ...cachedOptions, name: 'other' });
			try {
				expect(() => cached.open()).toThrow(
					expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
				);
				other.open();
				plain.close();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				cached.close();
				other.close();
				plain.close();
			}
		});

		it('rejects opting in while a transaction may hold a write staged through a closed handle', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const key = Buffer.from('staged-before-close');
				await keepAlive.put(Buffer.from('anchor'), makeValue(1.4e12));
				await plain.put(key, makeValue(1.5e12));
				const txn = new Transaction(keepAlive.store);
				plain.putSync(key, makeValue(1.6e12), { transaction: txn });
				plain.close();
				expect(() => cached.open()).toThrow(
					expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
				);
				txn.abort();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('allows opting in after a transaction owned by the closed handle aborts', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const txn = new Transaction(plain.store);
				plain.putSync(Buffer.from('owned-by-plain'), makeValue(1.5e12), { transaction: txn });
				plain.close();
				txn.abort();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				cached.close();
				keepAlive.close();
			}
		});

		it('opting in after a handle without the option closes discards the slots it seeded', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const key = Buffer.from('seeded-by-plain');
				plain.putSync(key, makeValue(1.5e12));
				plain.populateVersion(key, 1.5e12);
				plain.putSync(key, makeValue(1.6e12));
				expect(plain.verifyVersion(key, 1.5e12)).toBe(true);
				plain.close();
				cached.open();
				expectStale(cached, key, 1.5e12, 1.6e12);
			} finally {
				cached.close();
				keepAlive.close();
			}
		});

		it('allows opting in while only transactions created after the handle closed are pending', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			let txn: Transaction | undefined;
			try {
				await plain.put(Buffer.from('k'), makeValue(1.5e12));
				plain.close();
				txn = new Transaction(keepAlive.store);
				keepAlive.putSync(Buffer.from('unrelated'), makeValue(1.6e12), { transaction: txn });
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				txn?.abort();
				cached.close();
				keepAlive.close();
			}
		});

		it('allows opting in while an older transaction writes only to other column families', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const other = new RocksDatabase(path, { name: 'other', encoding: false }).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			const txn = new Transaction(keepAlive.store);
			try {
				keepAlive.putSync(Buffer.from('default'), makeValue(1.5e12), { transaction: txn });
				other.putSync(Buffer.from('other'), makeValue(1.5e12), { transaction: txn });
				plain.close();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				txn.abort();
				cached.close();
				plain.close();
				other.close();
				keepAlive.close();
			}
		});

		it('rejects opting in until a transaction holding a delete staged through a closed handle commits', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const key = Buffer.from('deleted-before-close');
				await plain.put(key, makeValue(1.5e12));
				plain.populateVersion(key, 1.5e12);
				const txn = new Transaction(keepAlive.store);
				plain.removeSync(key, { transaction: txn });
				plain.close();
				expect(() => cached.open()).toThrow(
					expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
				);
				await txn.commit();
				cached.open();
				expectStale(cached, key, 1.5e12);
			} finally {
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('rejects opting in the default column family while a transaction holds a write staged through a closed handle', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path, { name: 'other' }).open();
			const plain = new RocksDatabase(path, { encoding: false }).open();
			const cached = new RocksDatabase(path, { encoding: false, verificationTable: true });
			try {
				const txn = new Transaction(keepAlive.store);
				plain.putSync(Buffer.from('default'), makeValue(1.5e12), { transaction: txn });
				plain.close();
				expect(() => cached.open()).toThrow(
					expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
				);
				txn.abort();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('counts each transaction once per column family however many writes it stages', async () => {
			const conflict = expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' });
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const extras = ['x1', 'x2', 'x3', 'x4'].map((name) =>
				new RocksDatabase(path, { name, encoding: false }).open()
			);
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const first = new Transaction(keepAlive.store);
				const second = new Transaction(keepAlive.store);
				// Written first, so the plain family's count lands past both per-family sets' inline slots.
				for (const db of extras) {
					db.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: first });
				}
				for (let i = 0; i < 3; i++) {
					plain.putSync(Buffer.from(`k${i}`), makeValue(1.5e12), { transaction: first });
					plain.removeSync(Buffer.from(`k${i}`), { transaction: first });
				}
				plain.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: second });
				plain.close();
				expect(() => cached.open()).toThrow(conflict);
				first.abort();
				expect(() => cached.open()).toThrow(conflict);
				second.abort();
				cached.open();
				expect(cached.isOpen()).toBe(true);
			} finally {
				cached.close();
				plain.close();
				for (const db of extras) db.close();
				keepAlive.close();
			}
		});

		it('releases a conflicted transaction’s count when its batch is reset and counts it again on restaging', async () => {
			const conflict = expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' });
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			try {
				const key = Buffer.from('conflicted');
				const txn = new Transaction(keepAlive.store);
				plain.putSync(key, makeValue(1.5e12), { transaction: txn });
				plain.putSync(key, makeValue(1.6e12));
				await expect(txn.commit()).rejects.toMatchObject({ code: 'ERR_BUSY' });
				plain.putSync(key, makeValue(1.7e12), { transaction: txn });
				plain.close();
				expect(() => cached.open()).toThrow(conflict);

				const retried = new Transaction(keepAlive.store);
				const reopened = new RocksDatabase(path, plainOptions).open();
				reopened.putSync(key, makeValue(1.8e12), { transaction: retried });
				reopened.putSync(key, makeValue(1.9e12));
				reopened.close();
				await expect(retried.commit()).rejects.toMatchObject({ code: 'ERR_BUSY' });
				txn.abort();
				cached.open();
				expect(cached.isOpen()).toBe(true);
				retried.abort();
			} finally {
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('releases the count when a transaction abandons its writes, and not again when it aborts', async () => {
			const conflict = expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' });
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const cached = new RocksDatabase(path, cachedOptions);
			const first = new Transaction(keepAlive.store);
			const second = new Transaction(keepAlive.store);
			try {
				const key = Buffer.from('abandoned');
				await plain.put(key, makeValue(1.5e12));
				plain.putSync(key, makeValue(1.6e12), { transaction: first });
				plain.putSync(key, makeValue(1.7e12), { transaction: second });
				plain.close();

				first.abandonWrites();
				first.abandonWrites();
				expect(() => first.commitSync()).toThrow(
					expect.objectContaining({ code: 'ERR_WRITES_ABANDONED' })
				);
				first.abort();
				expect(() => cached.open()).toThrow(conflict);

				second.abandonWrites();
				cached.open();
				seed(cached, key, 1.5e12);
				expect(() => second.commitSync()).toThrow(
					expect.objectContaining({ code: 'ERR_WRITES_ABANDONED' })
				);
				expect(cached.getSync(key, { expectedVersion: 1.5e12 })).toBe(FRESH_VERSION_FLAG);

				for (const expectedVersion of [1.5e12, 1.7e12]) {
					const staged = cached.getSync(key, { transaction: second, expectedVersion });
					expect(Buffer.from(staged).readDoubleBE(0)).toBe(1.7e12);
				}
				expect(cached.verifyVersion(key, 1.7e12)).toBe(false);
				expect(cached.getSync(key, { expectedVersion: 1.5e12 })).toBe(FRESH_VERSION_FLAG);
			} finally {
				first.abort();
				second.abort();
				cached.close();
				plain.close();
				keepAlive.close();
			}
		});

		it('keeps a transaction’s own abandoned writes out of the table', async () => {
			const path = generateDBPath();
			const db = new RocksDatabase(path, cachedOptions).open();
			const txn = new Transaction(db.store);
			try {
				const key = Buffer.from('abandoned-own');
				await db.put(key, makeValue(1.5e12));
				seed(db, key, 1.5e12);
				db.putSync(key, makeValue(1.6e12), { transaction: txn });
				txn.abandonWrites();
				expect(db.verifyVersion(key, 1.5e12)).toBe(false);

				for (const expectedVersion of [1.5e12, 1.6e12]) {
					const staged = txn.getBinarySync(key, { expectedVersion }) as Buffer;
					expect(Buffer.from(staged).readDoubleBE(0)).toBe(1.6e12);
				}
				expect(db.verifyVersion(key, 1.6e12)).toBe(false);
				const committed = db.getSync(key, { expectedVersion: 1.6e12 });
				expect(Buffer.from(committed).readDoubleBE(0)).toBe(1.5e12);
			} finally {
				txn.abort();
				db.close();
			}
		});

		it('releases the count when a write to a dropped column family abandons the transaction', async () => {
			const path = generateDBPath();
			const keepAlive = new RocksDatabase(path).open();
			const plain = new RocksDatabase(path, plainOptions).open();
			const doomed = new RocksDatabase(path, { name: 'doomed', encoding: false }).open();
			const stale = new RocksDatabase(path, { name: 'doomed', encoding: false }).open();
			const cached = new RocksDatabase(path, cachedOptions);
			const txn = new Transaction(keepAlive.store);
			try {
				plain.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: txn });
				plain.close();
				doomed.dropSync();
				expect(() =>
					stale.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: txn })
				).toThrow(expect.objectContaining({ code: 'ERR_COLUMN_FAMILY_DROPPED' }));
				cached.open();
				expect(() => txn.commitSync()).toThrow(
					expect.objectContaining({ code: 'ERR_WRITES_ABANDONED' })
				);
			} finally {
				txn.abort();
				cached.close();
				stale.close();
				doomed.close();
				plain.close();
				keepAlive.close();
			}
		});

		it.each(['commit', 'commitSync'] as const)(
			'releases the count when %s() is refused because a column family it wrote was dropped',
			async (method) => {
				const path = generateDBPath();
				const keepAlive = new RocksDatabase(path).open();
				const plain = new RocksDatabase(path, plainOptions).open();
				const doomed = new RocksDatabase(path, { name: 'doomed', encoding: false }).open();
				const stale = new RocksDatabase(path, { name: 'doomed', encoding: false }).open();
				const cached = new RocksDatabase(path, cachedOptions);
				const txn = new Transaction(keepAlive.store);
				try {
					plain.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: txn });
					stale.putSync(Buffer.from('k'), makeValue(1.5e12), { transaction: txn });
					plain.close();
					doomed.dropSync();
					const dropped = expect.objectContaining({ code: 'ERR_COLUMN_FAMILY_DROPPED' });
					if (method === 'commit') {
						await expect(txn.commit()).rejects.toEqual(dropped);
					} else {
						expect(() => txn.commitSync()).toThrow(dropped);
					}
					cached.open();
					expect(cached.isOpen()).toBe(true);
				} finally {
					txn.abort();
					cached.close();
					stale.close();
					doomed.close();
					plain.close();
					keepAlive.close();
				}
			}
		);

		it.skipIf(typeof globalThis.gc !== 'function')(
			'allows opting in once a dropped transaction that staged through a closed handle is collected',
			async () => {
				const path = generateDBPath();
				const keepAlive = new RocksDatabase(path).open();
				const plain = new RocksDatabase(path, plainOptions).open();
				const cached = new RocksDatabase(path, cachedOptions);
				try {
					(() => {
						const txn = new Transaction(keepAlive.store);
						plain.putSync(Buffer.from('dropped'), makeValue(1.5e12), { transaction: txn });
					})();
					plain.close();
					expect(() => cached.open()).toThrow(
						expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
					);
					const deadline = Date.now() + 5000;
					while (!cached.isOpen()) {
						globalThis.gc!();
						await delay(20);
						try {
							cached.open();
						} catch (error) {
							if (Date.now() > deadline) throw error;
						}
					}
				} finally {
					cached.close();
					plain.close();
					keepAlive.close();
				}
			}
		);

		// Waits out the pessimistic lock timeout (10s) for the failing write.
		it(
			'does not count a transaction whose only write through a closed handle failed',
			{ timeout: 30_000 },
			async () => {
				const path = generateDBPath();
				const keepAlive = new RocksDatabase(path, { pessimistic: true }).open();
				const plain = new RocksDatabase(path, { ...plainOptions, pessimistic: true }).open();
				const cached = new RocksDatabase(path, { ...cachedOptions, pessimistic: true });
				const holder = new Transaction(keepAlive.store);
				const failed = new Transaction(keepAlive.store);
				try {
					const key = Buffer.from('locked');
					plain.putSync(key, makeValue(1.5e12), { transaction: holder });
					expect(() => plain.putSync(key, makeValue(1.6e12), { transaction: failed })).toThrow();
					plain.close();
					expect(() => cached.open()).toThrow(
						expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' })
					);
					holder.abort();
					cached.open();
					expect(cached.isOpen()).toBe(true);
				} finally {
					failed.abort();
					cached.close();
					plain.close();
					keepAlive.close();
				}
			}
		);

		describe('with a commit in flight', () => {
			const fixturePath = join(__dirname, 'fixtures', 'fork-vt-optin-inflight.mts');
			function runScenario(scenario: string, commitThread?: string): void {
				const dbPath = generateDBPath();
				const env: NodeJS.ProcessEnv = {
					...process.env,
					ROCKSDB_JS_COMMIT_EXECUTE_DELAY_MS: '3000',
				};
				if (commitThread === undefined) {
					delete env.ROCKSDB_JS_COMMIT_THREAD;
				} else {
					env.ROCKSDB_JS_COMMIT_THREAD = commitThread;
				}
				try {
					const child = spawnSync(process.execPath, [fixturePath, scenario, dbPath], {
						encoding: 'utf8',
						env,
						timeout: 25000,
					});
					expect(child.error, child.stderr).toBeUndefined();
					expect(child.status, child.stderr).toBe(0);
					expect(child.stdout.trim()).toBe('ok');
				} finally {
					if (!process.env.KEEP_FILES) {
						rmSync(dbPath, { recursive: true, force: true, maxRetries: 3, retryDelay: 500 });
					}
				}
			}

			it('allows opting in while the commit is on another column family', () =>
				runScenario('unrelated-commit'));

			it.each([
				['commit threads', undefined],
				['two-lane', '2'],
			])(
				'rejects opting in while a worker’s staged commit runs through its env teardown (%s)',
				(_label, commitThread) => runScenario('worker-teardown', commitThread),
				30000
			);

			// A legacy commit finishes before env cleanup reaps its transaction, so this only covers
			// termination requested while the commit runs.
			it(
				'rejects opting in while a legacy commit runs as its worker terminates',
				() => runScenario('worker-teardown', '0'),
				30000
			);
		});
	});

	// A cold get() reads on the thread pool after its cache-tier getSync() misses. These read values
	// flushed to an SST in a column family with no block cache, so that first attempt always misses.
	describe('async (thread-pool) reads', () => {
		const version = 1.7e12;
		const coldOptions = {
			encoding: false,
			verificationTable: true,
			noBlockCache: true,
			enableStats: true,
		} as const;
		const keysRead = (db: RocksDatabase) => db.getStat('rocksdb.number.keys.read') as number;

		async function readCold(read: () => any): Promise<Buffer> {
			const result = read();
			expect(result).toBeInstanceOf(Promise);
			return result;
		}

		function expectFreshWithoutRead(db: RocksDatabase, key: Buffer): void {
			const before = keysRead(db);
			expect(db.getBinary(key, { expectedVersion: version } as any)).toBe(FRESH_VERSION_FLAG);
			expect(keysRead(db)).toBe(before);
		}

		it('a populateVersion read seeds the VT', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate');
				const value = valueWithHeader(version);
				await db.put(key, value);
				await db.flush();

				const read = await readCold(() => db.getBinary(key, { populateVersion: true } as any));
				expect(read.equals(value)).toBe(true);
				expectFreshWithoutRead(db, key);
			}));

		it('a populateVersion read through a transaction option seeds the VT', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-txn-option');
				const value = valueWithHeader(version);
				await db.put(key, value);
				await db.flush();

				const transaction = new Transaction(db.store);
				try {
					const read = await readCold(() =>
						db.getBinary(key, { transaction, populateVersion: true } as any)
					);
					expect(read.equals(value)).toBe(true);
				} finally {
					transaction.abort();
				}
				expectFreshWithoutRead(db, key);
			}));

		it('a populateVersion read on a transaction seeds the VT', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-txn');
				const value = valueWithHeader(version);
				await db.put(key, value);
				await db.flush();

				const txn = new Transaction(db.store);
				try {
					const read = await readCold(() => txn.getBinary(key, { populateVersion: true } as any));
					expect(read.equals(value)).toBe(true);
				} finally {
					txn.abort();
				}
				expectFreshWithoutRead(db, key);
			}));

		it.each([
			['transaction', 'populateVersion', 'before queueing'],
			['transaction', 'populateVersion', 'after queueing'],
			['database', 'populateVersion', 'before queueing'],
			['database', 'populateVersion', 'after queueing'],
			['transaction', 'expectedVersion', 'before queueing'],
			['transaction', 'expectedVersion', 'after queueing'],
			['database', 'expectedVersion', 'before queueing'],
			['database', 'expectedVersion', 'after queueing'],
		] as const)(
			'a %s-context read with %s abandoned %s neither answers FRESH nor seeds the VT',
			(context, option, abandonment) =>
				dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
					const key = Buffer.from(`async-abandoned-${context}-${option}`);
					const value = valueWithHeader(version);
					await db.put(key, value);
					await db.flush();

					const txn = new Transaction(db.store);
					const options = (
						option === 'populateVersion' ? { populateVersion: true } : { expectedVersion: version }
					) as any;
					try {
						if (abandonment === 'before queueing') txn.abandonWrites();
						const pending = readCold(() =>
							context === 'transaction'
								? txn.getBinary(key, options)
								: db.getBinary(key, { ...options, transaction: txn })
						);
						if (abandonment === 'after queueing') txn.abandonWrites();
						const read = await pending;
						expect(read).not.toBe(FRESH_VERSION_FLAG);
						expect(read.equals(value)).toBe(true);
						expect(db.verifyVersion(key, version)).toBe(false);
					} finally {
						txn.abort();
					}
				})
		);

		it.each(['transaction', 'database'] as const)(
			'a %s-context freshness hit becomes a cold Promise read after abandonment',
			(context) =>
				dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
					const key = Buffer.from(`abandoned-fresh-${context}`);
					const value = valueWithHeader(version);
					await db.put(key, value);
					await db.flush();
					db.populateVersion(key, version);
					const txn = new Transaction(db.store);
					const read = () =>
						context === 'transaction'
							? txn.getBinary(key, { expectedVersion: version })
							: db.getBinary(key, { transaction: txn, expectedVersion: version });
					try {
						expect(read()).toBe(FRESH_VERSION_FLAG);
						txn.abandonWrites();
						expect(await readCold(read)).toEqual(value);
					} finally {
						txn.abort();
					}
				})
		);

		it("a transactional populateVersion read on another column family seeds that family's slot", () =>
			dbRunner(
				{ dbOptions: [coldOptions, { ...coldOptions, name: 'other' }] },
				async ({ db }, { db: other }) => {
					const key = Buffer.from('async-populate-cross-cf');
					const value = valueWithHeader(version);
					await other.put(key, value);
					await other.flush();

					// The transaction belongs to db's column family; the read is issued on other's.
					const transaction = new Transaction(db.store);
					try {
						const read = await readCold(() =>
							other.getBinary(key, { transaction, populateVersion: true } as any)
						);
						expect(read.equals(value)).toBe(true);
					} finally {
						transaction.abort();
					}
					expectFreshWithoutRead(other, key);
					expect(db.verifyVersion(key, version)).toBe(false);
				}
			));

		it('does not seed while a snapshot older than the latest write is open', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-gated');
				await db.put(Buffer.from('async-populate-sentinel'), valueWithHeader(1.5e12));

				const snap = new Transaction(db.store);
				snap.getBinarySync(Buffer.from('async-populate-sentinel'));
				try {
					// Backdated, so only the sequence gate can block it.
					await db.put(key, valueWithHeader(1.0e12));
					await db.flush();
					await readCold(() => db.getBinary(key, { populateVersion: true } as any));
					expect(db.verifyVersion(key, 1.0e12)).toBe(false);
				} finally {
					snap.abort();
				}
			}));

		it('does not publish from a transactional read whose snapshot is behind', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-behind');
				await db.put(key, valueWithHeader(version));

				const txn = new Transaction(db.store);
				try {
					expect(txn.getBinarySync(key)).toBeDefined();
					await db.put(key, valueWithHeader(version + 1));
					await db.flush();

					const read = await readCold(() => txn.getBinary(key, { populateVersion: true } as any));
					expect(read.readDoubleBE(0)).toBe(version);
					expect(db.verifyVersion(key, version)).toBe(false);
					expect(db.verifyVersion(key, version + 1)).toBe(false);
				} finally {
					txn.abort();
				}
			}));

		// No snapshot is open, so only the completion's compare-and-swap against the slot value
		// observed before the read can refuse the version the read returned.
		it('does not publish a version superseded between the read and its completion', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-superseded');
				await db.put(key, valueWithHeader(version));
				await db.flush();

				const pending = db.getBinary(key, { populateVersion: true } as any);
				expect(pending).toBeInstanceOf(Promise);
				// The completion runs on this thread, so it cannot run before the write below, and the
				// worker's read has long finished by then.
				const busyUntil = Date.now() + 300;
				while (Date.now() < busyUntil) {}
				db.putSync(key, valueWithHeader(version + 1));
				expect(((await pending) as Buffer).readDoubleBE(0)).toBe(version);

				expect(db.verifyVersion(key, version)).toBe(false);
				const current = await db.getBinary(key, { expectedVersion: version } as any);
				expect(current).not.toBe(FRESH_VERSION_FLAG);
				expect((current as Buffer).readDoubleBE(0)).toBe(version + 1);
			}));

		it('does not publish a version marked not unique', () =>
			dbRunner({ dbOptions: [coldOptions] }, async ({ db }) => {
				const key = Buffer.from('async-populate-not-unique');
				await db.put(key, valueWithHeader(version, VERSION_NOT_UNIQUE_FLAG));
				await db.flush();

				await readCold(() => db.getBinary(key, { populateVersion: true } as any));
				expect(db.verifyVersion(key, version)).toBe(false);
			}));

		// Its writes never invalidate a slot, so a version published through it would outlive the next
		// write.
		it('does not publish through a column family that did not opt in', () =>
			dbRunner({ dbOptions: [{ ...coldOptions, verificationTable: false }] }, async ({ db }) => {
				const key = Buffer.from('async-populate-not-opted-in');
				await db.put(key, valueWithHeader(version));
				await db.flush();

				const transaction = new Transaction(db.store);
				try {
					await readCold(() => db.getBinary(key, { populateVersion: true } as any));
					await readCold(() =>
						db.getBinary(key, { transaction, expectedVersion: version - 1 } as any)
					);
				} finally {
					transaction.abort();
				}
				await db.put(key, valueWithHeader(version + 1));
				const native = (db as any).store.db;
				native.getSync(key, POPULATE_VERSION_FLAG, undefined, undefined);
				expect(db.verifyVersion(key, version)).toBe(false);
				expect(db.verifyVersion(key, version + 1)).toBe(false);
			}));
	});

	// The table is process-global and every in-process test above shares one already created, so
	// these run where no earlier read could have created it (test/fixtures/fork-vt-cold-populate.mts).
	describe('async reads in a fresh process', () => {
		const fixturePath = join(__dirname, 'fixtures', 'fork-vt-cold-populate.mts');
		function runScenario(scenario: string, env: Record<string, string> = {}): void {
			const dbPath = generateDBPath();
			try {
				const child = spawnSync(process.execPath, [fixturePath, scenario, dbPath], {
					encoding: 'utf8',
					env: { ...process.env, ...env },
					timeout: 25000,
				});
				expect(child.error, child.stderr).toBeUndefined();
				expect(child.status, child.stderr).toBe(0);
				expect(child.stdout.trim()).toBe('ok');
			} finally {
				if (!process.env.KEEP_FILES) {
					rmSync(dbPath, { recursive: true, force: true, maxRetries: 3, retryDelay: 500 });
				}
			}
		}

		it('a transactional populateVersion read seeds the VT when it is the first VT use', () =>
			runScenario('txn-first'));

		it('a write staged before the first VT use invalidates what a later read publishes', () =>
			runScenario('staged-write'));

		it('a write landing during a populateVersion read leaves its old version unpublished', () =>
			runScenario('delayed-read', { ROCKSDB_JS_TXN_GET_DELAY_MS: '200' }));

		it("a transactional read on another column family survives its transaction's handle closing", () =>
			runScenario('owner-close', { ROCKSDB_JS_TXN_GET_DELAY_MS: '200' }));
	});

	// Store.get() tries the block cache with getSync() before it falls back to the thread pool, so
	// the async read must not try it again. One flushed key, an empty block cache, and no VT options:
	// each block-cache lookup of the key's data block misses and counts once.
	describe('block-cache lookups per cold read', () => {
		const statsOptions = { enableStats: true } as const;

		async function lookupsForColdRead(
			db: RocksDatabase,
			read: () => any
		): Promise<{ dataMisses: number; keysRead: number }> {
			const missesBefore = db.getStat('rocksdb.block.cache.data.miss') as number;
			const keysBefore = db.getStat('rocksdb.number.keys.read') as number;
			const result = read();
			expect(result).toBeInstanceOf(Promise);
			expect(await result).toBe('value');
			return {
				dataMisses: (db.getStat('rocksdb.block.cache.data.miss') as number) - missesBefore,
				keysRead: (db.getStat('rocksdb.number.keys.read') as number) - keysBefore,
			};
		}

		it('a non-transactional read looks up the block cache twice', () =>
			dbRunner({ dbOptions: [statsOptions] }, async ({ db }) => {
				await db.put('cold', 'value');
				await db.flush();
				expect(await lookupsForColdRead(db, () => db.get('cold'))).toEqual({
					dataMisses: 2,
					keysRead: 2,
				});
			}));

		it('a read through a transaction option looks up the block cache twice', () =>
			dbRunner({ dbOptions: [statsOptions] }, async ({ db }) => {
				await db.put('cold', 'value');
				await db.flush();
				const transaction = new Transaction(db.store);
				try {
					expect(
						await lookupsForColdRead(db, () => db.get('cold', { transaction } as any))
					).toEqual({ dataMisses: 2, keysRead: 2 });
				} finally {
					transaction.abort();
				}
			}));

		it('a read on a transaction looks up the block cache twice', () =>
			dbRunner({ dbOptions: [statsOptions] }, async ({ db }) => {
				await db.put('cold', 'value');
				await db.flush();
				const txn = new Transaction(db.store);
				try {
					expect(await lookupsForColdRead(db, () => txn.get('cold'))).toEqual({
						dataMisses: 2,
						keysRead: 2,
					});
				} finally {
					txn.abort();
				}
			}));
	});
});
