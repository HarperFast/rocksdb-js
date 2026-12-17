import { backups, RocksDatabase, type RocksDatabaseOptions } from '../src/index.ts';
import { forceDirectorySyncErrorForTesting } from '../src/load-binding.ts';
import { normalizeTransactionLogOptions } from '../src/store.ts';
import { dbRunner, generateDBPath, runFixture } from './lib/util.ts';
import {
	chmodSync,
	cpSync,
	existsSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	renameSync,
	rmSync,
	symlinkSync,
	utimesSync,
	writeFileSync,
} from 'node:fs';
import { constants as osConstants } from 'node:os';
import { join } from 'node:path';
import * as tar from 'tar';
import { afterEach, describe, expect, it, vi } from 'vitest';

const HOUR = 60 * 60 * 1000;
const DAY = 24 * HOUR;
const DEFAULT_RETENTION = 3 * DAY;
const DEFAULT_MAX_SIZE = 16 * 1024 * 1024;

const tempPaths: string[] = [];

function tempPath(): string {
	const p = generateDBPath();
	tempPaths.push(p);
	return p;
}

function storePath(dbPath: string, name: string): string {
	return join(dbPath, 'transaction_logs', name);
}

function segments(dbPath: string, name: string): number[] {
	const dir = storePath(dbPath, name);
	if (!existsSync(dir)) {
		return [];
	}
	return readdirSync(dir)
		.filter((file) => file.endsWith('.txnlog'))
		.map((file) => Number.parseInt(file, 10))
		.sort((a, b) => a - b);
}

function age(dbPath: string, name: string, ms: number): void {
	const old = new Date(Date.now() - ms);
	for (const sequence of segments(dbPath, name)) {
		utimesSync(join(storePath(dbPath, name), `${sequence}.txnlog`), old, old);
	}
}

async function logOnly(db: RocksDatabase, name: string, count = 1): Promise<void> {
	const log = db.useLog(name);
	for (let i = 0; i < count; i++) {
		await db.transaction((txn) => {
			log.addEntry(Buffer.alloc(150, 1), txn.id);
		});
	}
}

async function logAndPut(db: RocksDatabase, name: string, key: string): Promise<void> {
	const log = db.useLog(name);
	await db.transaction((txn) => {
		log.addEntry(Buffer.alloc(150, 1), txn.id);
		db.putSync(key, 'value', { transaction: txn });
	});
}

function config(db: RocksDatabase, name: string) {
	return db.useLog(name).getStats().config;
}

function open(dbPath: string, options?: RocksDatabaseOptions): RocksDatabase {
	return RocksDatabase.open(dbPath, options);
}

async function withOpen<T>(
	dbPath: string,
	options: RocksDatabaseOptions | undefined,
	fn: (db: RocksDatabase) => T | Promise<T>
): Promise<T> {
	const db = open(dbPath, options);
	try {
		return await fn(db);
	} finally {
		db.close();
	}
}

describe('transactionLogOptions', () => {
	afterEach(() => {
		for (const p of tempPaths) {
			rmSync(p, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
			rmSync(`${p}.tar`, { force: true, maxRetries: 3, retryDelay: 500 });
			rmSync(`${p}.json`, { force: true, maxRetries: 3, retryDelay: 500 });
		}
		tempPaths.length = 0;
	});

	describe('a log whose transactions write nothing to the database', () => {
		for (const flush of ['flush', 'flushSync'] as const) {
			it(`is purged once past its retention after ${flush}() reports it`, () =>
				dbRunner(
					{ dbOptions: [{ transactionLogOptions: { events: { retention: '1h', maxSize: 400 } } }] },
					async ({ db, dbPath }) => {
						const log = db.useLog('events');
						await logOnly(db, 'events', 6);
						expect(segments(dbPath, 'events')).toEqual([1, 2, 3]);
						expect(log.getStats().lastFlushedPosition).toEqual({ sequence: 0, offset: 0 });

						// Nothing has reported these entries as flushed, so age alone deletes nothing.
						age(dbPath, 'events', 2 * HOUR);
						expect(db.purgeLogs()).toEqual([]);

						if (flush === 'flush') {
							await db.flush();
						} else {
							db.flushSync();
						}
						const stats = log.getStats();
						expect(stats.lastFlushedPosition).toEqual(stats.nextLogPosition);

						expect(db.purgeLogs().sort()).toEqual(
							[1, 2, 3].map((sequence) => join(storePath(dbPath, 'events'), `${sequence}.txnlog`))
						);
						expect(segments(dbPath, 'events')).toEqual([]);

						await logOnly(db, 'events');
						expect(Array.from(log.query({ start: 0 }))).toHaveLength(1);
					}
				));
		}

		it('is purged at open after a restart, by the retention recorded with it', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { events: { retention: '1h', maxSize: 400 } } },
				async (db) => {
					await logOnly(db, 'events', 6);
				}
			);
			expect(segments(dbPath, 'events')).toEqual([1, 2, 3]);
			age(dbPath, 'events', 2 * HOUR);

			// This open does not name the log, and its own retention is three days.
			await withOpen(dbPath, undefined, (db) => {
				expect(segments(dbPath, 'events')).toEqual([]);
				expect(config(db, 'events')).toMatchObject({
					retentionMs: HOUR,
					maxFileSize: 400,
					policyRecorded: true,
					retentionHold: false,
				});
			});
		});

		it('keeps what flush() reported, and nothing more, across a kill', async () => {
			const dbPath = tempPath();
			const expectedPath = `${dbPath}.json`;
			await runFixture(join(__dirname, 'fixtures', 'fork-log-only-flush-kill.mts'), dbPath, {
				args: [expectedPath],
				killsItself: true,
			});
			const { flushed, next } = JSON.parse(readFileSync(expectedPath, 'utf8'));

			const state = readFileSync(join(storePath(dbPath, 'events'), 'txn.state'));
			expect({ offset: state.readUInt32LE(0), sequence: state.readUInt32LE(4) }).toEqual(flushed);

			const before = segments(dbPath, 'events');
			expect(before).toContain(next.sequence);
			age(dbPath, 'events', 2 * HOUR);

			await withOpen(dbPath, undefined, (db) => {
				// The commit after the flush was never reported, so its segment outlives its retention.
				expect(segments(dbPath, 'events')).toEqual(
					before.filter((sequence) => sequence > flushed.sequence)
				);
				expect(Array.from(db.useLog('events').query({ start: 0 }))).toHaveLength(1);
			});
		}, 20_000);

		it('reports a commit made after a reopen', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, undefined, (db) => logOnly(db, 'events', 2));
			await withOpen(dbPath, undefined, async (db) => {
				const log = db.useLog('events');
				const reopened = log.getStats().lastFlushedPosition;
				await logOnly(db, 'events');
				await db.flush();
				const stats = log.getStats();
				expect(stats.lastFlushedPosition).toEqual(stats.nextLogPosition);
				expect(stats.lastFlushedPosition.offset).toBeGreaterThan(reopened.offset);
			});
		});
	});

	it('purges two logs with different retentions independently, at open and in purgeLogs()', async () => {
		const dbPath = tempPath();
		await withOpen(
			dbPath,
			{
				transactionLogOptions: {
					minute: { retention: '1h', maxSize: 400 },
					hour: { retention: '30d', maxSize: 400 },
				},
			},
			async (db) => {
				for (const name of ['minute', 'hour', 'plain']) {
					await logOnly(db, name, 4);
				}
			}
		);
		expect(segments(dbPath, 'minute')).toEqual([1, 2]);
		expect(segments(dbPath, 'hour')).toEqual([1, 2]);
		expect(segments(dbPath, 'plain')).toEqual([1]);

		for (const name of ['minute', 'hour', 'plain']) {
			age(dbPath, name, 2 * DAY);
		}
		await withOpen(dbPath, undefined, (db) => {
			expect(segments(dbPath, 'minute')).toEqual([]);
			expect(segments(dbPath, 'hour')).toEqual([1, 2]);
			expect(segments(dbPath, 'plain')).toEqual([1]);

			for (const name of ['hour', 'plain']) {
				age(dbPath, name, 10 * DAY);
			}
			expect(db.purgeLogs()).toEqual([join(storePath(dbPath, 'plain'), '1.txnlog')]);
			expect(segments(dbPath, 'hour')).toEqual([1, 2]);

			age(dbPath, 'hour', 31 * DAY);
			expect(db.purgeLogs()).toHaveLength(2);
			expect(segments(dbPath, 'hour')).toEqual([]);
		});
	});

	it('keeps every segment past the flushed position of a log that backs store data', () =>
		dbRunner(
			{ dbOptions: [{ transactionLogOptions: { audit: { retention: '1h', maxSize: 400 } } }] },
			async ({ db, dbPath }) => {
				const log = db.useLog('audit');
				for (let i = 0; i < 4; i++) {
					await logAndPut(db, 'audit', `flushed-${i}`);
				}
				db.flushSync();
				const flushed = log.getStats().lastFlushedPosition;
				expect(flushed).toEqual({ sequence: 2, offset: log.getStats().nextLogPosition.offset });
				for (let i = 0; i < 4; i++) {
					await logAndPut(db, 'audit', `unflushed-${i}`);
				}
				expect(segments(dbPath, 'audit')).toEqual([1, 2, 3, 4]);

				age(dbPath, 'audit', 2 * HOUR);
				expect(db.purgeLogs().sort()).toEqual(
					[1, 2].map((sequence) => join(storePath(dbPath, 'audit'), `${sequence}.txnlog`))
				);
				expect(segments(dbPath, 'audit')).toEqual([3, 4]);
				expect(log.getStats().lastFlushedPosition).toEqual(flushed);
			}
		));

	it('never reports a put that is still in the memtable', () =>
		dbRunner(
			{
				dbOptions: [{ transactionLogOptions: { tier: { retention: '1h', maxSize: 400 } } }],
			},
			async ({ db, dbPath }) => {
				const dictionary = open(dbPath, { name: 'dictionary' });
				try {
					const log = db.useLog('tier');
					// A log entry and a put into another column family, then entries alone.
					await db.transaction((txn) => {
						log.addEntry(Buffer.alloc(150, 1), txn.id);
						dictionary.putSync('term', 1, { transaction: txn });
					});
					await logOnly(db, 'tier', 5);
					expect(segments(dbPath, 'tier')).toEqual([1, 2, 3]);

					// No flush ran: the put is replayable only from the log, so nothing is purgeable.
					age(dbPath, 'tier', 2 * HOUR);
					expect(log.getStats().lastFlushedPosition).toEqual({ sequence: 0, offset: 0 });
					expect(db.purgeLogs()).toEqual([]);

					// The flush writes the put's memtable before the position is recorded.
					await db.flush();
					expect(log.getStats().lastFlushedPosition).toEqual(log.getStats().nextLogPosition);
					expect(db.purgeLogs()).toHaveLength(3);
				} finally {
					dictionary.close();
				}
			}
		));

	it('writes a put in another column family to a table file before it reports the position', async () => {
		const dbPath = tempPath();
		await runFixture(join(__dirname, 'fixtures', 'fork-flush-other-family-kill.mts'), dbPath, {
			killsItself: true,
		});
		// Written without the WAL and never closed: only the flush can have kept the put.
		const state = readFileSync(join(storePath(dbPath, 'tier'), 'txn.state'));
		expect(state.readUInt32LE(4)).toBe(3);
		await withOpen(dbPath, { name: 'dictionary' }, (dictionary) => {
			expect(dictionary.getSync('term')).toBe(1);
		});
	}, 20_000);

	it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
		'creates no log directory whose name it cannot sync into the directory above',
		async () => {
			const dbPath = tempPath();
			const parent = tempPath();
			mkdirSync(parent);
			const transactionLogsPath = join(parent, 'logs');
			await withOpen(dbPath, { transactionLogsPath }, async (db) => {
				// Entries can be created in the directory, and it cannot be opened to sync them.
				chmodSync(parent, 0o300);
				try {
					expect(() => db.useLog('tier').getStats()).toThrow(/could not be created durably/);
				} finally {
					chmodSync(parent, 0o755);
				}
				expect(existsSync(transactionLogsPath)).toBe(false);

				await logOnly(db, 'tier');
				expect(readdirSync(join(transactionLogsPath, 'tier'))).toContain('1.txnlog');
			});
		}
	);

	it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
		'does not count a log root it did not create, in a directory it may not open, as a failed sync',
		async () => {
			const dbPath = tempPath();
			const parent = tempPath();
			const transactionLogsPath = join(parent, 'logs');
			mkdirSync(transactionLogsPath, { recursive: true });
			chmodSync(parent, 0o300);
			try {
				for (const _pass of ['created', 'loaded']) {
					await withOpen(dbPath, { transactionLogsPath }, async (db) => {
						await logOnly(db, 'tier');
						db.flushSync();
						const stats = db.useLog('tier').getStats();
						expect(stats.lastFlushedPosition).toEqual(stats.nextLogPosition);
					});
				}
			} finally {
				chmodSync(parent, 0o755);
			}
		}
	);

	describe('retention values', () => {
		it('honors a retention above 49.7 days at both scopes', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{
					transactionLogRetention: '365d',
					transactionLogOptions: { decade: { retention: '3650d' } },
				},
				async (db) => {
					await logOnly(db, 'decade');
					await logOnly(db, 'plain');
					expect(config(db, 'decade').retentionMs).toBe(3650 * DAY);
					expect(config(db, 'plain').retentionMs).toBe(365 * DAY);
					expect(config(db, 'plain').policyRecorded).toBe(false);
				}
			);
		});

		it('rejects a database-level retention that is not a usable number of milliseconds', () => {
			for (const retention of [
				-1,
				Number.NaN,
				Number.POSITIVE_INFINITY,
				Number.MAX_SAFE_INTEGER * 4,
			]) {
				const dbPath = tempPath();
				expect(() => open(dbPath, { transactionLogRetention: retention })).toThrow(
					/transactionLogRetention must be a non-negative number|Invalid duration|not a duration/
				);
				// Nothing was opened, so nothing is left registered for the path.
				open(dbPath).close();
			}
		});
	});

	describe('validation', () => {
		it('reads only the settings an entry itself names', () => {
			const inherited = Object.create({ retention: '1h' });
			inherited.maxSize = 1024;
			expect(normalizeTransactionLogOptions({ tier: inherited })).toEqual([
				{ name: 'tier', maxSize: 1024 },
			]);

			Object.defineProperty(Object.prototype, 'retention', {
				configurable: true,
				enumerable: false,
				value: '1h',
			});
			try {
				expect(normalizeTransactionLogOptions({ tier: { maxSize: 1024 } })).toEqual([
					{ name: 'tier', maxSize: 1024 },
				]);
			} finally {
				delete (Object.prototype as { retention?: unknown }).retention;
			}
		});

		it('rejects malformed entries before anything opens', () => {
			const bad: [unknown, RegExp][] = [
				[[], /keyed by transaction log name/],
				['events', /keyed by transaction log name/],
				[new Map(), /keyed by transaction log name/],
				[{ events: 5 }, /must be an object/],
				[{ events: [] }, /must be an object/],
				[{ events: {} }, /must set retention, maxSize or maxAgeThreshold/],
				[{ events: { retention: undefined } }, /must set retention, maxSize or maxAgeThreshold/],
				[{ events: { retentionMs: 5 } }, /unknown setting "retentionMs"/],
				[{ events: { retention: 0 } }, /positive whole number of milliseconds/],
				[{ events: { retention: '0ms' } }, /positive whole number of milliseconds/],
				[{ events: { retention: -5 } }, /positive whole number of milliseconds/],
				[{ events: { retention: 1.5 } }, /positive whole number of milliseconds/],
				[{ events: { retention: Number.NaN } }, /positive whole number of milliseconds/],
				[
					{ events: { retention: Number.POSITIVE_INFINITY } },
					/positive whole number of milliseconds/,
				],
				[{ events: { retention: 'soon' } }, /retention is not a duration: "soon"/],
				[{ events: { retention: true } }, /duration string or a number/],
				[{ events: { maxSize: 0 } }, /maxSize must be an integer from/],
				[{ events: { maxSize: 1 } }, /maxSize must be an integer from/],
				[{ events: { maxSize: 2 ** 32 } }, /maxSize must be an integer from/],
				[{ events: { maxSize: 1.5 } }, /maxSize must be an integer from/],
				[{ events: { maxSize: '4096' } }, /maxSize must be an integer from/],
				[{ events: { maxAgeThreshold: 1.1 } }, /between 0\.0 and 1\.0/],
				[{ events: { maxAgeThreshold: -0.1 } }, /between 0\.0 and 1\.0/],
				[{ events: { maxAgeThreshold: Number.NaN } }, /between 0\.0 and 1\.0/],
			];
			for (const [option, message] of bad) {
				expect(
					() => normalizeTransactionLogOptions(option as never),
					JSON.stringify(option)
				).toThrow(message);
			}
			for (const maxSize of [1, 2 ** 32]) {
				expect(() => normalizeTransactionLogOptions({ events: { maxSize } })).toThrow(RangeError);
			}
			// A field the entry only inherits is not one it names: it would replace the recorded value.
			const inherited = Object.create(
				{ retention: '1h' },
				{
					maxSize: { value: 4096, enumerable: true },
				}
			);
			expect(normalizeTransactionLogOptions({ tier: inherited })).toEqual([
				{ name: 'tier', maxSize: 4096 },
			]);
			expect(normalizeTransactionLogOptions(undefined)).toBeUndefined();
			expect(normalizeTransactionLogOptions({ events: undefined })).toBeUndefined();
			expect(
				normalizeTransactionLogOptions({ a: null, b: { retention: '2d', maxAgeThreshold: 0 } })
			).toEqual([
				{ name: 'a', clear: true },
				{ name: 'b', retentionMs: 2 * DAY, maxAgeThreshold: 0 },
			]);
		});

		it('rejects a log name with an embedded NUL, which no directory can carry', () => {
			const dbPath = tempPath();
			expect(() =>
				open(dbPath, { transactionLogOptions: { 'tier\u0000suffix': { retention: '1h' } } })
			).toThrow(/is not a transaction log name: it contains a NUL character/);
			expect(existsSync(dbPath)).toBe(false);
		});

		it('rejects an entry the native layer cannot apply, and opens nothing', () => {
			const cases: [RocksDatabaseOptions, RegExp][] = [
				[
					{ transactionLogOptions: { '.hidden': { retention: '1h' } } },
					/not a transaction log name/,
				],
				[{ transactionLogOptions: { 'a/b': { retention: '1h' } } }, /not a transaction log name/],
				[{ transactionLogOptions: { events: { maxSize: 4 } } }, /maxSize must be an integer from/],
				[
					{ transactionLogOptions: { events: { maxSize: 2 ** 32 } } },
					/maxSize must be an integer from/,
				],
				// The database's default threshold of 0.75 leaves a quarter of 2 ms to rotate in.
				[{ transactionLogOptions: { events: { retention: 2 } } }, /less than 1 ms/],
				// Nothing is recorded and the database's retention is off, so the size names no retention.
				[
					{ transactionLogRetention: '0ms', transactionLogOptions: { events: { maxSize: 4096 } } },
					/must set retention/,
				],
			];
			for (const [options, message] of cases) {
				const dbPath = tempPath();
				expect(() => open(dbPath, options), JSON.stringify(options)).toThrow(message);
				// A failed open leaves nothing registered, so the path opens cleanly afterwards.
				open(dbPath).close();
				expect(existsSync(storePath(dbPath, 'events'))).toBe(false);
			}
		});

		it('rejects a native entry list with a hole, which would read through its prototype', () =>
			dbRunner({ skipOpen: true }, ({ db, dbPath }) => {
				const sparse: unknown[] = Array.from({ length: 1 });
				delete sparse[0];
				Object.setPrototypeOf(
					sparse,
					Object.assign(Object.create(Array.prototype), { 0: { name: 'tier', clear: true } })
				);
				expect(() => (db as any).store.db.open(dbPath, { transactionLogPolicies: sparse })).toThrow(
					/transactionLogOptions could not be read/
				);
			}));
	});

	describe('across restarts', () => {
		it('changes only the fields a later entry names, and keeps a log the option leaves out', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d', maxSize: 4096 } } },
				async (db) => {
					await logOnly(db, 'tier');
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						maxFileSize: 4096,
						maxAgeThreshold: 0.75,
						policyRecorded: true,
					});
				}
			);

			await withOpen(
				dbPath,
				{
					transactionLogRetention: '1h',
					transactionLogMaxAgeThreshold: 0.5,
					transactionLogOptions: { tier: { maxSize: 8192 } },
				},
				(db) => {
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						maxFileSize: 8192,
						maxAgeThreshold: 0.75,
						policyRecorded: true,
					});
				}
			);

			await withOpen(
				dbPath,
				{ transactionLogRetention: '1h', transactionLogMaxSize: 1024 },
				(db) => {
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						maxFileSize: 8192,
						maxAgeThreshold: 0.75,
					});
				}
			);
		});

		it('clears a recorded policy with null', async () => {
			const dbPath = tempPath();
			const record = join(storePath(dbPath, 'tier'), 'txn.policy');
			await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } }, (db) =>
				logOnly(db, 'tier')
			);
			expect(existsSync(record)).toBe(true);

			await withOpen(dbPath, { transactionLogOptions: { tier: null } }, (db) => {
				expect(existsSync(record)).toBe(false);
				expect(config(db, 'tier')).toMatchObject({
					retentionMs: DEFAULT_RETENTION,
					maxFileSize: DEFAULT_MAX_SIZE,
					policyRecorded: false,
				});
			});
			// Clearing what is not recorded, or a log that does not exist, is not an error.
			await withOpen(dbPath, { transactionLogOptions: { tier: null, absent: null } }, (db) => {
				expect(db.listLogs()).toEqual(['tier']);
			});
		});

		it('protects a recorded log from an open with a shorter database retention', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { year: { retention: '365d' } } },
				async (db) => {
					await logOnly(db, 'year');
					await logOnly(db, 'plain');
				}
			);
			age(dbPath, 'year', 2 * DAY);
			age(dbPath, 'plain', 2 * DAY);

			await withOpen(dbPath, { transactionLogRetention: '1h' }, () => {
				expect(segments(dbPath, 'year')).toEqual([1]);
				expect(segments(dbPath, 'plain')).toEqual([]);
			});
		});

		it('provisions a log that already exists on the cold open that names it', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, undefined, (db) => logOnly(db, 'old'));
			age(dbPath, 'old', 2 * HOUR);

			await withOpen(dbPath, { transactionLogOptions: { old: { retention: '1h' } } }, (db) => {
				expect(segments(dbPath, 'old')).toEqual([]);
				expect(config(db, 'old')).toMatchObject({ retentionMs: HOUR, policyRecorded: true });
			});
		});

		it('refuses an entry that opens an existing log directory under another spelling', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, undefined, (db) => logOnly(db, 'tier'));
			if (!existsSync(storePath(dbPath, 'TIER'))) {
				// A case-sensitive volume: the two spellings are two logs.
				return;
			}
			age(dbPath, 'tier', 10 * DAY);
			expect(() =>
				open(dbPath, { transactionLogOptions: { TIER: { retention: '365d' } } })
			).toThrow(/under a different spelling/);
			expect(segments(dbPath, 'tier')).toEqual([1]);
		});

		it('refuses the first use of a second entry that differs from another only by case', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d' }, TIER: { retention: '1h' } } },
				async (db) => {
					await logOnly(db, 'tier');
					if (!existsSync(storePath(dbPath, 'TIER'))) {
						// A case-sensitive volume: the two spellings are two logs.
						return;
					}
					expect(() => db.useLog('TIER').getStats()).toThrow(/under a different spelling/);
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						policyRecorded: true,
					});
				}
			);
		});

		it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
			'changes no record when one of several cannot be written',
			async () => {
				const dbPath = tempPath();
				const year = { retention: '365d' };
				await withOpen(dbPath, { transactionLogOptions: { a: year, b: year } }, async (db) => {
					await logOnly(db, 'a');
					await logOnly(db, 'b');
				});
				for (const blocked of ['a', 'b']) {
					const other = blocked === 'a' ? 'b' : 'a';
					chmodSync(storePath(dbPath, blocked), 0o555);
					try {
						expect(() =>
							open(dbPath, {
								transactionLogOptions: { a: { retention: '1h' }, b: { retention: '1h' } },
							})
						).toThrow(/could not be written/);
					} finally {
						chmodSync(storePath(dbPath, blocked), 0o755);
					}
					expect(readdirSync(storePath(dbPath, other)).filter((f) => f.includes('.tmp-'))).toEqual(
						[]
					);
					await withOpen(dbPath, undefined, (db) => {
						expect(config(db, 'a').retentionMs).toBe(365 * DAY);
						expect(config(db, 'b').retentionMs).toBe(365 * DAY);
					});
				}
			}
		);

		it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
			'records nothing for an open log when a discovered log cannot be staged',
			async () => {
				const dbPath = tempPath();
				const writer = open(dbPath);
				let reader: RocksDatabase | undefined;
				try {
					await logOnly(writer, 'resident');
					// The reader keeps the writer's stores loaded after the writer closes.
					reader = open(dbPath, { readOnly: true });
				} finally {
					writer.close();
				}
				mkdirSync(storePath(dbPath, 'blocked'), { mode: 0o555 });
				try {
					expect(() =>
						open(dbPath, {
							transactionLogOptions: {
								resident: { retention: '3d' },
								blocked: { retention: '90d' },
							},
						})
					).toThrow(/could not be written/);
					expect(existsSync(join(storePath(dbPath, 'resident'), 'txn.policy'))).toBe(false);

					chmodSync(storePath(dbPath, 'blocked'), 0o755);
					await withOpen(
						dbPath,
						{ transactionLogOptions: { resident: { retention: '3d' } } },
						(db) => {
							expect(config(db, 'resident')).toMatchObject({
								retentionMs: DEFAULT_RETENTION,
								policyRecorded: true,
							});
						}
					);
				} finally {
					chmodSync(storePath(dbPath, 'blocked'), 0o755);
					reader.close();
				}
			}
		);

		it.skipIf(process.platform === 'win32')(
			'refuses an entry for a log whose directory is listed under two names',
			async () => {
				const dbPath = tempPath();
				await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } }, (db) =>
					logOnly(db, 'tier')
				);
				symlinkSync(storePath(dbPath, 'tier'), storePath(dbPath, 'alias'), 'dir');
				age(dbPath, 'tier', 10 * DAY);
				for (const name of ['tier', 'alias']) {
					expect(() =>
						open(dbPath, { transactionLogOptions: { [name]: { retention: '1h' } } })
					).toThrow(/listed twice/);
				}
				expect(segments(dbPath, 'tier')).toEqual([1]);

				// The same at first use, for a link that appears after the entry was admitted.
				rmSync(storePath(dbPath, 'alias'));
				await withOpen(dbPath, { transactionLogOptions: { alias: { retention: '1h' } } }, (db) => {
					symlinkSync(storePath(dbPath, 'tier'), storePath(dbPath, 'alias'), 'dir');
					expect(() => db.useLog('alias').getStats()).toThrow(/shares its directory/);
					expect(config(db, 'tier').retentionMs).toBe(365 * DAY);
				});
			}
		);

		it.skipIf(process.platform === 'win32')(
			'syncs the directory of a record a failed open left in place before the retry succeeds',
			async () => {
				const dbPath = tempPath();
				await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } }, (db) =>
					logOnly(db, 'tier')
				);
				await withOpen(dbPath, { transactionLogOptions: { gone: { retention: '365d' } } }, (db) =>
					logOnly(db, 'gone')
				);
				const changed = { transactionLogOptions: { tier: { retention: '30d' } } };
				const cleared = { transactionLogOptions: { gone: null } };
				forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
				try {
					expect(() => open(dbPath, changed)).toThrow(/its directory could not be synced/);
					expect(() => open(dbPath, changed)).toThrow(/could not be confirmed/);
					expect(() => open(dbPath, cleared)).toThrow(
						/was removed but its directory could not be synced/
					);
					expect(existsSync(join(storePath(dbPath, 'gone'), 'txn.policy'))).toBe(false);
					expect(() => open(dbPath, cleared)).toThrow(/could not be confirmed/);
				} finally {
					forceDirectorySyncErrorForTesting(0);
				}
				await withOpen(
					dbPath,
					{ transactionLogOptions: { ...changed.transactionLogOptions, gone: null } },
					(db) => {
						expect(config(db, 'tier')).toMatchObject({
							retentionMs: 30 * DAY,
							policyRecorded: true,
						});
						expect(config(db, 'gone')).toMatchObject({
							retentionMs: DEFAULT_RETENTION,
							policyRecorded: false,
						});
					}
				);
			}
		);

		it.skipIf(process.platform === 'win32')(
			'syncs the directory for a handle that names a log an open without the entry loaded',
			() =>
				dbRunner(
					{
						skipOpen: true,
						dbOptions: [{}, { transactionLogOptions: { tier: { retention: '30d' }, gone: null } }],
					},
					async ({ db, dbPath }, { db: second }) => {
						await withOpen(
							dbPath,
							{
								transactionLogOptions: { tier: { retention: '365d' }, gone: { retention: '365d' } },
							},
							async (first) => {
								await logOnly(first, 'tier');
								await logOnly(first, 'gone');
							}
						);
						forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
						try {
							expect(() =>
								open(dbPath, { transactionLogOptions: { tier: { retention: '30d' } } })
							).toThrow(/its directory could not be synced/);
							expect(() => open(dbPath, { transactionLogOptions: { gone: null } })).toThrow(
								/was removed but its directory could not be synced/
							);
							forceDirectorySyncErrorForTesting(0);
							db.open();
							forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
							expect(config(db, 'tier')).toMatchObject({
								retentionMs: 30 * DAY,
								policyRecorded: true,
							});
							expect(config(db, 'gone').policyRecorded).toBe(false);
							expect(() => second.open()).toThrow(/could not be confirmed/);
						} finally {
							forceDirectorySyncErrorForTesting(0);
						}
						second.open();
						// Settled: a third handle with the same entries needs no sync.
						forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
						try {
							open(dbPath, {
								transactionLogOptions: { tier: { retention: '30d' }, gone: null },
							}).close();
						} finally {
							forceDirectorySyncErrorForTesting(0);
						}
					}
				)
		);

		it('keeps no entry from a cold open that discovery refused', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, undefined, (db) => logOnly(db, 'bad'));
			// A directory where the record goes: unreadable, and a replacement cannot be published.
			mkdirSync(join(storePath(dbPath, 'bad'), 'txn.policy'));
			const parked = `${dbPath}-parked`;
			tempPaths.push(parked);
			renameSync(join(dbPath, 'transaction_logs'), parked);
			const reader = open(dbPath, { readOnly: true });
			try {
				renameSync(parked, join(dbPath, 'transaction_logs'));
				expect(() =>
					open(dbPath, {
						transactionLogOptions: {
							bad: { retention: '30d', maxSize: DEFAULT_MAX_SIZE, maxAgeThreshold: 0.75 },
							later: { retention: '90d' },
						},
					})
				).toThrow(/could not be written/);
				await withOpen(
					dbPath,
					{ transactionLogOptions: { later: { retention: '1h' } } },
					async (db) => {
						await logOnly(db, 'later');
						expect(config(db, 'later')).toMatchObject({ retentionMs: HOUR, policyRecorded: true });
					}
				);
			} finally {
				reader.close();
			}
		});

		it("returns a cleared log to the clearing writer's database options after a reader registered first", async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d', maxSize: 400 } } },
				(db) => logOnly(db, 'tier', 4)
			);
			// Past the reader's three days and inside the writer's thirty.
			age(dbPath, 'tier', 10 * DAY);
			const parked = `${dbPath}-parked`;
			tempPaths.push(parked);
			renameSync(join(dbPath, 'transaction_logs'), parked);
			const reader = open(dbPath, { readOnly: true });
			try {
				renameSync(parked, join(dbPath, 'transaction_logs'));
				await withOpen(
					dbPath,
					{ transactionLogRetention: '30d', transactionLogOptions: { tier: null } },
					(db) => {
						expect(existsSync(join(storePath(dbPath, 'tier'), 'txn.policy'))).toBe(false);
						expect(segments(dbPath, 'tier')).toEqual([1, 2]);
						expect(config(db, 'tier')).toMatchObject({
							retentionMs: 30 * DAY,
							policyRecorded: false,
							retentionHold: false,
						});
					}
				);
			} finally {
				reader.close();
			}
		});

		it('deletes nothing by age from a log whose record a writer with retention off clears, after a reader registered first', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d', maxSize: 400 } } },
				(db) => logOnly(db, 'tier', 4)
			);
			age(dbPath, 'tier', 10 * DAY);
			const parked = `${dbPath}-parked`;
			tempPaths.push(parked);
			renameSync(join(dbPath, 'transaction_logs'), parked);
			const reader = open(dbPath, { readOnly: true });
			try {
				renameSync(parked, join(dbPath, 'transaction_logs'));
				await withOpen(
					dbPath,
					{ transactionLogRetention: '0ms', transactionLogOptions: { tier: null } },
					(db) => {
						expect(segments(dbPath, 'tier')).toEqual([1, 2]);
						expect(config(db, 'tier')).toMatchObject({ retentionMs: 0, policyRecorded: false });
						expect(db.purgeLogs()).toEqual([]);
					}
				);
			} finally {
				reader.close();
			}
		});

		it('holds a recorded log for a writer whose retention is off after a reader registered first', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '1h', maxSize: 400 } } },
				(db) => logOnly(db, 'tier', 4)
			);
			age(dbPath, 'tier', 2 * HOUR);
			// The reader registers the database with its own (default) retention and loads no logs.
			const parked = `${dbPath}-parked`;
			tempPaths.push(parked);
			renameSync(join(dbPath, 'transaction_logs'), parked);
			const reader = open(dbPath, { readOnly: true });
			try {
				renameSync(parked, join(dbPath, 'transaction_logs'));
				await withOpen(dbPath, { transactionLogRetention: '0ms' }, (db) => {
					expect(segments(dbPath, 'tier')).toEqual([1, 2]);
					expect(config(db, 'tier')).toMatchObject({ retentionMs: HOUR, retentionHold: true });
				});
			} finally {
				reader.close();
			}
		});

		it('validates and otherwise ignores the option on a read-only open', async () => {
			const dbPath = tempPath();
			const record = join(storePath(dbPath, 'tier'), 'txn.policy');
			await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } }, (db) =>
				logOnly(db, 'tier')
			);
			const recorded = readFileSync(record);

			await withOpen(
				dbPath,
				{ readOnly: true, transactionLogOptions: { tier: { retention: '1h' }, other: null } },
				(db) => {
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						policyRecorded: true,
					});
				}
			);
			expect(readFileSync(record)).toEqual(recorded);
			expect(() =>
				open(dbPath, { readOnly: true, transactionLogOptions: { tier: { retention: 0 } } })
			).toThrow(/positive whole number/);
		});
	});

	describe('a second open in the same process', () => {
		it('accepts an entry equal to what the log runs with, and records it if nothing was', () =>
			dbRunner(
				{
					skipOpen: true,
					dbOptions: [
						{ transactionLogOptions: { tier: { retention: '30d', maxSize: 4096 } } },
						{
							transactionLogOptions: {
								tier: { retention: '30d' },
								plain: { retention: '3d', maxSize: DEFAULT_MAX_SIZE },
							},
						},
					],
				},
				async ({ db, dbPath }, { db: second }) => {
					db.open();
					await logOnly(db, 'tier');
					await logOnly(db, 'plain');
					expect(config(db, 'plain').policyRecorded).toBe(false);

					second.open();
					expect(config(second, 'tier')).toMatchObject({
						retentionMs: 30 * DAY,
						maxFileSize: 4096,
					});
					expect(config(db, 'plain')).toMatchObject({
						retentionMs: DEFAULT_RETENTION,
						policyRecorded: true,
					});
					expect(existsSync(join(storePath(dbPath, 'plain'), 'txn.policy'))).toBe(true);
				}
			));

		it.skipIf(process.platform === 'win32')(
			'records nothing for an open log whose directory is listed under a second name',
			() =>
				dbRunner(
					{
						skipOpen: true,
						dbOptions: [{}, { transactionLogOptions: { tier: { retention: '3d' } } }],
					},
					async ({ db, dbPath }, { db: second }) => {
						db.open();
						await logOnly(db, 'tier');
						symlinkSync(storePath(dbPath, 'tier'), storePath(dbPath, 'alias'), 'dir');
						try {
							expect(() => second.open()).toThrow(/shares its directory/);
							expect(config(db, 'tier').policyRecorded).toBe(false);
							expect(existsSync(join(storePath(dbPath, 'tier'), 'txn.policy'))).toBe(false);
						} finally {
							rmSync(storePath(dbPath, 'alias'));
						}
					}
				)
		);

		it.skipIf(process.platform === 'win32')(
			'records an open log again when an earlier open could not sync its record',
			() =>
				dbRunner(
					{
						skipOpen: true,
						dbOptions: [{}, { transactionLogOptions: { tier: { retention: '3d' } } }],
					},
					async ({ db, dbPath }, { db: second }) => {
						db.open();
						await logOnly(db, 'tier');
						forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
						try {
							expect(() => second.open()).toThrow(/its directory could not be synced/);
							expect(existsSync(join(storePath(dbPath, 'tier'), 'txn.policy'))).toBe(true);
							expect(() => second.open()).toThrow(/its directory could not be synced/);
						} finally {
							forceDirectorySyncErrorForTesting(0);
						}
						second.open();
						expect(config(second, 'tier')).toMatchObject({
							retentionMs: DEFAULT_RETENTION,
							policyRecorded: true,
						});
					}
				)
		);

		it.skipIf(process.platform === 'win32')(
			'does not count a confirmed absence for a record whose publish then fails',
			() =>
				dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
					db.open();
					await logOnly(db, 'tier');
					open(dbPath, { transactionLogOptions: { tier: null } }).close();
					const recorded = { transactionLogOptions: { tier: { retention: '3d' } } };
					forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
					try {
						expect(() => open(dbPath, recorded)).toThrow(/its directory could not be synced/);
						expect(config(db, 'tier').policyRecorded).toBe(true);
						expect(() => open(dbPath, recorded)).toThrow(/could not be confirmed/);
					} finally {
						forceDirectorySyncErrorForTesting(0);
					}
					open(dbPath, recorded).close();
				})
		);

		it.skipIf(process.platform === 'win32')(
			'confirms a null for a log a reader kept loaded, on the cold open that gives it',
			async () => {
				const dbPath = tempPath();
				await withOpen(dbPath, { transactionLogOptions: { gone: { retention: '365d' } } }, (db) =>
					logOnly(db, 'gone')
				);
				const cleared = { transactionLogOptions: { gone: null } };
				let reader: RocksDatabase | undefined;
				try {
					forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
					expect(() => open(dbPath, cleared)).toThrow(/was removed but its directory/);
					forceDirectorySyncErrorForTesting(0);
					const writer = open(dbPath);
					try {
						reader = open(dbPath, { readOnly: true });
					} finally {
						writer.close();
					}
					forceDirectorySyncErrorForTesting(osConstants.errno.EIO);
					expect(() => open(dbPath, cleared)).toThrow(/could not be confirmed/);
					forceDirectorySyncErrorForTesting(0);
					open(dbPath, cleared).close();
				} finally {
					forceDirectorySyncErrorForTesting(0);
					reader?.close();
				}
			}
		);

		it('refuses an entry for a log that a secondary loaded read-only', () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				await logAndPut(db, 'tier', 'key');
				// Appears while the writer is open, so only the secondary's discovery loads it.
				cpSync(storePath(dbPath, 'tier'), storePath(dbPath, 'late'), { recursive: true });
				const secondaryPath = `${dbPath}.secondary`;
				tempPaths.push(secondaryPath);
				const secondary = open(dbPath, { secondaryPath });
				try {
					expect(() =>
						open(dbPath, { transactionLogOptions: { late: { retention: '365d' } } })
					).toThrow(/is open read-only in this process/);
					expect(existsSync(join(storePath(dbPath, 'late'), 'txn.policy'))).toBe(false);
				} finally {
					secondary.close();
				}
			}));

		it('holds a log that a secondary loaded read-only while a writer entry for it waits', async () => {
			const dbPath = tempPath();
			const secondaryPath = `${dbPath}.secondary`;
			tempPaths.push(secondaryPath);
			// Kept while the log is absent: no load has applied it.
			const db = open(dbPath, {
				transactionLogMaxSize: 400,
				transactionLogOptions: { late: { retention: '365d' } },
			});
			let secondary: RocksDatabase | undefined;
			try {
				await logOnly(db, 'tier', 4);
				db.flushSync();
				cpSync(storePath(dbPath, 'tier'), storePath(dbPath, 'late'), { recursive: true });
				age(dbPath, 'late', 30 * DAY);
				expect(segments(dbPath, 'late')).toEqual([1, 2]);
				secondary = open(dbPath, { secondaryPath });
				expect(db.purgeLogs({ name: 'late' })).toEqual([]);
				expect(segments(dbPath, 'late')).toEqual([1, 2]);
			} finally {
				secondary?.close();
				db.close();
			}
		});

		it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
			'refuses an entry for a log whose directory cannot be inspected',
			() =>
				dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
					db.open();
					await logOnly(db, 'tier');
					const kept = open(dbPath, { transactionLogOptions: { kept: null } });
					const root = join(dbPath, 'transaction_logs');
					chmodSync(root, 0o000);
					try {
						// A null or a whole entry would otherwise pass over a record it could not see.
						for (const entry of [null, { retention: '7d', maxSize: 4096, maxAgeThreshold: 0.5 }]) {
							expect(() => open(dbPath, { transactionLogOptions: { other: entry } })).toThrow(
								/could not be inspected/
							);
						}
						expect(() => open(dbPath, { transactionLogOptions: { kept: null } })).toThrow(
							/could not be inspected/
						);
					} finally {
						chmodSync(root, 0o700);
						kept.close();
					}
					open(dbPath, { transactionLogOptions: { other: null } }).close();
				})
		);

		it('refuses the option on a database opened with an empty transactionLogsPath', () => {
			const dbPath = tempPath();
			expect(() =>
				open(dbPath, {
					transactionLogsPath: '',
					transactionLogOptions: { events: { retention: '365d' } },
				})
			).toThrow(/empty transactionLogsPath/);
			open(dbPath, { transactionLogsPath: '' }).close();
		});

		it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
			'refuses to record an open log when the log root cannot be listed for a second name',
			() =>
				dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
					db.open();
					await logOnly(db, 'tier');
					const root = join(dbPath, 'transaction_logs');
					chmodSync(root, 0o300);
					try {
						expect(() =>
							open(dbPath, { transactionLogOptions: { tier: { retention: '3d' } } })
						).toThrow(/could not be listed/);
					} finally {
						chmodSync(root, 0o755);
					}
					expect(existsSync(join(storePath(dbPath, 'tier'), 'txn.policy'))).toBe(false);
					expect(config(db, 'tier').policyRecorded).toBe(false);
				})
		);

		it('refuses to change or clear the policy of a log that is already open', () =>
			dbRunner(
				{
					skipOpen: true,
					dbOptions: [{ transactionLogOptions: { tier: { retention: '30d', maxSize: 4096 } } }],
				},
				async ({ db, dbPath }) => {
					db.open();
					await logOnly(db, 'tier');
					await logOnly(db, 'plain');

					const refused: [RocksDatabaseOptions['transactionLogOptions'], RegExp][] = [
						[{ tier: { retention: '1h' } }, /cannot change it now/],
						[{ tier: { maxSize: 8192 } }, /cannot change it now/],
						[{ tier: { maxAgeThreshold: 0.5 } }, /cannot change it now/],
						[{ tier: null }, /cannot clear it now/],
						[{ plain: { retention: '1h' } }, /cannot change it now/],
					];
					for (const [transactionLogOptions, message] of refused) {
						expect(
							() => open(dbPath, { transactionLogOptions }),
							JSON.stringify(transactionLogOptions)
						).toThrow(message);
					}
					expect(config(db, 'tier')).toMatchObject({ retentionMs: 30 * DAY, maxFileSize: 4096 });
					expect(config(db, 'plain').policyRecorded).toBe(false);
					open(dbPath, { transactionLogOptions: { plain: null } }).close();
				}
			));

		it('keeps an entry it recorded for an open log, for a log recreated under the same open', () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				await logOnly(db, 'plain');
				const second = open(dbPath, {
					transactionLogOptions: { plain: { retention: '3d', maxSize: DEFAULT_MAX_SIZE } },
				});
				try {
					expect(config(db, 'plain').policyRecorded).toBe(true);
					db.purgeLogs({ name: 'plain', destroy: true });
					expect(existsSync(storePath(dbPath, 'plain'))).toBe(false);
					await logOnly(db, 'plain');
					expect(config(db, 'plain')).toMatchObject({
						retentionMs: DEFAULT_RETENTION,
						policyRecorded: true,
					});
				} finally {
					second.close();
				}
			}));

		it("keeps an entry equal to an open log's record, for a log recreated under the same open", async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '30d' } } }, (db) =>
				logOnly(db, 'tier')
			);
			await withOpen(dbPath, undefined, async (db) => {
				expect(config(db, 'tier')).toMatchObject({ retentionMs: 30 * DAY, policyRecorded: true });
				const second = open(dbPath, { transactionLogOptions: { tier: { retention: '30d' } } });
				try {
					db.purgeLogs({ name: 'tier', destroy: true });
					expect(existsSync(storePath(dbPath, 'tier'))).toBe(false);
					await logOnly(db, 'tier');
					expect(config(db, 'tier')).toMatchObject({ retentionMs: 30 * DAY, policyRecorded: true });
				} finally {
					second.close();
				}
			});
		});

		it('keeps the fuller entry when a later open names only some of the same settings', () =>
			dbRunner(
				{ dbOptions: [{ transactionLogOptions: { tier: { retention: '365d', maxSize: 4096 } } }] },
				async ({ db, dbPath }) => {
					await logOnly(db, 'tier');
					const second = open(dbPath, { transactionLogOptions: { tier: { maxSize: 4096 } } });
					try {
						db.purgeLogs({ name: 'tier', destroy: true });
						await logOnly(db, 'tier');
						expect(config(db, 'tier')).toMatchObject({
							retentionMs: 365 * DAY,
							maxFileSize: 4096,
							policyRecorded: true,
						});
					} finally {
						second.close();
					}
				}
			));

		it('joins the settings two opens give one log, for a log recreated under them', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d', maxSize: 4096 } } },
				(db) => logOnly(db, 'tier')
			);
			await withOpen(dbPath, { transactionLogOptions: { tier: { maxSize: 4096 } } }, async (db) => {
				const second = open(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } });
				try {
					db.purgeLogs({ name: 'tier', destroy: true });
					// Either entry again is still fine for the log while it does not exist.
					open(dbPath, { transactionLogOptions: { tier: { maxSize: 4096 } } }).close();
					expect(() =>
						open(dbPath, { transactionLogOptions: { tier: { retention: '1h' } } })
					).toThrow(/differs from the entry an earlier open/);
					await logOnly(db, 'tier');
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						maxFileSize: 4096,
						policyRecorded: true,
					});
				} finally {
					second.close();
				}
			});
		});

		it('lets an entry that records an open log replace an earlier request to clear it', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, undefined, (db) => logOnly(db, 'tier'));
			await withOpen(dbPath, { transactionLogOptions: { tier: null } }, async (db) => {
				const second = open(dbPath, { transactionLogOptions: { tier: { retention: '3d' } } });
				try {
					expect(config(db, 'tier').policyRecorded).toBe(true);
					db.purgeLogs({ name: 'tier', destroy: true });
					await logOnly(db, 'tier');
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: DEFAULT_RETENTION,
						policyRecorded: true,
					});
					open(dbPath, { transactionLogOptions: { tier: { retention: '3d' } } }).close();
				} finally {
					second.close();
				}
			});
		});

		it('keeps no entry from an open refused by a record it could not write', () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				await logOnly(db, 'plain');
				// A directory where the record goes makes the write fail after the entries were checked.
				mkdirSync(join(storePath(dbPath, 'plain'), 'txn.policy'));
				expect(() =>
					open(dbPath, {
						transactionLogOptions: { plain: { retention: '3d' }, later: { retention: '90d' } },
					})
				).toThrow();
				rmSync(join(storePath(dbPath, 'plain'), 'txn.policy'), { recursive: true });

				const second = open(dbPath, { transactionLogOptions: { later: { retention: '1h' } } });
				try {
					await logOnly(db, 'later');
					expect(config(db, 'later')).toMatchObject({ retentionMs: HOUR, policyRecorded: true });
				} finally {
					second.close();
				}
			}));

		it('creates no column family for an open whose entry is refused', () =>
			dbRunner(
				{ dbOptions: [{ transactionLogOptions: { tier: { retention: '30d' } } }] },
				async ({ db, dbPath }) => {
					await logOnly(db, 'tier');
					expect(() =>
						open(dbPath, { name: 'fresh', transactionLogOptions: { tier: { retention: '1h' } } })
					).toThrow(/cannot change it now/);
					expect(db.columns).not.toContain('fresh');
				}
			));

		it('keeps an entry for a log nobody has created until its first use', () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				const second = open(dbPath, { transactionLogOptions: { later: { retention: '90d' } } });
				try {
					expect(db.listLogs()).toEqual([]);
					// The same entry again is fine; a different one for the still-absent log is not.
					open(dbPath, { transactionLogOptions: { later: { retention: '90d' } } }).close();
					expect(() =>
						open(dbPath, { transactionLogOptions: { later: { retention: '1h' } } })
					).toThrow(/differs from the entry an earlier open/);

					// Created through the handle that never named it.
					await logOnly(db, 'later');
					expect(config(db, 'later')).toMatchObject({
						retentionMs: 90 * DAY,
						policyRecorded: true,
					});
				} finally {
					second.close();
				}
			}));

		it.each([
			['first', ['0ms', '7d']],
			['second', ['7d', '0ms']],
		])('holds a log two opens name when the %s has retention off', (_which, retentions) =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				const handles = retentions.map((transactionLogRetention) =>
					open(dbPath, {
						transactionLogRetention,
						transactionLogOptions: { later: { retention: '30d' } },
					})
				);
				try {
					await logOnly(db, 'later');
					expect(config(db, 'later')).toMatchObject({
						retentionMs: 30 * DAY,
						policyRecorded: true,
						retentionHold: true,
					});
				} finally {
					for (const handle of handles) {
						handle.close();
					}
				}
			})
		);

		it("fills what an entry leaves out from its own open's database options, not the first handle's", () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				await logOnly(db, 'resident');
				const second = open(dbPath, {
					transactionLogRetention: '30d',
					transactionLogOptions: { later: { maxSize: 4096 } },
				});
				try {
					await logOnly(second, 'later');
					expect(config(second, 'later')).toMatchObject({
						retentionMs: 30 * DAY,
						maxFileSize: 4096,
						policyRecorded: true,
					});

					// A log that already runs with the first handle's three days is not recorded as if
					// this open's thirty were in force, and not recorded with the three it never asked for.
					expect(() =>
						open(dbPath, {
							transactionLogRetention: '30d',
							transactionLogOptions: { resident: { maxSize: DEFAULT_MAX_SIZE } },
						})
					).toThrow(
						/leaves out a setting that this open's transactionLogRetention sets differently/
					);
					expect(config(db, 'resident').policyRecorded).toBe(false);
					open(dbPath, {
						transactionLogRetention: '30d',
						transactionLogOptions: {
							resident: { retention: '3d', maxSize: DEFAULT_MAX_SIZE, maxAgeThreshold: 0.75 },
						},
					}).close();
					expect(config(db, 'resident')).toMatchObject({
						retentionMs: DEFAULT_RETENTION,
						policyRecorded: true,
					});

					open(dbPath, {
						transactionLogRetention: '30d',
						transactionLogOptions: { absent: { maxSize: 4096 } },
					}).close();
					expect(() =>
						open(dbPath, { transactionLogOptions: { absent: { maxSize: 4096 } } })
					).toThrow(/leaves out a setting the two opens' database options set differently/);
				} finally {
					second.close();
				}
			}));

		it("refuses a null for an open log with no record when its open's database options differ", () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				await logOnly(db, 'resident');
				for (const transactionLogRetention of ['0ms', '30d']) {
					expect(
						() =>
							open(dbPath, { transactionLogRetention, transactionLogOptions: { resident: null } }),
						transactionLogRetention
					).toThrow(/would return it to this open's transactionLogRetention, which differs/);
				}
				expect(config(db, 'resident')).toMatchObject({
					retentionMs: DEFAULT_RETENTION,
					policyRecorded: false,
				});
				open(dbPath, { transactionLogOptions: { resident: null } }).close();
			}));

		it('checks a repeated entry against a record that appeared since the entry was kept', () =>
			dbRunner({ skipOpen: true }, async ({ db, dbPath }) => {
				db.open();
				const options = { transactionLogOptions: { later: { maxSize: 4096 } } };
				const second = open(dbPath, options);
				try {
					// A directory where the record goes: unreadable, which a partial entry cannot replace.
					mkdirSync(join(storePath(dbPath, 'later'), 'txn.policy'), { recursive: true });
					expect(() => open(dbPath, options)).toThrow(/names only some settings/);
				} finally {
					second.close();
				}
			}));
	});

	describe("an opener with transactionLogRetention: '0ms'", () => {
		async function recordedHourLog(dbPath: string): Promise<void> {
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '1h', maxSize: 400 } } },
				(db) => logOnly(db, 'tier', 4)
			);
			age(dbPath, 'tier', 2 * HOUR);
		}

		it('writes to a log with no record, which has no retention window to rotate by', async () => {
			const dbPath = tempPath();
			await withOpen(dbPath, { transactionLogRetention: '0ms' }, async (db) => {
				await logOnly(db, 'plain', 3);
				expect(segments(dbPath, 'plain')).toEqual([1]);
			});
		});

		it('deletes nothing by age, at open or in purgeLogs(), and still honors an explicit cutoff', async () => {
			const dbPath = tempPath();
			await recordedHourLog(dbPath);

			await withOpen(dbPath, { transactionLogRetention: '0ms' }, async (db) => {
				expect(segments(dbPath, 'tier')).toEqual([1, 2]);
				expect(config(db, 'tier')).toMatchObject({
					retentionMs: HOUR,
					maxFileSize: 400,
					policyRecorded: true,
					retentionHold: true,
				});
				expect(db.purgeLogs()).toEqual([]);

				// The recorded size still cuts its segments.
				await logOnly(db, 'tier', 2);
				expect(segments(dbPath, 'tier')).toEqual([1, 2, 3]);

				expect(db.purgeLogs({ name: 'tier', before: Date.now() - HOUR })).toHaveLength(2);
			});
		});

		it('suppresses its own purgeLogs() when another handle loaded the logs', async () => {
			const dbPath = tempPath();
			await recordedHourLog(dbPath);
			// Reopened with a long database retention so this open purges nothing by itself.
			const first = open(dbPath, { transactionLogOptions: { tier: { retention: '30d' } } });
			const off = open(dbPath, { transactionLogRetention: '0ms' });
			try {
				age(dbPath, 'tier', 31 * DAY);
				expect(off.purgeLogs()).toEqual([]);
				expect(segments(dbPath, 'tier')).toEqual([1, 2]);
				expect(first.purgeLogs()).toHaveLength(2);
			} finally {
				off.close();
				first.close();
			}
		});

		it('holds the logs it loaded for a later handle too', async () => {
			const dbPath = tempPath();
			await recordedHourLog(dbPath);
			const off = open(dbPath, { transactionLogRetention: '0ms' });
			const second = open(dbPath);
			try {
				expect(second.purgeLogs()).toEqual([]);
				expect(off.purgeLogs()).toEqual([]);
				expect(segments(dbPath, 'tier')).toEqual([1, 2]);
			} finally {
				second.close();
				off.close();
			}
			// A cold open with retention on applies the record again.
			await withOpen(dbPath, undefined, () => {
				expect(segments(dbPath, 'tier')).toEqual([]);
			});
		});
	});

	describe('a recorded policy that cannot be read', () => {
		async function damagedRecord(dbPath: string): Promise<string> {
			const record = join(storePath(dbPath, 'tier'), 'txn.policy');
			await withOpen(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } }, (db) =>
				logOnly(db, 'tier')
			);
			writeFileSync(record, 'damaged');
			age(dbPath, 'tier', 30 * DAY);
			return record;
		}

		it('holds retention and warns, rather than fall back to the database retention', async () => {
			const dbPath = tempPath();
			await damagedRecord(dbPath);
			const warnings: string[] = [];
			const onWarning = (message: string) => {
				if (message.includes('txn.policy')) warnings.push(message);
			};
			RocksDatabase.on('log.warn', onWarning);
			try {
				await withOpen(dbPath, undefined, (db) => {
					expect(segments(dbPath, 'tier')).toEqual([1]);
					expect(config(db, 'tier')).toMatchObject({ policyRecorded: false, retentionHold: true });
					expect(db.purgeLogs()).toEqual([]);
				});
				await vi.waitFor(() => expect(warnings).toHaveLength(1));
			} finally {
				RocksDatabase.off('log.warn', onWarning);
			}
			expect(warnings[0]).toMatch(/automatic retention for log "tier" is on hold/);
		});

		it('is replaced only by an entry that names every setting, or cleared by null', async () => {
			const dbPath = tempPath();
			const record = await damagedRecord(dbPath);

			expect(() =>
				open(dbPath, { transactionLogOptions: { tier: { retention: '365d' } } })
			).toThrow(/cannot be read/);
			expect(segments(dbPath, 'tier')).toEqual([1]);

			await withOpen(
				dbPath,
				{
					transactionLogOptions: {
						tier: { retention: '365d', maxSize: 4096, maxAgeThreshold: 0.5 },
					},
				},
				(db) => {
					expect(segments(dbPath, 'tier')).toEqual([1]);
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						maxFileSize: 4096,
						maxAgeThreshold: 0.5,
						policyRecorded: true,
						retentionHold: false,
					});
				}
			);

			writeFileSync(record, 'damaged again');
			await withOpen(dbPath, { transactionLogOptions: { tier: null } }, () => {
				expect(existsSync(record)).toBe(false);
				// Cleared, so the database's three days apply to the thirty-day-old segment.
				expect(segments(dbPath, 'tier')).toEqual([]);
			});
		});
	});

	describe('backups', () => {
		async function sourceWithPolicies(dbPath: string): Promise<RocksDatabase> {
			const db = open(dbPath, {
				transactionLogOptions: {
					year: { retention: '365d', maxSize: 4096 },
					empty: { retention: '90d' },
				},
			});
			await logOnly(db, 'year', 2);
			// A log with a policy and no segment left still carries its policy.
			await logOnly(db, 'empty');
			await db.flush();
			db.purgeLogs({ name: 'empty', before: Date.now() + HOUR });
			expect(segments(dbPath, 'empty')).toEqual([]);
			return db;
		}

		function expectRestoredPolicies(restored: RocksDatabase): void {
			expect(config(restored, 'year')).toMatchObject({
				retentionMs: 365 * DAY,
				maxFileSize: 4096,
				policyRecorded: true,
			});
			expect(config(restored, 'empty')).toMatchObject({
				retentionMs: 90 * DAY,
				policyRecorded: true,
			});
		}

		it('carry each log policy through a directory backup and restore', async () => {
			const dbPath = tempPath();
			const db = await sourceWithPolicies(dbPath);
			const backupDir = tempPath();
			const restoreDir = tempPath();
			try {
				await db.backup(backupDir, { transactionLogs: true });
			} finally {
				db.close();
			}
			await backups.restore(backupDir, restoreDir);
			await withOpen(restoreDir, { transactionLogRetention: '1h' }, expectRestoredPolicies);
		});

		it('carry each log policy through a stream backup', async () => {
			const dbPath = tempPath();
			const db = await sourceWithPolicies(dbPath);
			const chunks: Buffer[] = [];
			try {
				await db.backup(
					new WritableStream<Uint8Array>({
						write(chunk) {
							chunks.push(Buffer.from(chunk));
						},
					}),
					{ transactionLogs: true }
				);
			} finally {
				db.close();
			}
			const restoreDir = tempPath();
			const tarPath = `${restoreDir}.tar`;
			writeFileSync(tarPath, Buffer.concat(chunks));
			mkdirSync(restoreDir, { recursive: true });
			tar.extractSync({ file: tarPath, cwd: restoreDir });
			await withOpen(restoreDir, { transactionLogRetention: '1h' }, expectRestoredPolicies);
		});
	});

	describe('purgeLogs({ destroy: true })', () => {
		it('removes the recorded policy with the log', async () => {
			const dbPath = tempPath();
			await withOpen(
				dbPath,
				{ transactionLogOptions: { tier: { retention: '365d' } } },
				async (db) => {
					await logOnly(db, 'tier');
					db.purgeLogs({ name: 'tier', destroy: true });
					expect(existsSync(storePath(dbPath, 'tier'))).toBe(false);
				}
			);
			await withOpen(dbPath, undefined, async (db) => {
				await logOnly(db, 'tier');
				expect(config(db, 'tier')).toMatchObject({
					retentionMs: DEFAULT_RETENTION,
					policyRecorded: false,
				});
			});
		});

		it('gives a log recreated under the same open its entry again', () =>
			dbRunner(
				{ dbOptions: [{ transactionLogOptions: { tier: { retention: '365d' } } }] },
				async ({ db, dbPath }) => {
					await logOnly(db, 'tier');
					db.purgeLogs({ name: 'tier', destroy: true });
					expect(existsSync(storePath(dbPath, 'tier'))).toBe(false);

					await logOnly(db, 'tier');
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						policyRecorded: true,
					});
				}
			));

		it('keeps the policy of a log a transaction is still bound to', () =>
			dbRunner(
				{ dbOptions: [{ transactionLogOptions: { tier: { retention: '365d' } } }] },
				async ({ db, dbPath }) => {
					const log = db.useLog('tier');
					await logOnly(db, 'tier');
					let destroyed = false;
					await db.transaction((txn) => {
						log.addEntry(Buffer.alloc(150, 1), txn.id);
						db.purgeLogs({ name: 'tier', destroy: true });
						destroyed = true;
					});
					expect(destroyed).toBe(true);
					expect(existsSync(join(storePath(dbPath, 'tier'), 'txn.policy'))).toBe(true);
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						policyRecorded: true,
					});

					db.close();
					db.open();
					expect(config(db, 'tier')).toMatchObject({
						retentionMs: 365 * DAY,
						policyRecorded: true,
					});
				}
			));
	});
});
