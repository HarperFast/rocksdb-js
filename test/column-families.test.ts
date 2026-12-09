import {
	type CompressionAlgorithm,
	RocksDatabase,
	Store,
	getRegistryStatus,
	supportedCompression,
} from '../src/index.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { chmodSync, existsSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { basename, join } from 'node:path';
import { describe, expect, it } from 'vitest';

describe('Column Families', () => {
	it('should open multiple column families', () =>
		dbRunner({ dbOptions: [{}, { name: 'foo' }] }, async ({ db }, { db: db2 }) => {
			await db.put('foo', 'bar');
			await db2.put('foo', 'bar2');
			expect(db.get('foo')).toBe('bar');
			expect(db2.get('foo')).toBe('bar2');
			expect(db.name).toBe('default');
			expect(db2.name).toBe('foo');
			expect(db.columns).toEqual(['default', 'foo']);
			expect(db2.columns).toEqual(['default', 'foo']);
		}));

	it('should reuse same instance for same column family', () =>
		dbRunner({ dbOptions: [{ name: 'foo' }, { name: 'foo' }] }, async ({ db }, { db: db2 }) => {
			await db.put('foo', 'bar');
			expect(db.get('foo')).toBe('bar');
			expect(db2.get('foo')).toBe('bar');
			expect(db.name).toBe('foo');
			expect(db2.name).toBe('foo');
			expect(db.columns).toEqual(['default', 'foo']);
			expect(db2.columns).toEqual(['default', 'foo']);
		}));

	it('should get column families', () =>
		dbRunner({ skipOpen: true, dbOptions: [{}, { name: 'foo' }] }, async ({ db }, { db: db2 }) => {
			db.open();
			expect(db.columns).toEqual(['default']);
			db2.open();
			expect(db.columns).toEqual(['default', 'foo']);
			expect(db2.columns).toEqual(['default', 'foo']);
		}));
});

describe('Creating column families together (createColumnFamilies)', () => {
	const optionsFileNumber = (dbPath: string) =>
		Math.max(
			...readdirSync(dbPath)
				.filter((file) => /^OPTIONS-\d+$/.test(file))
				.map((file) => Number(file.slice('OPTIONS-'.length)))
		);

	const newestOptionsFile = (dbPath: string) =>
		readFileSync(
			join(dbPath, `OPTIONS-${String(optionsFileNumber(dbPath)).padStart(6, '0')}`),
			'utf8'
		);

	const sorted = (names: string[]) => [...names].sort();

	it('should create the listed families with the one the first open creates', () =>
		dbRunner(
			{ dbOptions: [{ name: 't/', createColumnFamilies: ['t/a', 't/b'] }] },
			async ({ db }) => {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a', 't/b']);
			}
		));

	it('should create the listed families with one a later open creates', () =>
		dbRunner(
			{
				dbOptions: [
					{},
					{ name: 't/', createColumnFamilies: ['t/a', 't/b', 't/a', 't/', 'default'] },
				],
			},
			async ({ db }, { db: table, dbPath }) => {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a', 't/b']);
				const index = RocksDatabase.open(dbPath, { name: 't/a' });
				try {
					await table.put('k', 'table');
					await index.put('k', 'index');
					expect(table.get('k')).toBe('table');
					expect(index.get('k')).toBe('index');
				} finally {
					index.close();
				}
			}
		));

	it('should write the OPTIONS file once for the whole list', () => {
		const dbPath = generateDBPath();
		const opened = [RocksDatabase.open(dbPath)];
		try {
			let before = optionsFileNumber(dbPath);
			opened.push(RocksDatabase.open(dbPath, { name: 'one' }));
			const oneFamily = optionsFileNumber(dbPath) - before;
			before = optionsFileNumber(dbPath);
			opened.push(
				RocksDatabase.open(dbPath, {
					name: 't/',
					createColumnFamilies: ['t/a', 't/b', 't/c', 't/d'],
				})
			);
			expect(optionsFileNumber(dbPath) - before).toBe(oneFamily);
		} finally {
			for (const handle of opened.reverse()) {
				handle.close();
			}
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it.skipIf(!supportedCompression.includes('lz4'))(
		"should create the listed families with this open's compression",
		() =>
			dbRunner(
				{ dbOptions: [{}, { name: 't/', compression: 'none', createColumnFamilies: ['t/a'] }] },
				async (_, { dbPath }) => {
					const listed = RocksDatabase.open(dbPath, { name: 't/a' });
					const plain = RocksDatabase.open(dbPath, { name: 'plain' });
					try {
						expect(listed.compression).toEqual({ algorithm: 'none' });
						expect(plain.compression).not.toEqual({ algorithm: 'none' });
					} finally {
						plain.close();
						listed.close();
					}
				}
			)
	);

	it('should create the missing listed families when the named family exists', () =>
		dbRunner(
			{
				dbOptions: [
					{ name: 't/', createColumnFamilies: ['t/a'] },
					{ name: 't/', createColumnFamilies: ['t/a', 't/b'] },
				],
			},
			async (_, { db: later }) => {
				expect(sorted(later.columns)).toEqual(['default', 't/', 't/a', 't/b']);
			}
		));

	it('should create the listed families with a new database', () =>
		dbRunner({ dbOptions: [{ createColumnFamilies: ['t/a', 't/b'] }] }, async ({ db }) => {
			expect(sorted(db.columns)).toEqual(['default', 't/a', 't/b']);
		}));

	it('should not recreate a dropped family when the handle reopens', async () => {
		const dbPath = generateDBPath();
		try {
			const db = RocksDatabase.open(dbPath, { name: 't/', createColumnFamilies: ['t/a'] });
			try {
				const index = RocksDatabase.open(dbPath, { name: 't/a' });
				try {
					await index.drop();
				} finally {
					index.close();
				}
			} finally {
				db.close();
			}
			db.open();
			try {
				expect(sorted(db.columns)).toEqual(['default', 't/']);
			} finally {
				db.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should refuse to create a listed family in read-only mode', () => {
		const dbPath = generateDBPath();
		try {
			RocksDatabase.open(dbPath, { name: 't/' }).close();
			expect(() =>
				RocksDatabase.open(dbPath, { name: 't/', readOnly: true, createColumnFamilies: ['t/a'] })
			).toThrow('Column family "t/a" not found: cannot create column family in read-only mode');
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should create nothing when the open is refused for a verificationTable conflict', () => {
		const dbPath = generateDBPath();
		const participant = RocksDatabase.open(dbPath, { name: 't/', verificationTable: true });
		try {
			expect(() =>
				RocksDatabase.open(dbPath, {
					name: 't/',
					verificationTable: false,
					createColumnFamilies: ['t/a'],
				})
			).toThrow(expect.objectContaining({ code: 'ERR_VERIFICATION_TABLE_CONFLICT' }));
			expect(sorted(participant.columns)).toEqual(['default', 't/']);
		} finally {
			participant.close();
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should create the listed families in a pessimistic database', () =>
		dbRunner(
			{
				dbOptions: [
					{ pessimistic: true },
					{ name: 't/', pessimistic: true, createColumnFamilies: ['t/a', 't/b'] },
				],
			},
			async ({ db }, { dbPath }) => {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a', 't/b']);
				const index = RocksDatabase.open(dbPath, { name: 't/b', pessimistic: true });
				try {
					await index.transaction(async (txn) => {
						txn.putSync('k', 'index');
					});
					expect(index.get('k')).toBe('index');
				} finally {
					index.close();
				}
			}
		));

	it('should keep the created families across a reopen', () => {
		const dbPath = generateDBPath();
		try {
			const db = RocksDatabase.open(dbPath, { name: 't/', createColumnFamilies: ['t/a'] });
			db.close();
			const reopened = RocksDatabase.open(dbPath);
			try {
				expect(sorted(reopened.columns)).toEqual(['default', 't/', 't/a']);
			} finally {
				reopened.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should not pass the list on to a view', async () => {
		const dbPath = generateDBPath();
		try {
			const db = RocksDatabase.open(dbPath, { name: 't/', createColumnFamilies: ['t/z'] });
			try {
				const listed = RocksDatabase.open(dbPath, { name: 't/z' });
				try {
					await listed.drop();
				} finally {
					listed.close();
				}
				const view = db.use('v');
				try {
					expect(sorted(db.columns)).toEqual(['default', 't/', 'v']);
				} finally {
					view.close();
				}
			} finally {
				db.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should read the list by index and stop at its first invalid name', () => {
		const dbPath = generateDBPath();
		try {
			const listed = ['t/a'];
			Object.defineProperty(listed, Symbol.iterator, {
				value: function* () {
					yield 't/z';
				},
			});
			const db = RocksDatabase.open(dbPath, { name: 't/', createColumnFamilies: listed });
			try {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a']);
			} finally {
				db.close();
			}

			let readPastInvalid = false;
			const invalid: string[] = [''];
			Object.defineProperty(invalid, 1, {
				enumerable: true,
				get() {
					readPastInvalid = true;
					return 't/b';
				},
			});
			const rejected = new RocksDatabase(dbPath, { name: 't/', createColumnFamilies: invalid });
			expect(readPastInvalid).toBe(false);
			expect(() => rejected.open()).toThrow(
				'createColumnFamilies must be an array of non-empty column family names'
			);
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should read the list length once, as the native open does', () => {
		const dbPath = generateDBPath();
		try {
			const growing: string[] = [];
			Object.defineProperty(growing, 0, {
				enumerable: true,
				get() {
					growing.push('t/b');
					return 't/a';
				},
			});
			const db = RocksDatabase.open(dbPath, { name: 't/', createColumnFamilies: growing });
			try {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a']);
			} finally {
				db.close();
			}

			const shrinking: string[] = ['t/a', 't/b'];
			Object.defineProperty(shrinking, 0, {
				enumerable: true,
				get() {
					shrinking.length = 1;
					return 't/a';
				},
			});
			const rejected = new RocksDatabase(dbPath, { name: 't/', createColumnFamilies: shrinking });
			try {
				expect(() => rejected.open()).toThrow(
					'createColumnFamilies must be an array of non-empty column family names'
				);
			} finally {
				rejected.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should read an accessor-backed list option once, and an inherited one', () => {
		const dbPath = generateDBPath();
		try {
			let reads = 0;
			const options = { name: 't/' };
			Object.defineProperty(options, 'createColumnFamilies', {
				enumerable: true,
				get() {
					reads++;
					return ['t/a'];
				},
			});
			const db = RocksDatabase.open(dbPath, options);
			try {
				expect(sorted(db.columns)).toEqual(['default', 't/', 't/a']);
				expect(reads).toBe(1);
			} finally {
				db.close();
			}
			const inherited = RocksDatabase.open(
				dbPath,
				Object.create({ name: 't/', createColumnFamilies: ['t/b'] })
			);
			try {
				expect(sorted(inherited.columns)).toEqual(['default', 't/', 't/a', 't/b']);
			} finally {
				inherited.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
		}
	});

	it('should refuse an open of the same handle from an option getter', () => {
		const dbPath = generateDBPath();
		const otherPath = generateDBPath();
		try {
			const db = new RocksDatabase(dbPath, { name: 't/' });
			let nestedError: unknown;
			const listed: string[] = [];
			Object.defineProperty(listed, 0, {
				enumerable: true,
				get() {
					try {
						db.store.db.open(otherPath, {});
					} catch (error) {
						nestedError = error;
					}
					return 't/a';
				},
			});
			// The native handle directly: the Store copies the list before the getter could run.
			db.store.db.open(dbPath, { name: 't/', createColumnFamilies: listed });
			try {
				expect(String(nestedError)).toContain(
					'Cannot open the database while it is already opening'
				);
				expect(existsSync(otherPath)).toBe(false);
			} finally {
				db.store.db.close();
			}
			const reopened = RocksDatabase.open(dbPath, { name: 't/' });
			try {
				expect(sorted(reopened.columns)).toEqual(['default', 't/', 't/a']);
			} finally {
				reopened.close();
			}
		} finally {
			rmSync(dbPath, { force: true, recursive: true });
			rmSync(otherPath, { force: true, recursive: true });
		}
	});

	// With the directory read-only, a create appends to the MANIFEST file it already holds open,
	// committing the family, and then cannot add the OPTIONS file. Root ignores the mode.
	const readOnlyDirectoryFaults = process.platform !== 'win32' && process.getuid?.() !== 0;
	const expectOpenToFail = (dbPath: string, options: object, message: RegExp) =>
		expect(() => RocksDatabase.open(dbPath, options).close()).toThrow(message);
	// registryStatus() returns columnFamilies as an object keyed by name.
	const registeredFamilies = (dbPath: string) =>
		Object.keys(
			getRegistryStatus().find((entry) => entry.path.endsWith(basename(dbPath)))?.columnFamilies ??
				{}
		);
	const expectReopenedCompression = (
		dbPath: string,
		options: { name: string; pessimistic?: boolean },
		algorithm: string
	) => {
		// With one codec the reopen alone cannot tell a saved file from a fallback.
		expect(newestOptionsFile(dbPath)).toContain(`[CFOptions "${options.name}"]`);
		const reopened = RocksDatabase.open(dbPath, options);
		try {
			expect(reopened.compression.algorithm).toBe(algorithm);
		} finally {
			reopened.close();
		}
	};
	const failBatchCreate = (
		db: RocksDatabase,
		dbPath: string,
		pessimistic: boolean,
		whileReadOnly?: () => void
	) => {
		// A cold reopen tells a saved codec from the base only when the build has another.
		const compression = (supportedCompression.find(
			(algorithm) => algorithm !== db.compression.algorithm
		) ?? db.compression.algorithm) as CompressionAlgorithm;
		const batch = { name: 't/', compression, createColumnFamilies: ['t/a'], pessimistic };
		chmodSync(dbPath, 0o555);
		try {
			expectOpenToFail(dbPath, batch, /IO error/);
			whileReadOnly?.();
		} finally {
			chmodSync(dbPath, 0o755);
		}
		return batch;
	};

	it.skipIf(!readOnlyDirectoryFaults)(
		'should save the OPTIONS file before an open after a failed create succeeds',
		() => {
			const dbPath = generateDBPath();
			try {
				const db = RocksDatabase.open(dbPath);
				let batch: ReturnType<typeof failBatchCreate>;
				try {
					batch = failBatchCreate(db, dbPath, false, () =>
						expectOpenToFail(
							dbPath,
							{ name: 't/a' },
							/was not saved after a failed column family create/
						)
					);
					expect(registeredFamilies(dbPath)).toEqual(expect.arrayContaining(['t/', 't/a']));
					// The retry creates nothing, so only the save before it can write OPTIONS; the last
					// handle's close below would save it too.
					const before = optionsFileNumber(dbPath);
					RocksDatabase.open(dbPath, batch).close();
					expect(optionsFileNumber(dbPath)).toBeGreaterThan(before);
				} finally {
					db.close();
				}
				expectReopenedCompression(dbPath, { name: 't/a' }, batch.compression);
			} finally {
				rmSync(dbPath, { force: true, recursive: true });
			}
		}
	);

	for (const pessimistic of [false, true]) {
		it.skipIf(!readOnlyDirectoryFaults)(
			`should save the OPTIONS file a failed create left unsaved when the database closes (pessimistic: ${pessimistic})`,
			() => {
				const dbPath = generateDBPath();
				try {
					const db = RocksDatabase.open(dbPath, { pessimistic });
					let batch: ReturnType<typeof failBatchCreate>;
					try {
						batch = failBatchCreate(db, dbPath, pessimistic);
					} finally {
						db.close();
					}
					expectReopenedCompression(dbPath, { name: 't/', pessimistic }, batch.compression);
				} finally {
					rmSync(dbPath, { force: true, recursive: true });
				}
			}
		);
	}

	it.skipIf(!readOnlyDirectoryFaults)(
		'should name a family a failed create committed without a handle',
		() => {
			const dbPath = generateDBPath();
			try {
				const db = RocksDatabase.open(dbPath, { pessimistic: true });
				try {
					const unopened =
						/column family "t\/" exists but is not open, and opens once every handle/;
					chmodSync(dbPath, 0o555);
					try {
						expectOpenToFail(dbPath, { name: 't/', pessimistic: true }, unopened);
					} finally {
						chmodSync(dbPath, 0o755);
					}
					expectOpenToFail(dbPath, { name: 't/', pessimistic: true }, unopened);
				} finally {
					db.close();
				}
				RocksDatabase.open(dbPath, { name: 't/', pessimistic: true }).close();
			} finally {
				rmSync(dbPath, { force: true, recursive: true });
			}
		}
	);

	it('should reject a list that is not of non-empty names', () =>
		dbRunner(
			{
				skipOpen: true,
				dbOptions: [
					// @ts-expect-error - intentionally invalid
					{ name: 't/', createColumnFamilies: 't/a' },
					// @ts-expect-error - intentionally invalid
					{ name: 't/', createColumnFamilies: ['t/a', 1] },
					{ name: 't/', createColumnFamilies: [''] },
				],
			},
			async ({ db }, { db: db2 }, { db: db3 }) => {
				expect(() => db.open()).toThrow(
					'createColumnFamilies must be an array of column family names'
				);
				expect(() => db2.open()).toThrow(
					'createColumnFamilies must be an array of non-empty column family names'
				);
				expect(() => db3.open()).toThrow(
					'createColumnFamilies must be an array of non-empty column family names'
				);
			}
		));
});

describe('Column Family Views (use)', () => {
	it('should bind a view to a column family with isolated data', () =>
		dbRunner(async ({ db }) => {
			const events = db.use('events');
			expect(events).toBeInstanceOf(RocksDatabase);
			expect(events.name).toBe('events');
			expect(db.name).toBe('default');

			await db.put('k', 'default-value');
			await events.put('k', 'events-value');

			// Same key, different column families -> different values.
			expect(db.get('k')).toBe('default-value');
			expect(events.get('k')).toBe('events-value');

			// The view auto-created the column family.
			expect(db.columns).toEqual(['default', 'events']);
			events.close();
		}));

	it('should cache views by name', () =>
		dbRunner(async ({ db }) => {
			const a = db.use('events');
			const b = db.use('events');
			expect(a).toBe(b);
			a.close();
		}));

	it('should return this for the database own column family', () =>
		dbRunner(async ({ db }) => {
			expect(db.use('default')).toBe(db);
			// The own-name shortcut ignores options rather than forking a handle.
			expect(db.use('default', { compression: 'zstd' })).toBe(db);
		}));

	it('should return this for a non-default bound column family', () =>
		dbRunner({ dbOptions: [{ name: 'foo' }] }, async ({ db }) => {
			expect(db.name).toBe('foo');
			expect(db.use('foo')).toBe(db);
		}));

	it('should open this when use() names the own column family on an unopened db', () =>
		dbRunner({ skipOpen: true }, async ({ db }) => {
			expect(db.isOpen()).toBe(false);
			const self = db.use('default');
			expect(self).toBe(db);
			expect(db.isOpen()).toBe(true); // shortcut honored the create-and-open contract
			await db.put('k', 'v');
			expect(db.get('k')).toBe('v');
		}));

	it('should preserve a custom Store subclass for views', () => {
		class TaggedStore extends Store {
			tag = 'custom';
		}
		const path = generateDBPath();
		const db = new RocksDatabase(new TaggedStore(path)).open();
		try {
			const events = db.use('events');
			// The view's store is the same subclass, not the base Store.
			expect(events.store).toBeInstanceOf(TaggedStore);
			expect((events.store as TaggedStore).tag).toBe('custom');
			events.close();
		} finally {
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should derive the bound name from a custom Store', () => {
		const path = generateDBPath();
		const db = new RocksDatabase(new Store(path, { name: 'audit' })).open();
		try {
			expect(db.name).toBe('audit');
			// use() with the store's own name returns this, not a duplicate handle.
			expect(db.use('audit')).toBe(db);
			// ...and 'default' is a distinct view, not this audit-bound handle.
			const def = db.use('default');
			expect(def).not.toBe(db);
			expect(def.name).toBe('default');
			def.close();
		} finally {
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should give each view its own codec state', () =>
		dbRunner(async ({ db }) => {
			const events = db.use('events');
			// Independent encoder instances — not a shared, mutable one.
			expect(events.store.encoder).not.toBe(db.store.encoder);
			expect(events.store.encoder?.name).toBe('events');
			expect(db.store.encoder?.name).toBe('default');
			events.close();
		}));

	it('should reject deriving a view from a pre-built encoder instance', () => {
		const path = generateDBPath();
		const encoder = {
			encode: (v: any) => Buffer.from(String(v)),
			decode: (b: Buffer) => b.toString(),
		};
		const db = RocksDatabase.open(path, { encoder });
		try {
			expect(() => db.use('events')).toThrow(/pre-constructed encoder\/decoder instance/);
		} finally {
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should let a custom Store override view derivation (injected dependency)', () => {
		class DepStore extends Store {
			dep: string;
			constructor(path: string, dep: string, options?: ConstructorParameters<typeof Store>[1]) {
				super(path, options);
				this.dep = dep;
			}
			createColumnFamilyStore(name: string, options?: ConstructorParameters<typeof Store>[1]) {
				return new DepStore(this.path, this.dep, { ...options, name });
			}
		}
		const path = generateDBPath();
		const db = new RocksDatabase(new DepStore(path, 'injected')).open();
		try {
			const events = db.use('events');
			expect(events.store).toBeInstanceOf(DepStore);
			expect((events.store as DepStore).dep).toBe('injected');
			expect(events.name).toBe('events');
			// Data isolation between the derived view and the parent.
			events.putSync('k', 'v');
			expect(events.get('k')).toBe('v');
			expect(db.get('k')).toBeUndefined();
			events.close();
		} finally {
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should reject a custom Store that does not forward options to super', () => {
		class BadStore extends Store {
			constructor(path: string, _options?: ConstructorParameters<typeof Store>[1]) {
				super(path); // drops options → derived store name stays 'default'
			}
		}
		const path = generateDBPath();
		const db = new RocksDatabase(new BadStore(path)).open();
		try {
			expect(() => db.use('events')).toThrow(/instead of "events"/);
		} finally {
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should share underlying data with a separately-opened handle', () => {
		const path = generateDBPath();
		const db = RocksDatabase.open(path);
		const other = RocksDatabase.open(path, { name: 'events' });
		const events = db.use('events');
		try {
			other.put('k', 'written-via-other');
			// Both handles pin the same shared descriptor/column family.
			expect(events.get('k')).toBe('written-via-other');
		} finally {
			events.close();
			other.close();
			db.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should keep views open independently of the parent', () =>
		dbRunner({ skipOpen: true }, async ({ db }) => {
			db.open();
			const events = db.use('events');
			await events.put('k', 'v');

			// Views are independent handles sharing the same descriptor: closing
			// the parent does not close them (and vice versa).
			db.close();
			expect(db.isOpen()).toBe(false);
			expect(events.isOpen()).toBe(true);
			expect(events.get('k')).toBe('v');

			events.close();
			expect(events.isOpen()).toBe(false);
		}));

	// The weak cache's recreate-on-stale branch is exercised deterministically via
	// an explicitly-closed view below. A GC-collection assertion is intentionally
	// NOT tested here: forcing collection of the napi-wrapped view is unreliable
	// under the test runner (see AGENTS.md on GC-dependent tests) even though the
	// view is genuinely collectible — the cache holds only a WeakRef and a
	// FinalizationRegistry, neither of which pins it.
	it('should recreate a view that was explicitly closed', () =>
		dbRunner(async ({ db }) => {
			const events = db.use('events');
			await events.put('k', 'v');
			events.close();

			// A closed-but-referenced view is not handed back; use() recreates it.
			const reopened = db.use('events');
			expect(reopened).not.toBe(events);
			expect(reopened.isOpen()).toBe(true);
			expect(reopened.get('k')).toBe('v');
			reopened.close();
		}));

	it('should reject an invalid column family name', () =>
		dbRunner(async ({ db }) => {
			expect(() => db.use('')).toThrow('Column family name must be a non-empty string');
			// @ts-expect-error - intentionally invalid
			expect(() => db.use(123)).toThrow('Column family name must be a non-empty string');
		}));

	it('should open a view from an unopened parent', () =>
		dbRunner({ skipOpen: true }, async ({ db }) => {
			expect(db.isOpen()).toBe(false);
			const events = db.use('events');
			expect(events.isOpen()).toBe(true);
			await events.put('foo', 'bar');
			expect(events.get('foo')).toBe('bar');
			events.close();
		}));

	it('should yield a valid view when the parent is discarded', async () => {
		const path = generateDBPath();
		// The parent is a throwaway; the returned view opens its own handle and
		// remains valid after the parent is collected.
		const events = (() => new RocksDatabase(path).use('events'))();
		try {
			await events.put('foo', 'bar');
			expect(events.get('foo')).toBe('bar');
		} finally {
			events.close();
			rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
		}
	});

	it('should transact independently per view', () =>
		dbRunner(async ({ db }) => {
			const events = db.use('events');
			await db.transaction(async (txn) => {
				txn.putSync('t', 'default-txn');
			});
			await events.transaction(async (txn) => {
				txn.putSync('t', 'events-txn');
			});
			expect(db.get('t')).toBe('default-txn');
			expect(events.get('t')).toBe('events-txn');
			events.close();
		}));
});
