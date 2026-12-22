import { getRegistryStatus, RocksDatabase } from '../src/index.ts';
import { dbRunner, generateDBPath, resolveIdentity } from './lib/util.ts';
import { chmodSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterAll, describe, expect, it } from 'vitest';

const largeValue = 'x'.repeat(10_000);
const paths: string[] = [];

afterAll(() => {
	if (process.env.KEEP_FILES) return;
	const registered = new Set(getRegistryStatus().map((entry) => resolveIdentity(entry.path)));
	for (const path of paths) {
		if (registered.has(resolveIdentity(path))) continue;
		rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
	}
});

function blobFileCount(db: RocksDatabase): number {
	return db.getDBIntProperty('rocksdb.num-blob-files') as number;
}

function latestOptionsFile(path: string): string {
	return readdirSync(path)
		.filter((f) => f.startsWith('OPTIONS-'))
		.sort()
		.at(-1)!;
}

function persistedOption(path: string, cf: string, option: string): string | undefined {
	return readFileSync(join(path, latestOptionsFile(path)), 'utf8')
		.split('[CFOptions ')
		.find((s) => s.startsWith(`"${cf}"`))
		?.match(new RegExp(`\\b${option}=(\\S+)`))?.[1];
}

function persistedBlobGcCutoff(path: string, cf: string): number {
	return Number(persistedOption(path, cf, 'blob_garbage_collection_age_cutoff'));
}

describe('minBlobSize', () => {
	it.each([NaN, Infinity, -1, 1.5, 2 ** 53])('should reject %s', (minBlobSize) =>
		dbRunner({ dbOptions: [{ minBlobSize }], skipOpen: true }, async ({ db }) => {
			expect(() => db.open()).toThrow('minBlobSize must be a non-negative safe integer');
		})
	);

	it.each(['2048', true])('should reject the non-number %s', (minBlobSize) =>
		dbRunner(
			{ dbOptions: [{ minBlobSize: minBlobSize as unknown as number }], skipOpen: true },
			async ({ db }) => {
				expect(() => db.open()).toThrow();
			}
		)
	);

	it('should store every value inline when unset', () =>
		dbRunner(async ({ db }) => {
			for (let i = 0; i < 10; i++) db.putSync(i, largeValue);
			db.flushSync();
			expect(blobFileCount(db)).toBe(0);
			expect(db.getSync(0)).toBe(largeValue);
		}));

	it('should store values at or above the threshold in blob files', () =>
		dbRunner({ dbOptions: [{ minBlobSize: 2048 }] }, async ({ db }) => {
			db.putSync('small', 'x'.repeat(100));
			db.flushSync();
			expect(blobFileCount(db)).toBe(0);

			db.putSync('large', largeValue);
			db.flushSync();
			expect(blobFileCount(db)).toBe(1);
			expect(db.getSync('small')).toBe('x'.repeat(100));
			expect(db.getSync('large')).toBe(largeValue);
		}));

	it('should reject reopening an open column family with a different minBlobSize', () => {
		const path = generateDBPath();
		paths.push(path);
		const plain = RocksDatabase.open(path);
		try {
			expect(() => RocksDatabase.open(path, { minBlobSize: 2048 })).toThrow(
				'Column family "default" is already open with minBlobSize unset; cannot reopen it with minBlobSize 2048'
			);
			RocksDatabase.open(path).close();
			const blobs = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
			try {
				RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 }).close();
				RocksDatabase.open(path, { name: 'blobs' }).close();
				for (const minBlobSize of [0, 4096]) {
					expect(() => RocksDatabase.open(path, { name: 'blobs', minBlobSize })).toThrow(
						'already open with minBlobSize 2048'
					);
				}
			} finally {
				blobs.close();
			}
		} finally {
			plain.close();
		}
	});

	it('should not compare the blob codec of a column family without blob files', () => {
		const path = generateDBPath();
		paths.push(path);
		const records = RocksDatabase.open(path, { name: 'records' });
		try {
			const plain = RocksDatabase.open(path);
			try {
				const { algorithm } = plain.compression;
				RocksDatabase.open(path, { compression: algorithm }).close();
			} finally {
				plain.close();
			}
		} finally {
			records.close();
		}
	});

	it('should keep the default blob GC cutoff for a blob family created after an open without it', () => {
		const path = generateDBPath();
		paths.push(path);
		const plain = RocksDatabase.open(path);
		try {
			RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 }).close();
		} finally {
			plain.close();
		}
		expect(persistedBlobGcCutoff(path, 'default')).toBe(1);
		expect(persistedBlobGcCutoff(path, 'blobs')).toBe(0.25);
	});

	it('should keep per-family minBlobSize across restarts in either open order', () => {
		const path = generateDBPath();
		paths.push(path);

		const plain1 = RocksDatabase.open(path);
		try {
			const blobs1 = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
			try {
				plain1.putSync('k1', largeValue);
				plain1.flushSync();
				blobs1.putSync('k1', largeValue);
				blobs1.flushSync();
				expect(blobFileCount(plain1)).toBe(0);
				expect(blobFileCount(blobs1)).toBe(1);
			} finally {
				blobs1.close();
			}
		} finally {
			plain1.close();
		}

		const plain2 = RocksDatabase.open(path);
		try {
			const blobs2 = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
			try {
				plain2.putSync('k2', largeValue);
				plain2.flushSync();
				blobs2.putSync('k2', largeValue);
				blobs2.flushSync();
				expect(blobFileCount(plain2)).toBe(0);
				expect(blobFileCount(blobs2)).toBeGreaterThan(1);
				expect(plain2.getSync('k1')).toBe(largeValue);
				expect(blobs2.getSync('k1')).toBe(largeValue);
				expect(blobs2.getSync('k2')).toBe(largeValue);
			} finally {
				blobs2.close();
			}
		} finally {
			plain2.close();
		}
		expect(persistedBlobGcCutoff(path, 'default')).toBe(1);
		expect(persistedBlobGcCutoff(path, 'blobs')).toBe(0.25);

		const blobs3 = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		try {
			const plain3 = RocksDatabase.open(path);
			try {
				plain3.putSync('k3', largeValue);
				plain3.flushSync();
				expect(blobFileCount(plain3)).toBe(0);
				expect(plain3.getSync('k3')).toBe(largeValue);
				expect(blobs3.getSync('k2')).toBe(largeValue);
			} finally {
				plain3.close();
			}
		} finally {
			blobs3.close();
		}
		expect(persistedBlobGcCutoff(path, 'default')).toBe(1);
		expect(persistedBlobGcCutoff(path, 'blobs')).toBe(0.25);
	});

	it('should keep the saved blob settings of a family the cold open does not target', () => {
		const path = generateDBPath();
		paths.push(path);
		RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 }).close();

		const plain = RocksDatabase.open(path);
		try {
			expect(persistedOption(path, 'blobs', 'enable_blob_files')).toBe('true');
			expect(persistedOption(path, 'blobs', 'min_blob_size')).toBe('2048');
			expect(persistedBlobGcCutoff(path, 'blobs')).toBe(0.25);
			expect(persistedOption(path, 'default', 'enable_blob_files')).toBe('false');

			const optionsFile = latestOptionsFile(path);
			RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 }).close();
			expect(latestOptionsFile(path)).toBe(optionsFile);
		} finally {
			plain.close();
		}
	});

	// Root ignores the directory mode.
	it.skipIf(process.platform === 'win32' || process.getuid?.() === 0)(
		'should save the blob settings again after an open could not save them',
		() => {
			const path = generateDBPath();
			paths.push(path);
			const plain = RocksDatabase.open(path);
			try {
				RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 }).close();
				const reopen = () => RocksDatabase.open(path, { name: 'blobs', minBlobSize: 4096 }).close();
				chmodSync(path, 0o555);
				try {
					expect(reopen).toThrow('Failed to set minBlobSize for column family "blobs"');
				} finally {
					chmodSync(path, 0o755);
				}
				expect(persistedOption(path, 'blobs', 'min_blob_size')).toBe('2048');
				reopen();
				expect(persistedOption(path, 'blobs', 'min_blob_size')).toBe('4096');
			} finally {
				plain.close();
			}
		}
	);

	it('should not compare the blob codec of a family opened read-only', () => {
		const path = generateDBPath();
		paths.push(path);
		const writer = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		const { algorithm } = writer.compression;
		writer.close();
		// Releases before blob compression was applied saved blob files as uncompressed.
		const optionsPath = join(path, latestOptionsFile(path));
		writeFileSync(
			optionsPath,
			readFileSync(optionsPath, 'utf8').replaceAll(
				/blob_compression_type=\w+/g,
				'blob_compression_type=kNoCompression'
			)
		);

		const reader = RocksDatabase.open(path, { readOnly: true });
		try {
			RocksDatabase.open(path, { name: 'blobs', readOnly: true, compression: algorithm }).close();
		} finally {
			reader.close();
		}

		const target = RocksDatabase.open(path, { name: 'blobs', readOnly: true, minBlobSize: 2048 });
		try {
			RocksDatabase.open(path, { name: 'blobs', readOnly: true, compression: algorithm }).close();
		} finally {
			target.close();
		}
	});

	it('should not move the blob values of an unopened family when compactOnClose runs', () => {
		const path = generateDBPath();
		paths.push(path);
		const writer = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		try {
			// Overlapping files, so the compaction rewrites them instead of moving one down.
			for (let pass = 0; pass < 2; pass++) {
				for (let i = 0; i < 20; i++) writer.putSync(i, `${largeValue}-${pass}-${i}`);
				writer.flushSync();
			}
		} finally {
			writer.close();
		}

		RocksDatabase.config({ compactOnClose: true });
		try {
			RocksDatabase.open(path).close();
		} finally {
			RocksDatabase.config({ compactOnClose: false });
		}

		const blobs = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		try {
			expect(blobFileCount(blobs)).toBeGreaterThan(0);
			for (let i = 0; i < 20; i++) expect(blobs.getSync(i)).toBe(`${largeValue}-1-${i}`);
		} finally {
			blobs.close();
		}
	});

	it('should drain every family reopened without minBlobSize, not only the first opened', () => {
		const path = generateDBPath();
		paths.push(path);
		// Releases before `minBlobSize` wrote blob files in every family.
		for (const name of ['default', 'other']) {
			const db = RocksDatabase.open(path, { name, minBlobSize: 2048 });
			try {
				for (let i = 0; i < 20; i++) db.putSync(i, `${largeValue}-${i}`);
				db.flushSync();
				expect(blobFileCount(db)).toBeGreaterThan(0);
			} finally {
				db.close();
			}
		}

		const plain = RocksDatabase.open(path);
		try {
			const other = RocksDatabase.open(path, { name: 'other' });
			try {
				for (const db of [plain, other]) {
					db.compactSync({ bottommost: true });
					expect(blobFileCount(db)).toBe(0);
					for (let i = 0; i < 20; i++) expect(db.getSync(i)).toBe(`${largeValue}-${i}`);
				}
			} finally {
				other.close();
			}
		} finally {
			plain.close();
		}
		expect(persistedOption(path, 'other', 'enable_blob_files')).toBe('false');
		expect(persistedBlobGcCutoff(path, 'other')).toBe(1);
	});

	it('should not apply a non-default target minBlobSize to default on a fresh database', () => {
		const path = generateDBPath();
		paths.push(path);
		const blobs = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		try {
			const plain = RocksDatabase.open(path);
			try {
				blobs.putSync('k', largeValue);
				blobs.flushSync();
				plain.putSync('k', largeValue);
				plain.flushSync();
				expect(blobFileCount(blobs)).toBe(1);
				expect(blobFileCount(plain)).toBe(0);
			} finally {
				plain.close();
			}
		} finally {
			blobs.close();
		}
	});

	it('should reconfigure a column family once its handles close while another family stays open', () => {
		const path = generateDBPath();
		paths.push(path);
		const plain = RocksDatabase.open(path);
		try {
			const blobs1 = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
			try {
				for (let i = 0; i < 20; i++) blobs1.putSync(i, `${largeValue}-${i}`);
				blobs1.flushSync();
				expect(blobFileCount(blobs1)).toBeGreaterThan(0);
			} finally {
				blobs1.close();
			}

			const blobs2 = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 4096 });
			try {
				expect(() => RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 })).toThrow(
					'already open with minBlobSize 4096'
				);
			} finally {
				blobs2.close();
			}

			const blobs3 = RocksDatabase.open(path, { name: 'blobs' });
			try {
				blobs3.compactSync({ bottommost: true });
				expect(blobFileCount(blobs3)).toBe(0);
				for (let i = 0; i < 20; i++) expect(blobs3.getSync(i)).toBe(`${largeValue}-${i}`);
			} finally {
				blobs3.close();
			}
		} finally {
			plain.close();
		}
	});

	it('should ignore minBlobSize on read-only handles across multiple column families', () => {
		const path = generateDBPath();
		paths.push(path);
		const writer = RocksDatabase.open(path, { name: 'blobs', minBlobSize: 2048 });
		try {
			writer.putSync('k', largeValue);
			writer.flushSync();
			expect(blobFileCount(writer)).toBe(1);
		} finally {
			writer.close();
		}

		const roDefault = RocksDatabase.open(path, { readOnly: true });
		try {
			const roBlobs = RocksDatabase.open(path, {
				name: 'blobs',
				readOnly: true,
				minBlobSize: 2048,
			});
			try {
				const roBlobsOther = RocksDatabase.open(path, {
					name: 'blobs',
					readOnly: true,
					minBlobSize: 4096,
				});
				try {
					expect(roBlobs.getSync('k')).toBe(largeValue);
					expect(roBlobsOther.getSync('k')).toBe(largeValue);
				} finally {
					roBlobsOther.close();
				}
			} finally {
				roBlobs.close();
			}
		} finally {
			roDefault.close();
		}
	});

	it('should store every value in blob files at 0', () =>
		dbRunner({ dbOptions: [{ minBlobSize: 0 }] }, async ({ db }) => {
			db.putSync('small', 'a');
			db.flushSync();
			expect(blobFileCount(db)).toBe(1);
			expect(db.getSync('small')).toBe('a');
		}));

	it('should keep an empty value inline when minBlobSize is 0', () =>
		dbRunner({ dbOptions: [{ encoding: 'binary', minBlobSize: 0 }] }, async ({ db }) => {
			db.putSync('empty', Buffer.alloc(0));
			db.flushSync();
			expect(blobFileCount(db)).toBe(0);
			expect(db.getSync('empty')).toEqual(Buffer.alloc(0));
		}));

	it.each([
		['a full compaction', { bottommost: true }],
		['an ordinary compaction', undefined],
	])(
		'should move existing blob values inline when reopened without it and given %s',
		(_, compactOptions) => {
			const path = generateDBPath();
			paths.push(path);

			const withBlobs = RocksDatabase.open(path, { minBlobSize: 2048 });
			try {
				for (let i = 0; i < 100; i++) withBlobs.putSync(i, `${largeValue}-${i}`);
				withBlobs.flushSync();
				expect(blobFileCount(withBlobs)).toBeGreaterThan(0);
			} finally {
				withBlobs.close();
			}

			const db = RocksDatabase.open(path);
			try {
				expect(blobFileCount(db)).toBeGreaterThan(0);
				expect(db.getSync(0)).toBe(`${largeValue}-0`);

				if (!compactOptions) {
					// An ordinary compaction only moves a lone file down a level; an
					// overlapping file makes it rewrite the one holding the blob references.
					db.putSync(50, `${largeValue}-50`);
					db.flushSync();
				}
				db.compactSync(compactOptions);
				expect(blobFileCount(db)).toBe(0);
				for (let i = 0; i < 100; i++) expect(db.getSync(i)).toBe(`${largeValue}-${i}`);
			} finally {
				db.close();
			}
		}
	);
});
