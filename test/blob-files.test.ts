import { RocksDatabase } from '../src/index.ts';
import { dbRunner, generateDBPath } from './lib/util.ts';
import { rmSync } from 'node:fs';
import { afterAll, describe, expect, it } from 'vitest';

const largeValue = 'x'.repeat(10_000);
const paths: string[] = [];

afterAll(() => {
	if (process.env.KEEP_FILES) return;
	for (const path of paths) {
		rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
	}
});

function blobFileCount(db: RocksDatabase): number {
	return db.getDBIntProperty('rocksdb.num-blob-files') as number;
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

	it('should not compare the blob codec of a column family without blob files', () => {
		const path = generateDBPath();
		paths.push(path);
		const records = RocksDatabase.open(path, { name: 'records' });
		const plain = RocksDatabase.open(path);
		try {
			const { algorithm } = plain.compression;
			const explicit = RocksDatabase.open(path, { compression: algorithm });
			explicit.close();
		} finally {
			plain.close();
			records.close();
		}
	});

	it('should store every value in blob files at 0', () =>
		dbRunner({ dbOptions: [{ minBlobSize: 0 }] }, async ({ db }) => {
			db.putSync('small', 'a');
			db.flushSync();
			expect(blobFileCount(db)).toBe(1);
			expect(db.getSync('small')).toBe('a');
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

				// An overlapping file makes the compaction rewrite the one holding the blob
				// references; a lone file would only move down a level.
				db.putSync(50, `${largeValue}-50`);
				db.flushSync();
				db.compactSync(compactOptions);
				expect(blobFileCount(db)).toBe(0);
				for (let i = 0; i < 100; i++) expect(db.getSync(i)).toBe(`${largeValue}-${i}`);
			} finally {
				db.close();
			}
		}
	);
});
