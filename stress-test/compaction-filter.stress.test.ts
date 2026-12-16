import { RocksDatabase } from '../src/index.ts';
import { expired, live, newFilter, provider } from '../test/lib/record-filter-provider.ts';
import { generateDBPath } from '../test/lib/util.ts';
import { stressTest } from './setup.ts';
import { rmSync } from 'node:fs';
import { describe, expect } from 'vitest';

const DATABASES = 4;
const ROUNDS = 3;
const FILES_PER_ROUND = 4;
const KEYS_PER_FILE = 20_000;

describe('Compaction filter stress', () => {
	stressTest(
		'compactions of several databases ask one provider filter from several threads at once',
		{ mode: 'essential' },
		async () => {
			const native = newFilter({ expiration: true });
			const paths = Array.from({ length: DATABASES }, () => generateDBPath());
			const databases = paths.map((path) =>
				RocksDatabase.open(path, {
					encoding: false,
					compactionFilter: { native },
					// The default is half the cores, which is one compaction thread on a small runner.
					parallelismThreads: DATABASES,
				})
			);
			try {
				let liveWritten = 0;
				for (let round = 0; round < ROUNDS; round++) {
					for (const db of databases) {
						for (let file = 0; file < FILES_PER_ROUND; file++) {
							for (let i = 0; i < KEYS_PER_FILE; i += 2) {
								db.putSync(`expired-${round}-${file}-${i}`, expired());
								db.putSync(`live-${round}-${file}-${i}`, live());
							}
							await db.flush();
						}
					}
					liveWritten += (FILES_PER_ROUND * KEYS_PER_FILE) / 2;

					// One manual compaction per database, each on its own thread. Writing beside
					// them from this thread would make them take turns.
					await Promise.all(databases.map((db) => db.compact()));
				}

				for (const db of databases) {
					await db.flush();
					await db.compact();
					let liveKeys = 0;
					for (const key of db.getKeys()) {
						if (!String(key).startsWith('live-')) {
							throw new Error(`Expired record left behind: ${String(key)}`);
						}
						liveKeys++;
					}
					expect(liveKeys).toBe(liveWritten);
				}

				const stats = provider.stats(native);
				expect(stats.removed).toBeGreaterThanOrEqual(
					(DATABASES * ROUNDS * FILES_PER_ROUND * KEYS_PER_FILE) / 2
				);
				expect(stats.threads).toBeGreaterThan(1);
				expect(stats.maxConcurrent).toBeGreaterThan(1);
			} finally {
				for (const db of databases) {
					db.close();
				}
				for (const path of paths) {
					rmSync(path, { force: true, recursive: true, maxRetries: 3, retryDelay: 500 });
				}
			}
		}
	);
});
