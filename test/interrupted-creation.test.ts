import { RocksDatabase, type RocksDatabaseOptions } from '../src/index.ts';
import { generateDBPath, nodeExecutable, runFixture } from './lib/util.ts';
import { type ChildProcess, spawn } from 'node:child_process';
import {
	cpSync,
	existsSync,
	readFileSync,
	readdirSync,
	rmSync,
	statSync,
	truncateSync,
	writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const fixtures = join(dirname(fileURLToPath(import.meta.url)), 'fixtures');
const optionsError = /persisted column family options/;

const tempPaths: string[] = [];

function tempPath(): string {
	const path = generateDBPath();
	tempPaths.push(path);
	return path;
}

afterAll(() => {
	if (process.env.KEEP_FILES) return;
	for (const path of tempPaths) {
		rmSync(path, { recursive: true, force: true, maxRetries: 3, retryDelay: 500 });
	}
});

type ChildOpen = {
	/** The file operation the open is parked before, or undefined when it ran to its end. */
	parked?: string;
	/** What the fixture printed, once it has exited cleanly by itself. */
	finished: Promise<string>;
	release(): void;
	kill(): Promise<void>;
};

/** Resolves once the child's open is parked before its `park`th file operation, or has exited. */
function openInChild(
	dbPath: string,
	{ options = {}, park }: { options?: RocksDatabaseOptions; park: number }
): Promise<ChildOpen> {
	const parkFile = `${tempPath()}.park`;
	tempPaths.push(parkFile, `${parkFile}.tmp`, `${parkFile}.release`);
	return new Promise((resolve, reject) => {
		const child: ChildProcess = spawn(
			nodeExecutable,
			[join(fixtures, 'fork-open-park.mts'), dbPath, JSON.stringify(options)],
			{
				env: {
					...process.env,
					ROCKSDB_JS_OPEN_FILE_OP_PARK: String(park),
					ROCKSDB_JS_OPEN_FILE_OP_PARK_FILE: parkFile,
				},
			}
		);
		let stdout = '';
		let stderr = '';
		let timedOut = false;
		const timeout = setTimeout(() => {
			timedOut = true;
			child.kill('SIGKILL');
		}, 30_000);
		const closed = new Promise<{ code: number | null; signal: string | null }>((close) => {
			child.on('close', (code, signal) => {
				clearTimeout(timeout);
				clearInterval(parkPoll);
				close({ code, signal });
			});
		});
		const finished = closed.then(({ code, signal }) => {
			if (timedOut || code !== 0 || signal !== null) {
				throw new Error(
					`open in a child process ${timedOut ? 'timed out' : `exited (code=${code} signal=${signal})`}\n${stdout}${stderr}`
				);
			}
			return stdout;
		});
		// A child killed on purpose is not an unhandled rejection.
		finished.catch(() => {});
		const open = {
			finished,
			release: () => writeFileSync(`${parkFile}.release`, ''),
			kill: async () => {
				child.kill('SIGKILL');
				await closed;
			},
		};
		const parkPoll = setInterval(() => {
			if (!existsSync(parkFile)) return;
			clearInterval(parkPoll);
			try {
				const parked = readFileSync(parkFile, 'utf8').trim();
				if (!/^[a-z]+ \S/.test(parked)) throw new Error(`malformed park report "${parked}"`);
				resolve({ parked, ...open });
			} catch (error) {
				void open.kill().then(() => reject(error));
			}
		}, 5);
		child.stdout!.on('data', (chunk) => (stdout += chunk));
		child.stderr!.on('data', (chunk) => (stderr += chunk));
		child.on('error', reject);
		finished.then(() => resolve(open), reject);
	});
}

type KillPoint = { operation: string; path: string };

/**
 * Kills an open of a database from `prepare()` before each of its file operations in turn, and
 * returns what each kill left on disk.
 */
async function killAtEveryFileOperation(
	prepare: () => string,
	options: RocksDatabaseOptions = {}
): Promise<KillPoint[]> {
	const points: KillPoint[] = [];
	const batch = 8;
	for (let first = 1; ; first += batch) {
		const opens = await Promise.all(
			Array.from({ length: batch }, async (_, index) => {
				const path = prepare();
				const open = await openInChild(path, { options, park: first + index });
				await open.kill();
				return { path, open };
			})
		);
		let ended = false;
		for (const { path, open } of opens) {
			if (open.parked === undefined) {
				expect(await open.finished).toBe('opened\n');
				ended = true;
			} else {
				points.push({ operation: open.parked, path });
			}
		}
		if (ended) return points;
		if (first > 400) throw new Error('The open never ran out of file operations');
	}
}

function isUnpublished(path: string): boolean {
	return (
		existsSync(join(path, 'CURRENT')) &&
		!readdirSync(path).some((name) => /^OPTIONS-\d+$/.test(name))
	);
}

function removeOptionsFiles(path: string): void {
	const names = readdirSync(path).filter((name) => name.startsWith('OPTIONS-'));
	expect(names.length).toBeGreaterThan(0);
	for (const name of names) {
		rmSync(join(path, name));
	}
}

function listing(path: string): string[] {
	const entries = readdirSync(path, { recursive: true, withFileTypes: true });
	return entries
		.filter((entry) => !entry.isDirectory())
		.map((entry) => {
			const file = join(entry.parentPath, entry.name);
			return `${file.slice(path.length)} ${statSync(file).size}`;
		})
		.sort();
}

function useDatabase(path: string, options: RocksDatabaseOptions = {}): void {
	let db = RocksDatabase.open(path, options);
	try {
		db.putSync('probe', 'value');
		expect(db.getSync('probe')).toBe('value');
	} finally {
		db.close();
	}
	db = RocksDatabase.open(path, options);
	try {
		expect(db.getSync('probe')).toBe('value');
	} finally {
		db.close();
	}
}

/** The kill points that leave a database no later open accepts. */
function unusable(points: KillPoint[], options: RocksDatabaseOptions = {}): string[] {
	const failures: string[] = [];
	for (const { operation, path } of points) {
		try {
			useDatabase(path, options);
		} catch (error) {
			failures.push(`killed before ${operation}: ${(error as Error).message}`);
		}
	}
	return failures;
}

/** The open fails with the existing error and leaves the directory exactly as it was. */
function expectRefused(path: string, options: RocksDatabaseOptions = {}): void {
	const before = listing(path);
	expect(() => RocksDatabase.open(path, options)).toThrow(optionsError);
	expect(listing(path)).toEqual(before);
}

describe('Interrupted creation', () => {
	// A creation killed before its options file was published: CURRENT and no OPTIONS-*.
	let unpublished: string;

	function unpublishedCopy(): string {
		const path = tempPath();
		cpSync(unpublished, path, { recursive: true });
		return path;
	}

	beforeAll(async () => {
		const points = await killAtEveryFileOperation(tempPath);
		const point = points.find(({ path }) => isUnpublished(path));
		if (!point) {
			throw new Error(
				`No kill point left an unpublished database: ${points.map((p) => p.operation).join(', ')}`
			);
		}
		unpublished = point.path;
	}, 120_000);

	describe('a first creation killed before each of its file operations', () => {
		for (const [title, options] of [
			['the default column family', {}],
			['a named column family', { name: 'named' }],
			['a pessimistic database', { pessimistic: true }],
		] as [string, RocksDatabaseOptions][]) {
			it(`opens and accepts writes: ${title}`, async () => {
				const points = await killAtEveryFileOperation(tempPath, options);
				// The sweep is only a regression test while it reaches the states the defect lived in.
				expect(points.filter(({ path }) => isUnpublished(path)).length).toBeGreaterThan(0);
				expect(unusable(points, options)).toEqual([]);
			}, 180_000);
		}

		it('opens after the open that would have finished it is killed too', async () => {
			const points = await killAtEveryFileOperation(unpublishedCopy);
			expect(points.filter(({ path }) => isUnpublished(path)).length).toBeGreaterThan(0);
			expect(unusable(points)).toEqual([]);
		}, 180_000);
	});

	it('opens a database that was created, never written, and lost its options file', () => {
		// Indistinguishable from an interrupted creation: it holds nothing an open could restamp.
		const path = tempPath();
		RocksDatabase.open(path).close();
		removeOptionsFiles(path);
		useDatabase(path);
	});

	describe('finishes with the options an uninterrupted creation gets', () => {
		for (const [title, options] of [
			['no compression option', {}],
			['an explicit algorithm', { compression: 'none' }],
			['an explicit algorithm on a named column family', { name: 'named', compression: 'none' }],
		] as [string, RocksDatabaseOptions][]) {
			it(title, () => {
				const compression = (path: string) => {
					RocksDatabase.open(path, options).close();
					const result: unknown[] = [];
					for (const reopen of [options, {}]) {
						const db = RocksDatabase.open(path, { name: reopen.name });
						result.push(db.compression);
						db.close();
					}
					return result;
				};
				expect(compression(unpublishedCopy())).toEqual(compression(tempPath()));
			});
		}
	});

	describe('a read-only open', () => {
		it('fails and changes nothing, and a writable open then finishes the creation', () => {
			const path = unpublishedCopy();
			expectRefused(path, { readOnly: true });
			useDatabase(path);
		});

		it('fails and changes nothing as a secondary', () => {
			const path = unpublishedCopy();
			const secondaryPath = tempPath();
			expectRefused(path, { secondaryPath });
			useDatabase(path);
		});
	});

	describe('two processes', () => {
		it('reports the database locked while the creating process is still alive', async () => {
			const path = tempPath();
			let park = 1;
			let open: ChildOpen;
			for (;;) {
				open = await openInChild(path, { park });
				if (open.parked === undefined || isUnpublished(path)) break;
				await open.kill();
				rmSync(path, { recursive: true, force: true });
				park++;
			}
			try {
				expect(open.parked).toBeDefined();
				expect(() => RocksDatabase.open(path)).toThrow(
					expect.objectContaining({ code: 'ERR_DATABASE_LOCKED' })
				);
			} finally {
				await open.kill();
			}
			useDatabase(path);
		}, 120_000);

		it('does not open with default options a database another process finished and wrote', async () => {
			let path: string;
			let park = 1;
			let open: ChildOpen;
			// The child has already seen an interrupted creation when it parks before taking the lock.
			for (;;) {
				path = unpublishedCopy();
				open = await openInChild(path, { park });
				if (open.parked === undefined || open.parked.startsWith('lock ')) break;
				await open.kill();
				park++;
			}
			try {
				expect(open.parked).toMatch(/^lock /);
				const db = RocksDatabase.open(path, { compression: 'none' });
				db.putSync('key', 'value');
				db.close();
				open.release();
				expect(await open.finished).toMatch(/^failed: .*persisted column family options/);
			} finally {
				await open.kill();
			}
			const db = RocksDatabase.open(path);
			try {
				expect(db.getSync('key')).toBe('value');
				expect(db.compression).toEqual({ algorithm: 'none' });
			} finally {
				db.close();
			}
		}, 120_000);
	});

	describe('a database that has held data still fails the open without its options file', () => {
		function created(write: (db: RocksDatabase) => void, options: RocksDatabaseOptions = {}) {
			const path = tempPath();
			const db = RocksDatabase.open(path, options);
			try {
				write(db);
			} finally {
				db.close();
			}
			return path;
		}

		it('data in table files', () => {
			const path = created((db) => {
				db.putSync('key', 'value');
				db.flushSync();
			});
			removeOptionsFiles(path);
			expectRefused(path);
		});

		it('data only in the write-ahead log', async () => {
			const path = tempPath();
			await runFixture(join(fixtures, 'fork-put-kill.mts'), path, { killsItself: true });
			expect(readdirSync(path).some((name) => name.endsWith('.sst'))).toBe(false);
			removeOptionsFiles(path);
			expectRefused(path);
			expectRefused(path, { readOnly: true });
		});

		it('data that was cleared again', () => {
			const path = created((db) => {
				db.putSync('key', 'value');
				db.flushSync();
				db.clearSync();
			});
			removeOptionsFiles(path);
			expectRefused(path);
		});

		it('a second column family and no data', () => {
			const path = created(() => {}, { name: 'named', compression: 'none' });
			removeOptionsFiles(path);
			expectRefused(path);
			expectRefused(path, { name: 'named' });
		});

		it('only transaction log entries', async () => {
			const path = tempPath();
			const db = RocksDatabase.open(path);
			try {
				const log = db.useLog('log');
				await db.transaction((txn) => {
					log.addEntry(Buffer.from('entry'), txn.id);
				});
			} finally {
				db.close();
			}
			removeOptionsFiles(path);
			expectRefused(path);
		});

		it('an options file that cannot be parsed', () => {
			const path = created((db) => {
				db.putSync('key', 'value');
				db.flushSync();
			});
			for (const name of readdirSync(path).filter((name) => name.startsWith('OPTIONS-'))) {
				writeFileSync(join(path, name), 'not an options file');
			}
			expectRefused(path);
		});

		it('an options file that cannot be parsed and no data', () => {
			const path = created(() => {});
			for (const name of readdirSync(path).filter((name) => name.startsWith('OPTIONS-'))) {
				truncateSync(join(path, name), 16);
			}
			expectRefused(path);
		});
	});
});
