import type { BackupStreamOptions } from './backup-stream.ts';
import type { BackupOptions } from './backup.ts';
import { CountEstimator, type CountEstimatorOptions } from './count-estimator.ts';
import {
	DBI,
	type CountEstimate,
	type CountEstimateOptions,
	type DBITransactional,
} from './dbi.ts';
import type { BufferWithDataView, Encoder, EncoderFunction, Key } from './encoding.ts';
import {
	addGlobalListener,
	config,
	globalListenerCount,
	globalNotify,
	removeGlobalListener,
	type BackgroundError,
	type BackgroundErrorOptions,
	type FlushOptions,
	type PurgedLog,
	type PurgeLogsOptions,
	type RocksDatabaseConfig,
	type NativeTransactionOptions,
} from './load-binding.ts';
import type { StatsAll, StatsDefault, StatsValue } from './stats.ts';
import {
	type ArrayBufferWithNotify,
	type CompactOptions,
	type CompressionInfo,
	type CompressionOption,
	ITERATOR_STATE_BUFFER,
	KEY_BUFFER,
	type LogOptions,
	normalizeCompression,
	Store,
	type StoreOptions,
	type UserSharedBufferOptions,
	VALUE_BUFFER,
} from './store.ts';
import {
	ConflictKind,
	RETRY_NOW,
	Transaction,
	TransactionAbandonedError,
	TransactionAbortUnresolvedError,
	TransactionAlreadyAbortedError,
	TransactionRetryableError,
} from './transaction.ts';
import { Encoder as MsgpackEncoder } from 'msgpackr';
import { existsSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import * as orderedBinary from 'ordered-binary';

const backoffCell = new Int32Array(new SharedArrayBuffer(4));

export type TransactionCallback<T> = (txn: Transaction, attempt: number) => T | PromiseLike<T>;

export interface RocksDatabaseOptions extends StoreOptions {
	/**
	 * The column family name.
	 *
	 * @default 'default'
	 */
	name?: string;
}

export interface TransactionOptions extends NativeTransactionOptions {
	/**
	 * The maximum number of attempts, including the first. Values below 1 are treated as 1; non-integers throw a `RangeError`.
	 *
	 * @default 3
	 */
	maxRetries?: number;

	/**
	 * Whether to retry the transaction if it fails with `IsBusy`.
	 *
	 * @default `true` when the transaction wrote a transaction-log batch or was refused before
	 * writing one (`refusedBeforeLog`), otherwise `false`
	 */
	retryOnBusy?: boolean;
}

export type RocksDBStat = StatsValue;
export type RocksDBStats = StatsDefault | StatsAll;

// Mirrors the native `backgroundErrorSeverityName` (core/background_error) so
// setLastError can derive a severityName from a bare severity.
const BACKGROUND_ERROR_SEVERITY_NAMES = ['none', 'soft', 'hard', 'fatal', 'unrecoverable'];
function resolveMaxRetries(value: number | undefined): number {
	if (value === undefined) {
		return 3;
	}
	if (typeof value !== 'number') {
		throw new TypeError('maxRetries must be a number');
	}
	if (!Number.isInteger(value)) {
		throw new RangeError('maxRetries must be an integer');
	}
	return Math.max(1, value);
}

function backgroundErrorSeverityName(severity: number): string {
	return BACKGROUND_ERROR_SEVERITY_NAMES[severity] ?? 'unknown';
}

/**
 * The main class for interacting with a RocksDB database.
 *
 * Before using this class, you must open the database first.
 *
 * @example
 * ```typescript
 * const db = RocksDatabase.open('/path/to/database');
 * await db.put('key', 'value');
 * const value = await db.get('key');
 * db.close();
 * ```
 */
export class RocksDatabase extends DBI<DBITransactional> {
	/**
	 * The name of the database's column family.
	 */
	#name: string;

	/**
	 * Weak cache of column-family views opened via `use()`, keyed by column
	 * family name — mirroring `useLog`'s get-or-create semantics. The reference
	 * is weak so a view is never pinned for this database's lifetime: an
	 * unreferenced view can be collected (closing its own `DBHandle`), and the
	 * next `use()` transparently recreates it. `#columnFamilyRegistry` deletes an
	 * entry once its view is collected so a churn of distinct names (e.g.
	 * `use(uuid())`) does not grow the map without bound.
	 */
	#columnFamilies = new Map<string, WeakRef<RocksDatabase>>();
	#columnFamilyRegistry = new FinalizationRegistry<string>((name) => {
		// Only drop the entry if it still holds the collected ref — a later
		// `use()` may have replaced it with a live view under the same name (in
		// which case `deref()` is non-undefined), or already removed it.
		const ref = this.#columnFamilies.get(name);
		if (ref !== undefined && ref.deref() === undefined) {
			this.#columnFamilies.delete(name);
		}
	});

	constructor(pathOrStore: string | Store, options?: RocksDatabaseOptions) {
		// A store is bound to a single RocksDatabase instance. Each database claims
		// its store on construction; passing a store another database already owns
		// throws (see Store#claim).
		let store: Store;
		if (typeof pathOrStore === 'string') {
			store = new Store(pathOrStore, options);
		} else if (pathOrStore instanceof Store) {
			store = pathOrStore;
		} else {
			throw new TypeError('Invalid database path or store');
		}
		store.claim();
		super(store);
		// Derive from the store, not `options`: a `Store`-based construction passes
		// its column family via the store (the `options` arg is absent), so the
		// store's name is authoritative for both paths.
		this.#name = this.store.name;
	}

	/**
	 * Removes all data from the database asynchronously.
	 *
	 * Every write that finished before the call is removed; a write made after
	 * the promise resolves is kept, and one racing the clear may go either way.
	 * Transactions are not aborted, and one that read a cleared key can still
	 * commit.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.clear();
	 * ```
	 */
	clear(): Promise<void> {
		if (this.store.encoder?.structures !== undefined) {
			this.store.encoder.structures = [];
		}

		return new Promise((resolve, reject) => {
			this.store.db.clear(resolve, reject);
		});
	}

	/**
	 * Removes all entries from the database synchronously.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.clearSync();
	 * ```
	 */
	clearSync(): void {
		if (this.store.encoder?.structures !== undefined) {
			this.store.encoder.structures = [];
		}

		this.store.db.clearSync();
	}

	/**
	 * Closes the database.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.close();
	 * ```
	 */
	close(): void {
		this.store.close();
	}

	/**
	 * Compacts the entire key range of the database asynchronously.
	 * This triggers manual compaction which removes tombstones and reclaims space.
	 *
	 * On a read-only database this is a no-op: arguments are still validated, but
	 * the returned promise resolves without compacting rather than rejecting.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.compact();
	 * ```
	 */
	compact(options?: CompactOptions): Promise<void> {
		return this.store.compact(options);
	}

	/**
	 * Creates a backup of the entire database (all column families) into the
	 * given directory, creating parent directories as needed, and resolves with
	 * the new backup id. Use the `backups` namespace to restore, list, delete,
	 * purge, or verify backups.
	 *
	 * When the database was opened with `disableWAL`, the memtable is flushed
	 * before the backup by default so unflushed data is not lost.
	 *
	 * @example
	 * ```typescript
	 * import { backups } from '@harperfast/rocksdb-js';
	 *
	 * const db = RocksDatabase.open('/path/to/database');
	 * const id = await db.backup('/path/to/backups');
	 * ```
	 */
	backup(backupDir: string, options?: BackupOptions): Promise<number>;
	/**
	 * Streams a consistent snapshot of the entire database to a `WritableStream`
	 * as a tar archive, with no intermediate copy written to disk. Resolves once
	 * the stream has been fully written and closed.
	 *
	 * Backpressure is honored end to end, so a slow consumer (e.g. a network or
	 * S3 upload) paces the backup rather than buffering it in memory. The archive
	 * unpacks with any tar tool into a directory that opens as a RocksDB database.
	 *
	 * @example
	 * ```typescript
	 * const file = await fetch(uploadUrl, { method: 'PUT', body: stream });
	 * await db.backup(stream); // `stream` is the request's WritableStream
	 * ```
	 */
	backup(stream: WritableStream<Uint8Array>, options?: BackupStreamOptions): Promise<void>;
	backup(
		target: string | WritableStream<Uint8Array>,
		options?: BackupOptions | BackupStreamOptions
	): Promise<number | void> {
		if (typeof target === 'string') {
			return this.store.backup(target, options as BackupOptions);
		}
		return this.store.backup(target, options as BackupStreamOptions);
	}

	/**
	 * Creates a hardlinked, point-in-time, fully independent copy of the entire
	 * database (all column families) at `targetPath` and resolves once written.
	 *
	 * Unlike a backup, a checkpoint is a normal, writable sibling database: open
	 * it with {@link RocksDatabase.open} and it diverges independently from the
	 * source. SST and blob files are hardlinked when `targetPath` is on the same
	 * filesystem as the database and copied otherwise (other files such as the
	 * MANIFEST are always copied), so the operation is near-instant on the same
	 * filesystem. The memtable is flushed so the checkpoint includes the latest
	 * writes even when the WAL is disabled.
	 *
	 * Parent directories are created as needed. `targetPath` itself must not
	 * already exist (RocksDB creates the checkpoint directory) and rejects with
	 * `Create checkpoint failed: target path exists` if it does. The caller is
	 * responsible for eventual cleanup of the directory.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.createCheckpoint('/path/to/checkpoint');
	 * const branch = RocksDatabase.open('/path/to/checkpoint');
	 * ```
	 */
	createCheckpoint(targetPath: string): Promise<void> {
		return new Promise((resolve, reject) => {
			if (existsSync(targetPath)) {
				reject(new Error('Create checkpoint failed: target path exists'));
				return;
			}
			// Create parent directories as needed (a throw here rejects the promise),
			// then hand off to the native worker synchronously so it registers its
			// in-flight operation before this call returns.
			mkdirSync(dirname(targetPath), { recursive: true });
			this.store.db.createCheckpoint(resolve, reject, targetPath);
		});
	}

	/**
	 * Compacts the entire key range of the database synchronously.
	 * This triggers manual compaction which removes tombstones and reclaims space.
	 *
	 * On a read-only database this validates its arguments and then returns
	 * without compacting, rather than throwing.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.compactSync();
	 * ```
	 */
	compactSync(options?: CompactOptions): void {
		return this.store.compactSync(options);
	}

	/**
	 * Returns the list of column families in the RocksDB database.
	 */
	get columns(): string[] {
		return this.store.db.columns;
	}

	/**
	 * The compression currently in effect for this database's column family, read
	 * live from RocksDB, as `{ algorithm, level? }`. `algorithm` is a friendly
	 * name (e.g. `'lz4'`, `'zstd'`, `'none'`); `level` is present only when a
	 * non-default compression level is set. The database must be open. Defaults to
	 * LZ4 when the native build supports it.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/db', { compression: { algorithm: 'zstd', level: 3 } });
	 * db.compression; // { algorithm: 'zstd', level: 3 }
	 * ```
	 */
	get compression(): CompressionInfo {
		return this.store.db.getCompression() as CompressionInfo;
	}

	/**
	 * Dynamically changes the compression algorithm (and optional level) for
	 * this database's column family on an already-open database — no close, no
	 * reopen, and it does not conflict with another handle that already has
	 * this column family open (unlike an explicit open-time `compression`
	 * mismatch). That other handle's live options change too, silently,
	 * without notice; a later explicit reopen of it is compared against the
	 * new value, so a stale request it still holds can then conflict. Backed
	 * by RocksDB's `DB::SetOptions()`, which documents both `compression` and
	 * `blob_compression_type` as mutable column family options.
	 *
	 * This governs only *newly written* files (the next flush and any future
	 * compaction output) going forward; SST and blob files already on disk
	 * keep their existing compression until they are rewritten by a later
	 * compaction. `compact()`'s default options can skip already-bottommost
	 * files; use `compact({ bottommost: true })` to rewrite them under the new
	 * codec. This is the live-mutation counterpart to the open-time
	 * `compression` option — see the README's Compression section for when to
	 * use each.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/db', { compression: 'none' });
	 * db.setCompression({ algorithm: 'zstd', level: 19 });
	 * // new writes are now compressed with zstd; existing SSTs are untouched
	 * // until compacted.
	 * ```
	 */
	setCompression(compression: CompressionOption): void {
		const { compression: algorithm, compressionLevel } = normalizeCompression(compression);
		if (algorithm === undefined) {
			throw new TypeError('setCompression requires a compression algorithm');
		}
		try {
			this.store.db.setCompression(algorithm, compressionLevel);
		} catch (error) {
			// A persist failure can still have applied the change in memory (native
			// flags this via `appliedInMemoryOnly`); resync so a same-instance
			// close()+open() resubmits the live value instead of the stale request.
			if ((error as { appliedInMemoryOnly?: boolean } | null)?.appliedInMemoryOnly) {
				this.syncStoreCompressionFromLive();
			}
			throw error;
		}
		this.syncStoreCompressionFromLive();
	}

	/**
	 * Resyncs the store's cached open-time compression option from the live
	 * database state after `setCompression()`. Also clears
	 * `compressionForAllColumnFamilies`: that flag means "apply this option to
	 * every column family opened for this database", which no longer describes
	 * a live change scoped to a single column family — leaving it set would
	 * restamp every other family with this algorithm on the next
	 * same-instance `close()` + `open()`.
	 *
	 * The flag clear is unconditional (a plain assignment, so it cannot itself
	 * fail) and comes first: a concurrent close racing the live-state read
	 * below throws "Database not open" from the getter, and that read failing
	 * must not also skip the flag clear -- otherwise the same restamp this
	 * method exists to prevent survives on the next open().
	 */
	private syncStoreCompressionFromLive(): void {
		this.store.compressionForAllColumnFamilies = false;
		try {
			this.store.compression = this.compression;
		} catch {
			// Best-effort: nothing left to sync if the database already closed.
		}
	}

	/**
	 * The informational-log settings currently in effect for this database,
	 * read live from RocksDB, as `{ maxLogFileSize, infoLogLevel }`. These are
	 * database-wide settings (not per-column-family): `maxLogFileSize` bounds
	 * each retained `LOG` / `LOG.old.*` file's size (defaults to 16MB, so with
	 * RocksDB's `keep_log_file_num = 5` the total footprint is bounded at
	 * roughly 80MB); `infoLogLevel` is the logging verbosity. The database must
	 * be open.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/db', { maxLogFileSize: 4 * 1024 * 1024 });
	 * db.logOptions; // { maxLogFileSize: 4194304, infoLogLevel: 1 }
	 * ```
	 */
	get logOptions(): LogOptions {
		return this.store.db.getLogOptions() as LogOptions;
	}

	/**
	 * Set global database settings.
	 *
	 * @param options - The options for the database.
	 *
	 * @example
	 * ```typescript
	 * RocksDatabase.config({ blockCacheSize: 1024 * 1024 });
	 * ```
	 */
	static config(options: RocksDatabaseConfig): void {
		config(options);
	}

	/**
	 * Registers a process-wide event listener. Internal events emitted by the
	 * native binding use namespaced keys (e.g. `'transactionLog:warning'`).
	 *
	 * Listeners are not tied to any specific database — they fire for every
	 * matching event emitted in this process. Native lifecycle failures use
	 * `'database:closeFailed'` with `(path, error)` string arguments. The event
	 * reports both completed and incomplete teardowns; an incomplete close can
	 * be retried by `shutdown()` or explicitly deleted by `destroy()`.
	 *
	 * @example
	 * ```typescript
	 * RocksDatabase.on('transactionLog:warning', (warning) => {
	 *   console.warn(warning);
	 * });
	 * ```
	 */
	static on(event: string, callback: (...args: any[]) => void): void {
		addGlobalListener(event, callback);
	}

	/**
	 * Alias for {@link RocksDatabase.on}, mirroring the Node `EventEmitter` API.
	 */
	static addListener(event: string, callback: (...args: any[]) => void): void {
		addGlobalListener(event, callback);
	}

	/**
	 * Removes a previously-registered process-wide event listener. The
	 * callback identity must match the one passed to {@link RocksDatabase.on}.
	 *
	 * @returns `true` if a matching listener was removed.
	 */
	static off(event: string, callback: (...args: any[]) => void): boolean {
		return removeGlobalListener(event, callback);
	}

	/**
	 * Alias for {@link RocksDatabase.off}, mirroring the Node `EventEmitter` API.
	 */
	static removeListener(event: string, callback: (...args: any[]) => void): boolean {
		return removeGlobalListener(event, callback);
	}

	/**
	 * Returns the number of process-wide listeners registered for the given event.
	 */
	static listenerCount(event: string): number {
		return globalListenerCount(event);
	}

	/**
	 * Emits a process-wide event. Mostly intended for tests and as a peer to
	 * {@link RocksDatabase.on} — native code should call `emitGlobalEvent` in
	 * `napi/global_events.h` directly rather than round-tripping through JS.
	 *
	 * @returns `true` if there was at least one listener.
	 */
	static notify(event: string, ...args: any[]): boolean {
		return globalNotify(event, args);
	}

	// committed

	/**
	 * Advances a secondary instance to the primary's current state by tailing
	 * and replaying the primary's MANIFEST and WAL. A secondary does not see
	 * the primary's writes until this (or {@link catchUpWithPrimarySync}) is
	 * called. Concurrent reads through this handle remain safe while the
	 * catch-up runs.
	 *
	 * Only valid on a database opened with the `secondaryPath` option; throws
	 * with code `ERR_NOT_SECONDARY` otherwise.
	 *
	 * Advances the **database** view only. Against a cross-process primary,
	 * transaction-log reads keep serving the stores discovered at open (a store
	 * the primary creates later, and its appends, need a reopen); a primary in
	 * the same process shares the store registry, so its stores and appends are
	 * visible immediately. Either way a log entry can describe data this
	 * handle's database view does not have yet — the log write completes before
	 * the RocksDB commit for every writer, so consumers must tolerate the log
	 * leading the database.
	 *
	 * Await one call before starting the next: the replay holds a libuv worker
	 * for its whole duration and concurrent calls queue on a per-database mutex
	 * while holding theirs, so overlapping catch-ups on a backlogged follower
	 * can exhaust the default four-thread pool and stall unrelated I/O.
	 */
	catchUpWithPrimary(): Promise<void> {
		return new Promise((resolve, reject) => this.store.db.catchUpWithPrimary(resolve, reject));
	}

	/**
	 * Synchronous version of {@link catchUpWithPrimary}. The replay runs on the
	 * JS thread, so prefer the async form unless the caller is already blocking.
	 */
	catchUpWithPrimarySync(): void {
		this.store.db.catchUpWithPrimarySync();
	}

	/**
	 * Closes every handle to this database's path and deletes it. Throws without
	 * changing anything when called from JavaScript that a synchronous call on
	 * the same database runs on this thread, which it would wait for forever.
	 */
	destroy(): void {
		this.store.db.destroy(this.store.readOnly);
	}

	async drop(): Promise<void> {
		return new Promise((resolve, reject) => {
			this.store.db.drop(resolve, reject);
		});
	}

	dropSync(): void {
		return this.store.db.dropSync();
	}

	get encoder(): Encoder | null {
		return this.store.encoder;
	}

	/**
	 * Flushes the underlying database by performing a commit or clearing any buffered operations.
	 *
	 * On a read-only database this is a no-op: the options bag is still validated, but the
	 * returned promise resolves without flushing rather than rejecting.
	 *
	 * @param options - Flush options; see {@link FlushOptions.allowWriteStall} before relying on
	 * this resolving promptly under write pressure.
	 * @return {void} Does not return a value.
	 */
	flush(options?: FlushOptions): Promise<void> {
		return new Promise((resolve, reject) => this.store.db.flush(resolve, reject, options));
	}

	/**
	 * Synchronously flushes the underlying database by performing a commit or clearing any buffered operations.
	 *
	 * The default `allowWriteStall: false` wait is taken on the JS thread here, so it freezes the
	 * event loop rather than parking a libuv worker — a larger blast radius than {@link flush}, not
	 * a smaller one.
	 *
	 * On a read-only database this validates its options and then returns without flushing, rather
	 * than throwing.
	 *
	 * @param options - Flush options; see {@link FlushOptions.allowWriteStall}.
	 * @return {void} Does not return a value.
	 */
	flushSync(options?: FlushOptions): void {
		return this.store.db.flushSync(options);
	}

	/**
	 * Syncs the write-ahead log to stable storage (`DB::SyncWAL`), so every WAL-backed write
	 * committed before the call survives a power loss afterwards. Unlike {@link flush} it writes
	 * no SST file and never stalls writers. Not covered: writes that skipped the WAL
	 * (`disableWAL`), and transaction-log files, which keep their own durability. Runs on the
	 * libuv threadpool; RocksDB serializes concurrent syncs of one WAL, so keep one in flight
	 * per database rather than parking pool workers on a queue of them.
	 *
	 * On a read-only database the returned promise resolves without syncing.
	 */
	syncWal(): Promise<void> {
		return new Promise((resolve, reject) => this.store.db.syncWal(resolve, reject));
	}

	/**
	 * {@link syncWal} on the calling thread, for code that must make earlier writes durable before
	 * its next step and cannot await. It blocks the event loop for one fsync of each live WAL file
	 * holding unsynced writes, after any WAL sync already running on another thread. It does not
	 * wait for a write stall, a flush or a compaction, and has no timeout: a failing or saturated
	 * disk holds it for as long as that fsync takes. Writes made with `disableWAL` are not covered.
	 * Throws when the sync fails or the database is closed or closing.
	 *
	 * On a read-only database it returns without syncing.
	 */
	syncWalSync(): void {
		this.store.db.syncWalSync();
	}

	/**
	 * Returns the most recent {@link BackgroundError} observed on this database, or
	 * `null` when none has occurred. The `'error'` event is the push counterpart;
	 * this is the pull equivalent for on-demand checks (e.g. a health probe) and
	 * for catching an error that fired after open but before a listener was
	 * attached. (A background error that occurs *during* the initial open is a
	 * narrow startup window not yet captured, addressed separately.)
	 *
	 * Purely historical — it is not cleared by a successful {@link RocksDatabase.resume}.
	 * When the returned error's `writesDisabled` is `true`, writes are stopped
	 * until recovery.
	 *
	 * @example
	 * ```typescript
	 * const err = db.getLastError();
	 * if (err?.writesDisabled) {
	 *   // ...free disk space...
	 *   db.resume();
	 * }
	 * ```
	 */
	getLastError(): BackgroundError | null {
		return this.store.db.getLastError();
	}

	/**
	 * Sets or clears the last background error, mirroring the Win32
	 * `SetLastError`/`GetLastError` pair. Pass `null` (or no argument) to **reset**
	 * it — {@link RocksDatabase.getLastError} then returns `null` and no event
	 * fires; this is the intended way to clear the error after handling or
	 * recovering it (e.g. after {@link RocksDatabase.resume}). Pass an object to
	 * set it: it is stored and the `'error'` event fires with the reconstructed
	 * {@link BackgroundError}. `type` defaults to `'background'`.
	 *
	 * @example
	 * ```typescript
	 * db.resume();
	 * db.setLastError(null); // recovered — clear the historical error
	 * ```
	 */
	setLastError(error?: BackgroundErrorOptions | null): void {
		if (error == null) {
			return this.store.db.setLastError(null);
		}
		// Fill the fields the BackgroundError type declares as required so a partial
		// input (e.g. just `{ message }`) never yields an error with `undefined`
		// severity/severityName/writesDisabled. severityName and writesDisabled
		// derive from severity unless the caller supplied them explicitly.
		const severity = error.severity ?? 0;
		return this.store.db.setLastError({
			...error,
			type: error.type ?? 'background',
			severity,
			severityName: error.severityName ?? backgroundErrorSeverityName(severity),
			writesDisabled: error.writesDisabled ?? severity >= 2,
		});
	}

	/**
	 * Attempts to recover the database from a background error by calling
	 * RocksDB's `DB::Resume()`. When a write fails at the filesystem level (e.g. a
	 * full disk), RocksDB stops accepting writes and this database emits an
	 * {@link BackgroundError} via the `'error'` event. Call `resume()` after the
	 * underlying condition has cleared — e.g. once disk space has been freed. On
	 * success writes are accepted again; on failure (the condition has not
	 * actually cleared) it throws and the database stays read-only. A no-op on a
	 * healthy database.
	 *
	 * Runs synchronously and may briefly block, since recovery can re-flush
	 * memtables.
	 *
	 * @example
	 * ```typescript
	 * db.on('error', (err) => {
	 *   if (err.writesDisabled) {
	 *     // ...free disk space...
	 *     db.resume();
	 *   }
	 * });
	 * ```
	 */
	resume(): void {
		return this.store.db.resume();
	}

	// flushed

	/**
	 * Gets a RocksDB database property as an integer.
	 *
	 * @param propertyName - The name of the property to retrieve (e.g., 'rocksdb.num-blob-files').
	 * @returns The property value as a number.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const blobFiles = db.getDBIntProperty('rocksdb.num-blob-files');
	 * const numKeys = db.getDBIntProperty('rocksdb.estimate-num-keys');
	 * ```
	 */
	getDBIntProperty(propertyName: string): number | undefined {
		return this.store.db.getDBIntProperty(propertyName);
	}

	/**
	 * Gets a RocksDB database property as a string.
	 *
	 * @param propertyName - The name of the property to retrieve (e.g., 'rocksdb.levelstats').
	 * @returns The property value as a string.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const levelStats = db.getDBProperty('rocksdb.levelstats');
	 * const stats = db.getDBProperty('rocksdb.stats');
	 * ```
	 */
	getDBProperty(propertyName: string): string | undefined {
		return this.store.db.getDBProperty(propertyName);
	}

	/**
	 * Whether RocksDB is currently applying write backpressure to this database —
	 * either delaying (rate-limiting) or fully stopping writes. This is the
	 * authoritative, live pull counterpart to the `'writeStall'`
	 * [event](../README.md#event-writestall): the event pushes per-column-family
	 * transitions (and is rate-limited), while this reads the current state on
	 * demand and can never be stale.
	 *
	 * The write controller is database-wide (shared across every column family),
	 * so this reflects the database as a whole, not a single column family — a
	 * stall triggered by any column family stops writes for all of them. Reads
	 * `rocksdb.is-write-stopped` and `rocksdb.actual-delayed-write-rate`.
	 *
	 * @example
	 * ```typescript
	 * db.on('writeStall', (cf) => {
	 * 	if (db.isWriteStalled()) log.warn(`writes throttled/blocked (triggered by ${cf})`);
	 * });
	 * ```
	 */
	isWriteStalled(): boolean {
		return (
			this.getDBIntProperty('rocksdb.is-write-stopped') === 1 ||
			(this.getDBIntProperty('rocksdb.actual-delayed-write-rate') ?? 0) > 0
		);
	}

	/**
	 * Retrieves the estimated number of keys in the database. This is an alias
	 * for `db.estimateCount().count`; use `estimateCount()` for range support
	 * and a confidence indicator.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const estimated = db.getEstimatedKeyCount();
	 * console.log(estimated);
	 * ```
	 */
	getEstimatedKeyCount(): number {
		return this.getDBIntProperty('rocksdb.estimate-num-keys') ?? 0;
	}

	/**
	 * Estimates the number of keys in the database, or within a key range,
	 * returning `{ count, confidence }`. Unlike `getKeysCount()`, this never
	 * iterates: the estimate is derived from RocksDB statistics (memtable
	 * stats plus approximate SST sizes converted through the entry density of
	 * the SSTs overlapping the range), so its cost scales with the number of
	 * SSTs overlapping the range rather than the number of keys — though
	 * reading table properties for cold files can do I/O through the table
	 * cache, and a start-only range does the work of its complement below
	 * `start`. Accuracy improves with range size. Resolution is bounded by SST
	 * data-block granularity, so tiny ranges may over-report or report zero for
	 * present keys; low `confidence` is the signal. Recently deleted or
	 * overwritten entries may be counted until compaction. An inverted range
	 * (`start` >= `end`) returns `{ count: 0, confidence: 1 }`.
	 *
	 * `confidence` is a heuristic 0–1 trust indicator (1 only when exact) —
	 * see `CountEstimate`. Estimates always reflect committed state; writes
	 * pending in a transaction are not included.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const { count, confidence } = db.estimateCount({ start: 'a', end: 'z' });
	 * ```
	 */
	estimateCount(options?: CountEstimateOptions): CountEstimate {
		return this.store.estimateCount(options);
	}

	/**
	 * Creates a `CountEstimator` for progressively refining a range count
	 * estimate while iterating the range: report progress with
	 * `advance(lastKey, count)` (e.g. once per page of results) and
	 * `estimate()` returns the exact traversed count plus a calibrated
	 * estimate of the remainder, converging toward the exact total. Call
	 * `finish()` when traversal completes to make `estimate()` exact.
	 *
	 * @example
	 * ```typescript
	 * const estimator = db.createCountEstimator({ start: 'a', end: 'z' });
	 * let lastKey;
	 * let pageSize = 0;
	 * for (const { key } of db.getRange({ start: 'a', end: 'z', limit: 25 })) {
	 *   lastKey = key;
	 *   pageSize++;
	 * }
	 * estimator.advance(lastKey, pageSize);
	 * const { count, confidence } = estimator.estimate();
	 * ```
	 */
	createCountEstimator(options?: CountEstimatorOptions): CountEstimator {
		return new CountEstimator(this.store, options);
	}

	/**
	 * Returns the current timestamp as a monotonically increasing timestamp in
	 * milliseconds represented as a decimal number.
	 *
	 * @returns The current monotonic timestamp in milliseconds.
	 */
	getMonotonicTimestamp(): number {
		return this.store.db.getMonotonicTimestamp();
	}

	/**
	 * Returns a number representing a unix timestamp of the oldest unreleased
	 * snapshot.
	 *
	 * @returns The oldest snapshot timestamp.
	 */
	getOldestSnapshotTimestamp(): number {
		return this.store.db.getOldestSnapshotTimestamp();
	}

	/**
	 * Gets a RocksDB statistic.
	 *
	 * @param statName - The name of the statistic to retrieve.
	 * @returns The statistic value.
	 */
	getStat(statName: string): RocksDBStat {
		return this.store.db.getStat(statName);
	}

	/**
	 * Gets the RocksDB statistics. The RocksDB ticker/histogram stats require
	 * statistics to be enabled, but the result always includes a summarized,
	 * aggregate set of `txnlog.*` keys (across all of this database's transaction
	 * logs), regardless of whether statistics are enabled. For detailed per-log
	 * statistics, including memory-map usage, use `log.getStats()` on the log
	 * returned by {@link RocksDatabase#useLog}.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const stats = db.getStats();
	 * stats['txnlog.totalSizeBytes']; // bytes across all transaction logs
	 * ```
	 */
	getStats(all?: false): StatsDefault;
	getStats(all: true): StatsAll;
	getStats(all = false): StatsDefault | StatsAll {
		return all ? this.store.db.getStats(true) : this.store.db.getStats(false);
	}

	/**
	 * Gets or creates a buffer that can be shared across worker threads.
	 *
	 * @param key - The key to get or create the buffer for.
	 * @param defaultBuffer - The default buffer to copy and use if the buffer
	 * does not exist.
	 * @param [options] - The options for the buffer.
	 * @param [options.callback] - A optional callback that receives
	 * key-specific events.
	 * @returns An `ArrayBuffer` that is internally backed by a shared block of
	 * memory. The buffer also has `notify()` and `cancel()` methods that can be
	 * used to notify the specified `options.callback`.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const buffer = db.getUserSharedBuffer('foo', new ArrayBuffer(10));
	 */
	getUserSharedBuffer(
		key: Key,
		defaultBuffer: ArrayBuffer,
		options?: UserSharedBufferOptions
	): ArrayBufferWithNotify {
		return this.store.getUserSharedBuffer(key, defaultBuffer, options);
	}

	/**
	 * Returns whether the database has a lock for the given key.
	 *
	 * @param key - The key to check.
	 * @returns `true` if the database has a lock for the given key, `false`
	 * otherwise.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.hasLock('foo'); // false
	 * db.tryLock('foo', () => {});
	 * db.hasLock('foo'); // true
	 * ```
	 */
	hasLock(key: Key): boolean {
		return this.store.hasLock(key);
	}

	async ifNoExists(_key: Key): Promise<void> {
		//
	}

	/**
	 * Checks the process-global verification table for a fresh version match
	 * on `key`. Returns `true` when the table currently records `version`. Use
	 * this as a fast cache-freshness check before falling back to a full read:
	 *
	 * ```typescript
	 * if (db.verifyVersion(key, cachedEntry.version)) {
	 *   return cachedEntry.value;
	 * }
	 * const value = db.getSync(key);
	 * db.populateVersion(key, extractVersion(value));
	 * ```
	 */
	verifyVersion(key: Key, version: number): boolean {
		return this.store.verifyVersion(key, version);
	}

	/**
	 * Seeds the verification-table slot for `key` with `version`. Has no
	 * effect if the slot is currently lock-tagged or if the verification
	 * table is disabled.
	 */
	populateVersion(key: Key, version: number): void {
		this.store.populateVersion(key, version);
	}

	/**
	 * Returns whether the database is open.
	 *
	 * @returns `true` if the database is open, `false` otherwise.
	 */
	isOpen(): boolean {
		return this.store.isOpen();
	}

	/**
	 * Lists all transaction log names.
	 *
	 * @returns an array of transaction log names.
	 */
	listLogs(): string[] {
		return this.store.listLogs();
	}

	/**
	 * The name of the database's column family.
	 */
	get name(): string {
		return this.#name;
	}

	/**
	 * Whether the database is open in readonly mode. Also `true` for a
	 * secondary instance (see {@link secondaryPath}), which is read-only by
	 * construction.
	 */
	get readOnly(): boolean {
		return this.store.readOnly;
	}

	/**
	 * The secondary instance's workspace directory when the database was opened
	 * as a secondary (a read-only follower of a live primary — see the
	 * `secondaryPath` open option), or `undefined` for a regular or plain
	 * read-only open.
	 */
	get secondaryPath(): string | undefined {
		return this.store.secondaryPath;
	}

	/**
	 * Sugar method for opening a database.
	 *
	 * @param pathOrStore - The filesystem path to the database or a custom store.
	 * @param options - The options for the database.
	 * @returns A new RocksDatabase instance.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * ```
	 */
	static open(pathOrStore: string | Store, options?: RocksDatabaseOptions): RocksDatabase {
		return new RocksDatabase(pathOrStore, options).open();
	}

	/**
	 * Opens the database. This function returns immediately if the database is
	 * already open.
	 *
	 * @returns A new RocksDatabase instance.
	 *
	 * @example
	 * ```typescript
	 * const db = new RocksDatabase('/path/to/database');
	 * db.open();
	 * ```
	 */
	open(): RocksDatabase {
		const { store } = this;

		if (store.open()) {
			// already open
			return this;
		}

		store.db.setDefaultValueBuffer(VALUE_BUFFER);
		store.db.setDefaultKeyBuffer(KEY_BUFFER);
		store.db.setIteratorState(ITERATOR_STATE_BUFFER);

		/**
		 * The encoder initialization precedence is:
		 * 1. encoder.Encoder
		 * 2. encoder.encode()
		 * 3. encoding === `msgpack`
		 * 4. encoding === `ordered-binary`
		 * 5. encoder.writeKey()
		 */
		let EncoderClass: EncoderFunction | undefined = store.encoder?.Encoder;
		if (store.encoding === false) {
			store.encoder = null;
			EncoderClass = undefined;
		} else if (typeof EncoderClass === 'function') {
			store.encoder = null;
		} else if (
			typeof store.encoder?.encode !== 'function' &&
			(!store.encoding || store.encoding === 'msgpack')
		) {
			store.encoding = 'msgpack';
			EncoderClass = MsgpackEncoder;
		}

		if (EncoderClass) {
			const opts: Record<string, any> = {
				copyBuffers: true,
				freezeData: store.freezeData,
				randomAccessStructure: store.randomAccessStructure,
			};
			const { sharedStructuresKey } = store;
			if (sharedStructuresKey) {
				opts.getStructures = (): any => {
					const buffer = this.getBinarySync(sharedStructuresKey);
					return buffer && store.decoder?.decode
						? store.decoder.decode(buffer as BufferWithDataView)
						: undefined;
				};
				opts.saveStructures = (
					structures: any,
					isCompatible: boolean | ((existingStructures: any) => boolean)
				) => {
					return this.transactionSync(
						(txn: Transaction, _attempt: number) => {
							// note: we need to get a fresh copy of the shared structures,
							// so we don't want to use the transaction's getBinarySync()
							const existingStructuresBuffer = this.getBinarySync(sharedStructuresKey);
							const existingStructures =
								existingStructuresBuffer && store.decoder?.decode
									? store.decoder.decode(existingStructuresBuffer as BufferWithDataView)
									: undefined;
							if (typeof isCompatible == 'function') {
								if (!isCompatible(existingStructures)) {
									return false;
								}
							} else if (existingStructures && existingStructures.length !== isCompatible) {
								return false;
							}
							txn.putSync(sharedStructuresKey, structures);
						},
						{ retryOnBusy: true }
					);
				};
			}
			store.encoder = new EncoderClass({ ...opts, ...store.encoder });
			store.decoder = store.encoder;
		} else if (typeof store.encoder?.encode === 'function') {
			if (!store.decoder) {
				store.decoder = store.encoder;
			}
		} else if (store.encoding === 'ordered-binary') {
			store.encoder = { readKey: orderedBinary.readKey, writeKey: orderedBinary.writeKey };
			store.decoder = store.encoder;
		}

		if (typeof store.encoder?.writeKey === 'function' && !store.encoder?.encode) {
			// define a fallback encode method that uses writeKey to encode values
			store.encoder = {
				...store.encoder,
				encode: (value: any, _mode?: number): Buffer => {
					const bytesWritten = store.writeKey(value, store.encodeBuffer, 0);
					return store.encodeBuffer.subarray(0, bytesWritten);
				},
				copyBuffers: true,
			};
		}

		if (store.encoder) {
			store.encoder.name = this.#name;
		}

		if (store.decoder && store.decoder.needsStableBuffer !== true) {
			store.decoderCopies = true;
		}

		if (store.decoder?.readKey && !store.decoder.decode) {
			store.decoder.decode = (buffer: BufferWithDataView): any => {
				if (store.decoder?.readKey) {
					// Only the shared value buffer carries `end`; a buffer of its own (getBinary(),
					// getMany()) is exactly the value.
					return store.decoder.readKey(buffer, 0, buffer.end ?? buffer.length);
				}
				return buffer;
			};
			store.decoderCopies = true;
		}

		return this;
	}

	/**
	 * Returns the path to the database.
	 */
	get path(): string {
		return this.store.path;
	}

	/**
	 * Purges transaction logs.
	 *
	 * By default returns the paths of the deleted log files. Pass
	 * `includeEntryCounts: true` to instead return, for each deleted file, its
	 * path and the number of entries it held (`{ path, entries }`).
	 */
	purgeLogs(options: PurgeLogsOptions & { includeEntryCounts: true }): PurgedLog[];
	purgeLogs(options?: PurgeLogsOptions & { includeEntryCounts?: false }): string[];
	purgeLogs(options?: PurgeLogsOptions): string[] | PurgedLog[];
	purgeLogs(options?: PurgeLogsOptions): string[] | PurgedLog[] {
		return this.store.db.purgeLogs(options);
	}

	/**
	 * The status of the database.
	 */
	get status(): 'open' | 'closed' {
		return this.store.isOpen() ? 'open' : 'closed';
	}

	/**
	 * Executes all operations in the callback as a single transaction.
	 *
	 * @param callback - A async function that receives the transaction as an argument.
	 * @returns A promise that resolves the `callback` return value.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.transaction(async (txn) => {
	 *   await txn.put('key', 'value');
	 * });
	 * ```
	 */
	async transaction<T>(
		callback: TransactionCallback<T>,
		options?: TransactionOptions
	): Promise<T | void> {
		if (typeof callback !== 'function') {
			throw new TypeError('Callback must be a function');
		}

		const maxRetries = resolveMaxRetries(options?.maxRetries);
		// A coordinated retry waits for the conflict to clear only to retry; with retries off, fail now.
		const txn = new Transaction(
			this.store,
			options?.retryOnBusy === false && options.coordinatedRetry
				? { ...options, coordinatedRetry: false }
				: options
		);
		let result: T | PromiseLike<T>;

		this.notify('begin-transaction');

		for (let attempt = 1; attempt <= maxRetries; attempt++) {
			try {
				result = await callback(txn, attempt);
			} catch (callbackErr) {
				return this.#abortTransaction(txn, callbackErr);
			}

			let commitResult: typeof RETRY_NOW | void;
			try {
				commitResult = await txn.commit();
			} catch (commitErr) {
				if (commitErr instanceof TransactionAlreadyAbortedError) {
					return;
				}
				if (
					commitErr instanceof TransactionRetryableError &&
					(options?.retryOnBusy ?? (commitErr.hasLog || commitErr.refusedBeforeLog)) &&
					attempt < maxRetries
				) {
					// retry the transaction (native reset gave it a fresh snapshot; re-run the body)
					continue;
				}

				this.#abandonTransaction(txn, commitErr);
				return;
			}

			if (commitResult !== RETRY_NOW) {
				return result;
			}
			// coordinatedRetry: the conflict resolved, retry immediately — but only
			// if attempts remain. On the final attempt a RETRY_NOW must not fall
			// out of the loop silently (that would resolve undefined and leave the
			// transaction un-aborted); abandon it like an exhausted ERR_BUSY retry.
			if (attempt >= maxRetries) {
				this.#abandonTransaction(
					txn,
					new Error(`Transaction did not commit after ${maxRetries} coordinated retries`)
				);
				return;
			}
		}
	}

	/**
	 * Executes all operations in the callback as a single transaction.
	 *
	 * @param callback - A function that receives the transaction as an
	 * argument. If the callback return promise-like value, it is awaited
	 * before committing the transaction. Otherwise, the callback is treated as
	 * synchronous.
	 * @returns The `callback` return value.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.transaction(async (txn) => {
	 *   await txn.put('key', 'value');
	 * });
	 * ```
	 */
	transactionSync<T>(
		callback: TransactionCallback<T>,
		options?: TransactionOptions
	): T | PromiseLike<T> | void {
		if (typeof callback !== 'function') {
			throw new TypeError('Callback must be a function');
		}

		const maxRetries = resolveMaxRetries(options?.maxRetries);

		const isRetryable = (err: Error | unknown, attempt: number) => {
			if (!(
				err instanceof TransactionRetryableError &&
				(options?.retryOnBusy ?? (err.hasLog || err.refusedBeforeLog)) &&
				attempt < maxRetries
			)) {
				return false;
			}
			const kind = txn.lastConflictKind();
			if (kind === ConflictKind.intentBeforeLog || kind === ConflictKind.intentAfterLog) {
				// commitSync() refuses rather than parks on an older holder's write intent. Back off so a
				// holder on another thread can finish; one on this event loop cannot until this returns.
				Atomics.wait(backoffCell, 0, 0, Math.min(2 ** attempt, 50));
			}
			return true;
		};

		// One transaction across attempts, as transaction() does: the native reset after a retryable
		// commit failure keeps its transaction-log batch write-once.
		const txn = new Transaction(this.store, options);
		const runAttempt = (attempt: number): T | PromiseLike<T> | void => {
			let result: T | PromiseLike<T>;

			try {
				result = callback(txn, attempt);
			} catch (callbackErr) {
				return this.#abortTransaction(txn, callbackErr);
			}

			// despite being 'sync', we need to support async operations
			if (typeof (result as PromiseLike<T>)?.then === 'function') {
				return (result as PromiseLike<T>).then(
					(value: T | undefined) => {
						try {
							txn.commitSync();
							return value;
						} catch (commitErr) {
							if (commitErr instanceof TransactionAlreadyAbortedError) {
								return;
							}
							if (isRetryable(commitErr, attempt)) {
								return runAttempt(attempt + 1) as PromiseLike<T>;
							}
							this.#abandonTransaction(txn, commitErr);
						}
					},
					(callbackErr: unknown) => this.#abortTransaction(txn, callbackErr)
				) as PromiseLike<T>;
			}

			try {
				txn.commitSync();
				return result;
			} catch (commitErr) {
				if (commitErr instanceof TransactionAlreadyAbortedError) {
					return;
				}
				if (isRetryable(commitErr, attempt)) {
					return runAttempt(attempt + 1);
				}
				this.#abandonTransaction(txn, commitErr);
			}
		};

		this.notify('begin-transaction');
		return runAttempt(1);
	}

	#abortTransaction(txn: Transaction, callbackErr: Error | unknown): void {
		// either a user error or a already aborted/committed error
		try {
			// in the event of a user error, we need to abort the transaction
			txn.abort();
		} catch (abortErr) {
			if (abortErr instanceof TransactionAlreadyAbortedError) {
				return;
			}
		}
		// rethrow the user error
		throw callbackErr;
	}

	#abandonTransaction(txn: Transaction, commitErr: Error | unknown): void {
		try {
			txn.abort();
		} catch (abortErr) {
			if (
				abortErr instanceof TransactionAbandonedError ||
				abortErr instanceof TransactionAbortUnresolvedError
			) {
				throw abortErr;
			}
		}

		// rethrow the original error
		throw commitErr;
	}

	/**
	 * Attempts to acquire a lock for a given key. If the lock is available,
	 * the function returns `true` and the optional callback is never called.
	 * If the lock is not available, the function returns `false` and the
	 * callback is queued until the lock is released.
	 *
	 * @param key - The key to lock.
	 * @param onUnlocked - A callback to call when the lock is released.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.tryLock('foo', () => {
	 *   console.log('lock acquired');
	 * });
	 * ```
	 * @returns `true` if the lock was acquired, `false` otherwise.
	 */
	tryLock(key: Key, onUnlocked?: () => void): boolean {
		return this.store.tryLock(key, onUnlocked);
	}

	/**
	 * Releases the lock on the given key and calls any queued `onUnlocked`
	 * callback handlers.
	 *
	 * @param key - The key to unlock.
	 * @returns `true` if the lock was released or `false` if the lock did not
	 * exist.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * db.tryLock('foo', () => {});
	 * db.unlock('foo'); // returns `true`
	 * db.unlock('foo'); // already unlocked, returns `false`
	 * ```
	 */
	unlock(key: Key): void {
		return this.store.unlock(key);
	}

	/**
	 * Returns a `RocksDatabase` bound to the `name` column family of this same
	 * database, opening (and creating, if missing) the column family on first
	 * use. This is a factory — create-and-open sugar — not a stateful switch: the
	 * returned view is an independent instance whose own reads/writes target its
	 * column family, while sharing the underlying database (so a transaction,
	 * backup, or checkpoint still spans every column family). Because the view
	 * opens its own handle, this database need not itself be open — a discarded
	 * parent (`new RocksDatabase(path).use('events')`) still yields a valid,
	 * opened view.
	 *
	 * Get-or-create, backed by a weak cache: `db.use('events') === db.use('events')`
	 * while the view is still referenced **and open**, and calling with this
	 * database's own column-family name returns `this`. A view that has been
	 * closed (or garbage-collected — the cache does not pin it) is transparently
	 * recreated on the next `use()`. Views are independent handles: closing this
	 * database does not close them, and vice versa — the underlying database
	 * stays open until every handle is closed or collected.
	 *
	 * The view's store is derived by {@link Store#createColumnFamilyStore}, which
	 * builds an independent store of the same class with its own codec state (so
	 * views never share a mutable encoder/decoder) and inherits the options this
	 * store was constructed with, except `createColumnFamilies`; pass `options`
	 * to override them for this column family. A database configured with a pre-constructed encoder/decoder
	 * instance cannot derive views (its state would be shared) — use an encoder
	 * factory (`{ Encoder }`) or a named `encoding`, or override
	 * `createColumnFamilyStore` on a custom `Store`.
	 *
	 * @param name - The column family name.
	 * @param options - Options for the column family, overriding inherited ones.
	 * @returns A `RocksDatabase` bound to the column family.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * const events = db.use('events');
	 * await events.put('e1', payload);
	 * await db.put('k', 'v'); // default column family, unaffected
	 * ```
	 */
	use(name: string, options?: RocksDatabaseOptions): RocksDatabase {
		if (typeof name !== 'string' || name === '') {
			throw new TypeError('Column family name must be a non-empty string');
		}
		// This database is already bound to its own column family; return it
		// (opened, honoring the create-and-open contract). `options` are ignored
		// here — a bound column family cannot be reconfigured through `use()`.
		if (name === this.#name) {
			return this.open();
		}

		const cached = this.#columnFamilies.get(name)?.deref();
		if (cached !== undefined && cached.isOpen()) {
			return cached;
		}

		// The store owns view derivation (`createColumnFamilyStore`): it builds an
		// independent store of the right class with its own codec state, so views
		// never share a mutable encoder/decoder. See Store#createColumnFamilyStore.
		const columnFamily = new RocksDatabase(this.store.createColumnFamilyStore(name, options));
		columnFamily.open();
		this.#columnFamilies.set(name, new WeakRef(columnFamily));
		this.#columnFamilyRegistry.register(columnFamily, name);
		return columnFamily;
	}

	/**
	 * Excecutes a function using a thread-safe lock to ensure mutual
	 * exclusion.
	 *
	 * @param callback - A callback to call when the lock is acquired.
	 * @returns A promise that resolves when the lock is acquired.
	 *
	 * @example
	 * ```typescript
	 * const db = RocksDatabase.open('/path/to/database');
	 * await db.withLock(async (waited) => {
	 *   console.log('lock acquired', waited);
	 * });
	 * ```
	 */
	withLock(key: Key, callback: () => void | Promise<void>): Promise<void> | undefined {
		return this.store.withLock(key, callback);
	}
}
