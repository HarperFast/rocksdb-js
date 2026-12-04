import type { BackupInfo, BackupOptions, RestoreOptions } from './backup.ts';
import type { RangeOptions } from './dbi.ts';
import type { BufferWithDataView, Key } from './encoding.ts';
import type { StatsAll, StatsDefault, StatsHistogramData } from './stats.ts';
import type { StoreContext } from './store.ts';
import type { TransactionLogStoreValidation } from './validate-transaction-log.ts';
export type {
	GetStatsMethod,
	StatsAll,
	StatsAllExtras,
	StatsBasics,
	StatsCurated,
	StatsCuratedExtras,
	StatsDefault,
	StatsHistogramData,
	StatsValue,
} from './stats.ts';
import { execSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isMainThread } from 'node:worker_threads';

/**
 * The `Error` subclass passed to `'error'` event listeners and returned by
 * `db.getLastError()` when RocksDB reports a background error (e.g. a write
 * failing at the filesystem level). A real `Error` instance (`instanceof Error`
 * and `instanceof BackgroundError` both hold) with the fields below. Only a
 * hard-or-worse error (`writesDisabled`) stops writes; a soft error is
 * auto-recoverable. When `writesDisabled` is `true` and the underlying condition
 * has cleared, call {@link RocksDatabase.resume}. See HarperFast/rocksdb-js#730.
 *
 * The runtime constructor is defined natively and exported as
 * {@link BackgroundError}; the same name is both a value (for `instanceof`) and
 * this instance type.
 *
 * @example
 * ```typescript
 * db.on('error', (err: BackgroundError) => {
 *   if (err.writesDisabled) console.error(`writes disabled: ${err.message}`);
 * });
 * ```
 */
export interface BackgroundError extends Error {
	/** Always `'BackgroundError'`. */
	name: string;
	/** Discriminator for the error class; always `'background'` here. */
	type: string;
	/**
	 * The RocksDB `Status::Severity` as a number: 1 soft, 2 hard, 3 fatal,
	 * 4 unrecoverable.
	 */
	severity: number;
	/** Human-readable severity: `'soft'`, `'hard'`, `'fatal'`, or `'unrecoverable'`. */
	severityName: string;
	/**
	 * Whether RocksDB has disabled writes on the database in response to this
	 * error (severity hard or worse, i.e. `severity >= 2`). Only when `true` is
	 * {@link RocksDatabase.resume} warranted; a soft error auto-recovers and
	 * leaves writes enabled. Distinct from opening the database in read-only
	 * mode — this is RocksDB halting writes after a background failure.
	 */
	writesDisabled: boolean;
	/**
	 * The RocksDB `BackgroundErrorReason` as a number, present when the error
	 * originated from a reason-bearing callback (flush, compaction, etc.).
	 */
	reason?: number;
	/** Human-readable reason, e.g. `'flush'` or `'compaction'`. */
	reasonName?: string;
}

/**
 * The shape accepted by `db.setLastError(...)` to inject or reset a background
 * error. `message` is required; the rest default/omit as with a real error.
 * `type` defaults to `'background'`. Pass `null`/nothing to `setLastError` to
 * clear instead of an object of this shape.
 */
export type BackgroundErrorOptions = {
	message: string;
	severity?: number;
	severityName?: string;
	writesDisabled?: boolean;
	reason?: number;
	reasonName?: string;
	type?: string;
};

export type NativeTransactionOptions = {
	/**
	 * Whether to disable snapshots.
	 *
	 * @default false
	 */
	disableSnapshot?: boolean;

	/**
	 * When `true`, an `IsBusy` conflict at commit time is resolved with the
	 * `RETRY_NOW` sentinel value instead of being rejected. The native layer
	 * may park on a VT slot before resolving, so the JS retry fires only after
	 * the conflicting transaction has committed and released its write intent.
	 *
	 * Use together with `verificationTable: true` on the database.
	 *
	 * @default false
	 */
	coordinatedRetry?: boolean;
};

export type NativeTransaction = {
	id: number;
	new (context: NativeDatabase, options?: NativeTransactionOptions): NativeTransaction;
	abandonWrites(): void;
	abort(): void;
	commit(resolve: (retrySignal?: number) => void, reject: (err: Error) => void): void;
	commitSync(): void;
	// Note that keyLengthOrKeyBuffer can be the length of the key if it was written into the shared buffer, or a direct buffer
	get(
		keyLengthOrKeyBuffer: number | Buffer,
		resolve: (value: Buffer | number) => void,
		reject: (err: Error) => void,
		txnIdIgnored?: number,
		expectedVersion?: number,
		flags?: number
	): number;
	getCount(options?: RangeOptions): number;
	getSync(keyLengthOrKeyBuffer: number | Buffer): Buffer | number | undefined;
	getMany(
		keys: Buffer,
		keyEnds: Int32Array,
		count: number,
		resolve: (result: Buffer) => void,
		reject: (err: Error) => void,
		txnIdIgnored?: number
	): void;
	getManySync(
		keys: Buffer,
		keyEnds: Int32Array,
		count: number,
		flags: number,
		txnIdIgnored?: number
	): Buffer | number;
	getTimestamp(): number;
	lastConflictKind(): number;
	logWritten(): boolean;
	putSync(key: Key, value: Buffer | Uint8Array, txnId?: number): void;
	removeSync(key: Key): void;
	setParkDeadline(deadline: number): void;
	setTimestamp(timestamp?: number): void;
	trimIterators(): void;
	// The transaction holds no napi_ref to its database (#741), so the owning
	// NativeDatabase must be supplied per-call; native rejects a foreign one.
	useLog(name: string | number, jsDatabase: NativeDatabase): TransactionLog;
};

/**
 * A transaction-log memory map. Where `supportsSharedTransactionLogMaps()` is true its `buffer` is
 * normally a SharedArrayBuffer: cloning it shares the read-only mapping, and Node 27+ `Blob` rejects it.
 */
export type LogBuffer = Buffer & {
	dataView: DataView;
	logId: number;
	readonly readableExtent: number;
	size?: number;
};

export type TransactionLogQueryOptions = {
	start?: number;
	end?: number;
	exactStart?: boolean;
	startFromLastFlushed?: boolean;
	readUncommitted?: boolean;
	exclusiveStart?: boolean;
	/**
	 * Stop before this same-log iterator's unread position, including a peeked entry.
	 * Resumes when it advances; a closed iterator no longer bounds this query.
	 * A pull short of the bound throws TransactionLogUntilUnreachedError.
	 * Invalid or foreign-log iterators throw TypeError at query creation.
	 */
	until?: TransactionLogIterator;
	/**
	 * Read every committed entry at or after this position, in log order, whatever its timestamp:
	 * an iterator's `position`, or a position from `getLastCommitted()` or `getStats()`. Cannot be
	 * combined with
	 * `start`, `exactStart`, `exclusiveStart` or `startFromLastFlushed` (TypeError). It must be a
	 * position this log returned: the offset is not checked to be an entry boundary, and any other
	 * value gives undefined results (entries read from the wrong bytes, a CorruptFrameError, or a
	 * reader stuck reporting done). A position past `getStats().lastFlushedPosition` is not
	 * crash-durable, so a caller that keeps positions across a restart must verify the entry it
	 * reads there (for example by its timestamp), and re-anchor when it does not match. A position a
	 * `readUncommitted` read returned inside a transaction that is later aborted reads the rest of
	 * that transaction as committed. One sequence past the newest segment, offset 0, waits for the
	 * writer to reach it.
	 * A position in a purged segment makes the first `next()` throw TransactionLogGapError, or
	 * `query()` throw RangeError while the committed watermark still names that segment (see the
	 * README); re-anchor on either.
	 */
	startPosition?: TransactionLogPosition;
};

export interface TransactionLogIterator extends IterableIterator<TransactionEntry> {
	/** Inspect the next entry without consuming it. A done result is never cached. */
	peek(): IteratorResult<TransactionEntry>;
	/**
	 * The position just after the last entry `next()` returned, to pass as `startPosition` to
	 * resume at the entry after it; before the first entry, where the query started. A peeked entry
	 * moves it only once `next()` returns it, and frames a pull skips without returning do not.
	 * Each read returns a new object.
	 */
	readonly position: TransactionLogPosition;
	/** Permanently end this iterator and release any iterators bounded by it. */
	close(): void;
}

export type TransactionEntry = {
	timestamp: number;
	data: Buffer;
	endTxn: boolean;
};

/**
 * A position within a transaction log, identifying a log file by its sequence
 * number and a byte `offset` within that file.
 */
export type TransactionLogPosition = { sequence: number; offset: number };

/**
 * Where the committed part of a transaction log ends and the last transaction a query returns
 * before that point, returned by {@link TransactionLog.getLastCommitted}. Both parts are from one
 * publication, so they agree with each other.
 */
export type TransactionLogLastCommitted = {
	/** The same position as `getStats().lastCommittedPosition`. */
	endPosition: TransactionLogPosition;
	/**
	 * Where the transaction's first entry is, and its timestamp. Absent until `endPosition` passes a
	 * transaction logged since the process opened the log, and once retention removes its segment. It
	 * follows `endPosition`, so it stays behind while an earlier transaction is still committing.
	 * Without `transactionLogAbortMarkers` it can name a logged transaction that failed to commit,
	 * since a query returns that one too.
	 */
	transaction: { startPosition: TransactionLogPosition; timestamp: number } | undefined;
};

/**
 * A detailed statistics snapshot for a single transaction log store, returned
 * by {@link TransactionLog.getStats}. All sizes are in bytes; timestamps are
 * milliseconds since the Unix epoch.
 *
 * Memory note: `memory.mappedBytes` is virtual address space — the active write
 * file is mapped at the full configured `maxFileSize` on POSIX, so it does not
 * reflect resident memory. `memory.overlayBytes` (POSIX only; 0 on Windows) is
 * the file-backed portion and is the closer proxy for real consumption.
 */
export type TransactionLogStats = {
	name: string;
	path: string;
	fileCount: number;
	currentSequenceNumber: number;
	oldestSequenceNumber: number;
	totalSizeBytes: number;
	currentFileSize: number;
	pendingTransactions: number;
	uncommittedTransactions: number;
	replayGapBytes: number;
	memory: {
		mappedBytes: number;
		overlayBytes: number;
		activeMaps: number;
	};
	nextLogPosition: TransactionLogPosition;
	lastFlushedPosition: TransactionLogPosition;
	lastCommittedPosition: TransactionLogPosition | null;
	/**
	 * The `transaction` of {@link TransactionLog.getLastCommitted}, from the same publication as
	 * `lastCommittedPosition`. Prefer that method when reading it often.
	 */
	lastCommittedTransaction?: TransactionLogPosition & { timestamp: number };
	purge: {
		oldestFileAgeMs: number;
		purgeableFiles: number;
		retainedUnflushedFiles: number;
		retentionPins: number;
		lastPurgeMs: number;
	};
	totals: {
		transactionsWritten: number;
		entriesWritten: number;
		bytesWritten: number;
		rotations: number;
		filesPurged: number;
		bytesPurged: number;
		purgeRuns: number;
		databaseFlushes: number;
		writeFailures: number;
		/** Batches marked aborted (`transactionLogAbortMarkers`). */
		abortsMarked: number;
		/** Abort marker writes or syncs that failed; each leaves its batch unresolved until a retry. */
		abortMarkFailures: number;
		/**
		 * Microseconds logged batches held the committed-read watermark back after their first commit
		 * conflict, until they committed or ended; `pinnedTransactions` counts those batches.
		 */
		watermarkPinnedUs: number;
		pinnedTransactions: number;
	};
	config: {
		maxFileSize: number;
		retentionMs: number;
		maxAgeThreshold: number;
		/**
		 * The three settings above are this log's recorded policy (`transactionLogOptions`) rather
		 * than the database options of the open that loaded it.
		 */
		policyRecorded: boolean;
		/**
		 * Automatic retention is off for this log: its recorded policy cannot be read, it has one and
		 * the database was opened with `transactionLogRetention` off, or a read-only or secondary open
		 * loaded it while a writable handle's `transactionLogOptions` entry for it is not applied yet.
		 */
		retentionHold: boolean;
	};
};

/**
 * Returned by {@link TransactionLog.getPurgeWatermark}. When `known`, `purgedThrough` is at or above
 * every entry key in every file deleted from the log (0 when none was). `known` is false when that
 * cannot be vouched for, such as a log created by a release without the watermark.
 */
export type TransactionLogPurgeWatermark =
	| { known: true; purgedThrough: number }
	| { known: false };

export type TransactionLog = {
	new (db: NativeDatabase, name: string): TransactionLog;
	addEntry(data: Buffer | Uint8Array, txnId?: number): void;
	/**
	 * Whether `other` is the same logical log: the same database identity and log name.
	 * Works after either database closes. A log destroyed and recreated under the same name
	 * still compares equal.
	 * Throws a TypeError when called on a receiver that is not a TransactionLog.
	 */
	equals(other: unknown): boolean;
	getLogFileSize(sequenceId?: number): number;
	getPurgeWatermark(): TransactionLogPurgeWatermark;
	/**
	 * The committed head and the last transaction a query returns before it. Takes no lock (the first
	 * read of a log's committed position in a process seeds it under the log's locks), so it does not
	 * wait for commits, purges or `getStats()`; a commit landing during the read makes it read again.
	 * `undefined` when the log has no open store.
	 */
	getLastCommitted(): TransactionLogLastCommitted | undefined;
	/**
	 * Makes an unknown watermark known at `max(recorded, baseline)` when the log can prove every file
	 * deletion since its record began was recorded; `baseline` must be at or above every key deleted
	 * before that. Leaves a known or unprovable watermark as it is. Returns the resulting watermark.
	 */
	setPurgeBaseline(baseline: number): TransactionLogPurgeWatermark;
	getStats(): TransactionLogStats;
	name: string;
	path: string;
	query(options?: TransactionLogQueryOptions): TransactionLogIterator;
	_currentLogBuffer: WeakRef<LogBuffer> | undefined;
	_findPosition(timestamp: number): number;
	_findExactStart(timestamp: number, span: Float64Array): number;
	_getLastCommittedPosition(): Buffer;
	_getLastFlushed(): number;
	_getMemoryMapOfFile(sequenceId: number): LogBuffer | undefined;
	_lastCommittedPosition: Float64Array;
	_nextLogId(sequenceId: number): number;
	_segmentRemovals(): number;
	_logBuffers: Map<number, WeakRef<LogBuffer>>;
};

/**
 * Shape of options that can be passed to the native iterator constructor for
 * the rare case of advanced RocksDB ReadOptions overrides. Common iterator
 * options are passed via the bitmask `flags` argument instead.
 */
export type NativeIteratorAdvancedOptions = {
	adaptiveReadahead?: boolean;
	asyncIO?: boolean;
	autoReadaheadSize?: boolean;
	backgroundPurgeOnIteratorCleanup?: boolean;
	fillCache?: boolean;
	readaheadSize?: number;
	tailing?: boolean;
};

/**
 * One `transactionLogOptions` entry in native form: `clear` removes the log's recorded policy, and
 * a field left out keeps its recorded value.
 */
export type NativeTransactionLogPolicy = {
	name: string;
	clear?: boolean;
	retentionMs?: number;
	maxSize?: number;
	maxAgeThreshold?: number;
};

/**
 * The compaction filter rules as the native binding reads them. Built by
 * `normalizeCompactionFilter()`.
 */
export interface NativeCompactionFilterOptions {
	expiration: boolean;
	expirationGraceMs: number;
	expirationExcludeFlags: number;
	tombstone: boolean;
	tombstoneRetentionMs: number;
	tombstoneExcludeFlags: number;
	readBlobValues: boolean;
}

/**
 * The result of a single native iterator step. A number value matches one of
 * the `ITERATOR_RESULT_*` constants. The slow-path object is returned when
 * the data does not fit in the shared key/value buffers, or when the decoder
 * needs a stable value buffer.
 */
export type NativeIteratorResult = number | { key: Buffer; value?: Buffer };

export declare class NativeIteratorCls {
	constructor(
		context: StoreContext,
		flags: number,
		startKeyEnd: number,
		endKeyStart: number,
		endKeyEnd: number,
		options?: NativeIteratorAdvancedOptions,
		transactionId?: number
	);
	next(): NativeIteratorResult;
	/** Returns whether the native iterator went back to its transaction's pool. */
	return(): boolean;
	throw(err?: unknown): boolean;
}

export type NativeDatabaseMode = 'optimistic' | 'pessimistic';

export type NativeDatabaseOptions = {
	/**
	 * Memtable arena block size in bytes. Every column family that has been
	 * written holds at least one block charged to the WriteBufferManager, so
	 * with many column families this sets a floor on the manager's usage.
	 * `0` (the default) is automatic: with a WriteBufferManager attached,
	 * `writeBufferManagerSize / 2048` clamped to between 64 KiB and
	 * `min(1 MiB, writeBufferSize / 8)`; without one, RocksDB's own
	 * `min(1 MiB, writeBufferSize / 8)`.
	 */
	arenaBlockSize?: number;
	/**
	 * Bits per key of the whole-key filter written into each SST file (default
	 * `10`, about a 1% false-positive rate); `0` writes no filter. Otherwise
	 * 1 to 100, fractions allowed.
	 */
	bloomFilterBitsPerKey?: number;
	/**
	 * Whether RocksDB hints the operating system that access is random when it
	 * opens a table or blob file (`advise_random_on_open`). `false` lets Linux
	 * read ahead, which speeds full scans of large (blob-stored) values but can
	 * make cold point reads read more than they need. Database-wide and fixed
	 * for the life of the open database: unset keeps RocksDB's default (`true`)
	 * on a first open and inherits the live value otherwise, and an explicit
	 * value that differs from the live one throws. `null` counts as unset.
	 */
	adviseRandomOnOpen?: boolean | null;
	/**
	 * Values whose encoded size is at least this many bytes are stored in blob
	 * files instead of SSTs; `0` stores every value whose encoding is at least
	 * one byte in a blob file. Unset (the default) stores every value in SSTs.
	 * Read-only and secondary opens ignore it.
	 */
	minBlobSize?: number;
	/**
	 * The flattened form of `StoreOptions.compactionFilter`.
	 */
	compactionFilter?: NativeCompactionFilterOptions;
	/**
	 * The friendly name of a compression algorithm compiled into this RocksDB
	 * build (see `supportedCompression`), e.g. `'lz4'`, `'zstd'`, `'none'`. The
	 * higher-level `StoreOptions.compression` (which also accepts an object with
	 * a level) is normalized down to this string plus `compressionLevel`.
	 */
	compression?: string;
	/**
	 * Compression level forwarded to RocksDB's `compression_opts.level`. Meaning
	 * is algorithm-specific; omit to use the algorithm's default.
	 */
	compressionLevel?: number;
	/**
	 * Apply `compression` to every column family the underlying `DB::Open` opens, rather than
	 * only the one named by `name`. Requires an explicit `compression`.
	 */
	compressionForAllColumnFamilies?: boolean;
	dbWriteBufferSize?: number;
	disableWAL?: boolean;
	enableStats?: boolean;
	/**
	 * Verbosity of RocksDB's informational logging (`info_log_level`): `0`
	 * (debug), `1` (info), `2` (warn), `3` (error), `4` (fatal), or `5`
	 * (header-only). Omit to leave RocksDB's own default (`INFO_LEVEL` in a
	 * release build of the linked RocksDB library).
	 */
	infoLogLevel?: number;
	/**
	 * Per-file size cap (bytes) for informational log files (`LOG` /
	 * `LOG.old.*`, `max_log_file_size`). RocksDB retains up to 5 of these files
	 * (`keep_log_file_num`, not currently exposed as an option), so total
	 * informational-log footprint is bounded at roughly `5 * maxLogFileSize`.
	 *
	 * @default 16777216 (16MB)
	 */
	maxLogFileSize?: number;
	maxOpenFiles?: number;
	maxWriteBufferNumber?: number;
	maxWriteBufferSizeToMaintain?: number;
	mode?: NativeDatabaseMode;
	name?: string;
	/**
	 * Further column families this open creates, if missing, together with
	 * `name`, so on an optimistic database the set costs one OPTIONS file write
	 * (on top of the one opening a database makes) instead of one per family.
	 * RocksDB rewrites that file, listing every family, on each create call, so
	 * creating many families one open at a time costs time that grows with the
	 * square of their count. Each is created with this open's column family
	 * options. A family whose dropped generation is still being reclaimed is
	 * left to its own open, and a pessimistic database creates them one at a
	 * time, each with its own OPTIONS write.
	 */
	createColumnFamilies?: string[];
	noBlockCache?: boolean;
	parallelismThreads?: number;
	readOnly?: boolean;
	/**
	 * A present, non-empty string opens the database via `DB::OpenAsSecondary`:
	 * a read-only follower of a live primary that advances with
	 * `catchUpWithPrimary()`. The value is the secondary instance's own
	 * workspace directory (created if missing), distinct from `path` (the
	 * primary's data directory) and exclusive to one secondary instance.
	 * Implies `readOnly: true` and forces `maxOpenFiles: -1`.
	 */
	secondaryPath?: string;
	statsLevel?: (typeof stats.StatsLevel)[keyof typeof stats.StatsLevel];
	transactionLogMaxAgeThreshold?: number;
	/** Target segment size in bytes; defaults to 16 MiB. `0` is rejected. */
	transactionLogMaxSize?: number;
	transactionLogRetentionMs?: number;
	transactionLogPolicies?: NativeTransactionLogPolicy[];
	transactionLogsPath?: string;
	/**
	 * The name of the transaction log whose batch keys this process originates
	 * (the log it passes to `useLog()` for its own writes).
	 *
	 * At open, the process-wide monotonic timestamp floor is raised above every
	 * batch key still durable in that log, so a backward wall-clock step between
	 * runs cannot reissue a transaction timestamp that is already a key in it.
	 *
	 * Name only a log this process originates. A log written under timestamps
	 * adopted from another node (a replication receiver calling
	 * `transaction.setTimestamp()`) is keyed by that node's clock, and seeding
	 * from it would ratchet this process's clock to the fastest of those nodes
	 * on every restart. Unset (the default), the floor is left alone; native
	 * code cannot tell the two kinds of log apart.
	 *
	 * Safety check: an incomplete scan or a key implausibly far ahead of the
	 * wall clock rejects this open rather than risk issuing a duplicate key.
	 * The floor is process-wide, so it is shared by every database open in the
	 * process.
	 */
	timestampFloorLog?: string;
	/**
	 * When true, transaction writes to this column family invalidate the
	 * VerificationTable slot for each written key at write time (not at
	 * commit time). Enable only for column families whose records are
	 * cached (e.g. the primary CF of a table). Default: false. Left unset, a
	 * handle joins a column family another handle opened with `true`; an
	 * explicit `false` throws `ERR_VERIFICATION_TABLE_CONFLICT` while any
	 * handle on that column family participates.
	 */
	verificationTable?: boolean;
	writeBufferSize?: number;
};

type ResolveCallback<T> = (value: T) => void;
type RejectCallback = (err: Error) => void;

export type UserSharedBufferCallback = () => void;

export type PurgeLogsOptions = {
	before?: number;
	destroy?: boolean;
	/**
	 * When `true`, count the entries in each purged log file (extra work) and
	 * return `PurgedLog[]` instead of the default `string[]` of file paths.
	 */
	includeEntryCounts?: boolean;
	name?: string;
};

/**
 * A purged transaction log file and the number of entries it held, returned by
 * `purgeLogs()` when `includeEntryCounts` is `true`.
 */
export type PurgedLog = { path: string; entries: number };

export type FlushOptions = {
	/**
	 * Whether the flush may proceed even though it will stall writes for its duration.
	 *
	 * Maps to `rocksdb::FlushOptions::allow_write_stall`. RocksDB's default is `false`, which
	 * means the opposite of what the name suggests on first read: the flush **waits** until it
	 * can run without causing a stall. That wait has no timeout, so a database sitting in a stall
	 * condition — immutable-memtable backlog, L0 stop trigger, pending-compaction-bytes limit, an
	 * exhausted WriteBufferManager budget — blocks the caller for as long as the condition lasts.
	 * `flush()` runs on the libuv threadpool, so there the wait shows up as a promise that simply
	 * never settles while the event loop stays alive — and it parks that whole worker, not just
	 * the caller's promise: `UV_THREADPOOL_SIZE` defaults to 4, so a handful of concurrently
	 * stalled flushes can exhaust the pool and stall every unrelated `fs`/`dns`/`crypto` call and
	 * cold-cache `get()` in the process, not only this database's own operations. `flushSync()`
	 * takes the same wait on the JS thread, so it is the worse of the two here rather than the
	 * safer one: it freezes the event loop outright instead of parking a pool worker, and it holds
	 * the in-flight operation claim that `close()` waits on for the duration.
	 *
	 * Pass `true` when the flush is a durability gate the caller is blocked on and stalling
	 * writers is the acceptable cost of it completing — decide that up front, before issuing the
	 * call, since there is no way to cancel an in-flight `flush()` and turn `true` into an escape
	 * hatch after the fact. It is also not a free way out of an existing stall: forcing the
	 * memtable switch adds another L0 file to the level whose file count may be *causing* the
	 * stop trigger, so it can prolong the condition it is meant to clear. Weigh the cost
	 * database-wide, not per-caller: a flush covers **every column family** on the database, and
	 * the descriptor is process-global and shared across `worker_threads`, so the stall lands on
	 * every other column family and every other handle that opened the same path — not just the
	 * one you called. It also relocates the hang rather than removing it: a stalled `db->Write()`
	 * blocks each of the database's `CommitWorker` threads that reaches it, so the stall queues up
	 * every async `Transaction.commit()` behind them — including ones from callers that never
	 * touched flush — until the stall clears.
	 *
	 * Note this is a *different* knob from the `writeBufferManagerAllowStall` config, and their
	 * polarity is nearly opposite: that one decides whether the WriteBufferManager may stall
	 * writers at all, this one decides whether a manual flush is willing to cause a stall rather
	 * than wait one out.
	 *
	 * @default false
	 */
	allowWriteStall?: boolean;
};

export type NativeDatabase = {
	new (): NativeDatabase;
	addListener(event: string, callback: (...args: any[]) => void): void;
	backup(
		resolve: ResolveCallback<number>,
		reject: RejectCallback,
		backupDir: string,
		options?: BackupOptions
	): void;
	// `emit` is invoked once per file header (kind 0: name, size, mtime) and once
	// per payload chunk (kind 1: Buffer). It must return a promise; native awaits
	// it before producing the next event (backpressure), and a rejection aborts.
	backupStream(
		resolve: ResolveCallback<void>,
		reject: RejectCallback,
		emit: (kind: number, data: string | Uint8Array, size: number, mtime: number) => Promise<void>,
		options?: { flushBeforeBackup?: boolean; transactionLogs?: boolean }
	): void;
	catchUpWithPrimary(resolve: ResolveCallback<void>, reject: RejectCallback): void;
	catchUpWithPrimarySync(): void;
	clear(resolve: ResolveCallback<void>, reject: RejectCallback): void;
	clearSync(): void;
	close(): void;
	compact(
		resolve: ResolveCallback<void>,
		reject: RejectCallback,
		start?: Key,
		end?: Key,
		bottommost?: boolean
	): void;
	compactSync(start?: Key, end?: Key, bottommost?: boolean): void;
	columns: string[];
	createCheckpoint(
		resolve: ResolveCallback<void>,
		reject: RejectCallback,
		targetPath: string
	): void;
	destroy(readOnly?: boolean): void;
	drop(resolve: ResolveCallback<void>, reject: RejectCallback): void;
	dropSync(): void;
	flush(resolve: ResolveCallback<void>, reject: RejectCallback, options?: FlushOptions): void;
	flushSync(options?: FlushOptions): void;
	syncWal(resolve: ResolveCallback<void>, reject: RejectCallback): void;
	syncWalSync(): void;
	notify(event: string | BufferWithDataView, args?: any[]): boolean;
	/**
	 * Reads on the thread pool, applying `expectedVersion` and `POPULATE_VERSION_FLAG` like
	 * `getSync()`. It neither probes the block cache nor answers from the verification table first:
	 * the caller has already done both with `getSync(..., ONLY_IF_IN_MEMORY_CACHE_FLAG)`.
	 *
	 * Note that keyLengthOrKeyBuffer can be the length of the key if it was written into the shared
	 * buffer, or a direct buffer.
	 */
	get(
		keyLengthOrKeyBuffer: number | Buffer,
		resolve: ResolveCallback<Buffer | number>,
		reject: RejectCallback,
		txnId?: number,
		expectedVersion?: number,
		flags?: number
	): number;
	estimateCount(startKey?: Buffer, endKey?: Buffer): { count: number; confidence: number };
	getCompression(): { algorithm: string; level?: number };
	getCount(options?: RangeOptions, txnId?: number): number;
	getLastError(): BackgroundError | null;
	setLastError(error?: BackgroundErrorOptions | null): void;
	getDBIntProperty(propertyName: string): number | undefined;
	getDBProperty(propertyName: string): string | undefined;
	getLogOptions(): { maxLogFileSize: number; infoLogLevel: number };
	getMonotonicTimestamp(): number;
	getOldestSnapshotTimestamp(): number;
	getStat(statName: string): number | StatsHistogramData;
	getStats(all?: false): StatsDefault;
	getStats(all: true): StatsAll;
	getSync(
		keyLengthOrKeyBuffer: number | Buffer,
		flags: number,
		txnId?: number,
		expectedVersion?: number
	): Buffer;
	// Reads `count` keys, encoded back to back in `keys` and ending at `keyEnds[i]`. Resolves (or,
	// for getManySync, returns) a buffer holding one int32 value length per key, -1 when missing,
	// then the values back to back; getManySync returns NOT_IN_MEMORY_CACHE_FLAG instead when
	// ONLY_IF_IN_MEMORY_CACHE_FLAG is set and a key is not in memory. Like getSync, getManySync
	// writes a result that fits into the default value buffer and returns its length, unless
	// ALWAYS_CREATE_NEW_BUFFER_FLAG is set.
	getMany(
		keys: Buffer,
		keyEnds: Int32Array,
		count: number,
		resolve: ResolveCallback<Buffer>,
		reject: RejectCallback,
		txnId?: number
	): void;
	getManySync(
		keys: Buffer,
		keyEnds: Int32Array,
		count: number,
		flags: number,
		txnId?: number
	): Buffer | number;
	getUserSharedBuffer(
		key: BufferWithDataView,
		defaultBuffer: ArrayBuffer,
		callback?: UserSharedBufferCallback
	): ArrayBuffer;
	hasLock(key: BufferWithDataView): boolean;
	identityPath: string | undefined;
	listeners(event: string | BufferWithDataView): number;
	listLogs(): string[];
	closing: boolean;
	opened: boolean;
	open(path: string, options?: NativeDatabaseOptions): void;
	populateVersion(keyLengthOrKeyBuffer: number | Buffer, version: number): void;
	purgeLogs(options: PurgeLogsOptions & { includeEntryCounts: true }): PurgedLog[];
	purgeLogs(options?: PurgeLogsOptions & { includeEntryCounts?: false }): string[];
	purgeLogs(options?: PurgeLogsOptions): string[] | PurgedLog[];
	putSync(key: BufferWithDataView, value: any, txnId?: number): void;
	removeListener(event: string | BufferWithDataView, callback: () => void): boolean;
	removeSync(key: BufferWithDataView, txnId?: number): void;
	resume(): void;
	setCompression(algorithm: string, level?: number): void;
	// Provide a buffer that is used as the default/shared buffer for keys, where functions that provide a key can do so by assigning the key to the shared buffer and providing the length.
	// A null value will reset the buffer.
	setDefaultKeyBuffer(buffer: Buffer | Uint8Array | null): void;
	// Provide a buffer that is used as the default/shared buffer for value, where functions that use or return a value can do so by assigning the value to the shared buffer and providing/returning the length.
	// A null value will reset the buffer.
	setDefaultValueBuffer(buffer: Buffer | Uint8Array | null): void;
	// Provide a Uint32Array(2)-backed buffer used by iterators to communicate
	// the key length (index 0) and value length (index 1) of each iteration
	// step without per-iteration NAPI property accesses.
	setIteratorState(buffer: Buffer | Uint8Array): void;
	tryLock(key: BufferWithDataView, callback?: () => void): boolean;
	unlock(key: BufferWithDataView): void;
	// jsDatabase is accepted (and ignored) so Store.useLog can pass it
	// unconditionally for both StoreContext shapes; only the transaction
	// variant consumes it.
	useLog(name: string, jsDatabase?: NativeDatabase): TransactionLog;
	verifyVersion(keyLengthOrKeyBuffer: number | Buffer, version: number): boolean;
	withLock(key: BufferWithDataView, callback: () => void | Promise<void>): Promise<void>;
};

export type RocksDatabaseConfig = {
	blockCacheSize?: number;
	/**
	 * Number of commit lock buckets each writable optimistic database allocates
	 * when opened with parallel validation. Defaults to 65,536 (about 2.5 MiB per
	 * database on Linux x64; RocksDB's own default is 2^20); accepts integers
	 * from 16 through 16,777,216. Applies to databases opened after the call; open
	 * databases keep their count. Smaller pools only cost throughput when several
	 * commits to the same database overlap (`commitThreads`, `commitSync()`
	 * callers) and their keys collide, which large transactions make likely:
	 * raise the count for databases that commit hundreds of keys at a time. This
	 * does not limit transaction size.
	 */
	occLockBuckets?: number;
	/**
	 * How writable optimistic databases opened after the call validate commits.
	 * `'parallel'` (default, RocksDB's default) uses the `occLockBuckets` pool and
	 * lets concurrent commits share a RocksDB write. `'serial'` validates inside
	 * the write group and allocates no bucket pool, but RocksDB never batches its
	 * commits with other writers, so a database's concurrent commits (its
	 * `commitThreads` and any `commitSync()` callers) lose most of their
	 * throughput. Open databases keep their policy.
	 */
	occValidation?: 'parallel' | 'serial';
	/**
	 * Maximum number of dedicated threads each database opened after the call uses
	 * to commit async transactions. Threads start only when commits overlap, so a
	 * database committed to one transaction at a time owns one. Defaults to
	 * `min(4, hardware concurrency)`; accepts integers from 1 through 64. With 1,
	 * async commits to a database run one at a time in dispatch order; with more,
	 * concurrent commits finish (and their promises resolve) in any order, as
	 * concurrent `commitSync()` calls always have. Open databases keep their limit.
	 */
	commitThreads?: number;
	/**
	 * Marks a transaction-log batch aborted in place (`TRANSACTION_LOG_ENTRY_ABORTED_FLAG` on its
	 * first entry) when its transaction ends without committing after the batch was written, so
	 * readers skip it. Off by default: with it off, behavior is unchanged. Turn it on only once every
	 * reader of these logs (replicas, restores, repair tools) skips aborted batches; an older reader
	 * shows an aborted batch as live. Read when a transaction starts and when it is reset for a
	 * retry, so it can change at runtime.
	 */
	transactionLogAbortMarkers?: boolean;
	/**
	 * With `transactionLogAbortMarkers` on, refuses a conflicting attempt before it writes its
	 * transaction-log batch when an older transaction holds a write intent on one of its keys, and
	 * (with `coordinatedRetry`) parks it until that holder ends. This bounds how long the losers of
	 * heavily overlapping transactions wait, at the cost of more retries and less throughput when
	 * transactions are large or contention is low. Off by default; no effect with abort markers off
	 * or the verification table disabled. Read with `transactionLogAbortMarkers`.
	 */
	transactionLogWriteIntents?: boolean;
	/**
	 * Number of slots in the process-global verification table. Each slot is
	 * 8 bytes; the default of 128K slots is 1 MB. Set to 0 to disable.
	 *
	 * Must be configured before the first database is opened. Once the table
	 * is materialized, attempts to change this value will throw.
	 */
	verificationTableEntries?: number;
	compactOnClose?: boolean;
	/**
	 * Whether the main thread runs `shutdown()` from a `process.on('exit')`
	 * listener it registers when rocksdb-js loads, so `process.exit()` does
	 * not skip the flush. Defaults to `true`. After it runs, databases are
	 * closed and opening one throws, so an `exit` listener that still needs a
	 * database must be added with `process.prependListener`. If data may be
	 * left unflushed (a timed-out shutdown, a failed final flush, or a database
	 * left open because `process.exit()` ran inside a synchronous call on it), it sets
	 * `process.exitCode` to 1 unless it is already nonzero. Like the cleanup on a natural exit, it waits for in-flight native
	 * work (a commit, flush, or backup) without a time limit. Set to `false` to
	 * leave memtables unflushed at a Node `process.exit()`, e.g. to exercise
	 * crash recovery; a natural exit still flushes from the native cleanup hook.
	 */
	shutdownOnExit?: boolean;
	/**
	 * Maximum seconds an open, destroy, or shutdown call waits for another
	 * lifecycle operation. Defaults to 30.
	 */
	lifecycleWaitSeconds?: number;
	/**
	 * Total memtable memory limit (bytes) shared across every database opened
	 * in this process. When set, RocksDB uses a single `WriteBufferManager` so
	 * write buffers are bounded process-wide rather than per database. 0 (the
	 * default) disables the manager.
	 *
	 * Can be updated at runtime; the new size takes effect on the existing
	 * manager via `SetBufferSize`.
	 */
	writeBufferManagerSize?: number;
	/**
	 * When `true`, memtable memory is "charged" against the shared block cache
	 * so the block cache and write buffers draw from a single pool. During
	 * write bursts the cache shrinks to make room for memtables; once
	 * memtables flush, the cache can grow back into the reclaimed space.
	 *
	 * Has no effect when the block cache is disabled (size 0) or
	 * `writeBufferManagerSize` is 0. Must be set on the same `config()` call
	 * that first enables the manager — changing it after the manager has been
	 * created has no effect on the running instance.
	 *
	 * @default false
	 */
	writeBufferManagerCostToCache?: boolean;
	/**
	 * When `true`, writes are stalled once the manager's `buffer_size` is
	 * exceeded, providing a hard cap on memtable memory. When `false`,
	 * memtables are allowed to grow past the limit and flushes are simply
	 * scheduled more aggressively. Off by default to favor write throughput
	 * over hard memory bounding.
	 *
	 * @default false
	 */
	writeBufferManagerAllowStall?: boolean;
	/**
	 * Which memtable the WriteBufferManager flushes when it is over budget:
	 *
	 * - `'oldest'`: the oldest memtable of the database being written.
	 * - `'largest'`: the largest memtable of the database being written. Because
	 *   this library opens databases with atomic flush, this currently behaves
	 *   like `'oldest'`.
	 * - `'largestAcrossDBs'`: a background thread flushes whichever database
	 *   holds the most memtable memory, whether or not it is being written.
	 *
	 * When unset, `'largestAcrossDBs'` while `writeBufferManagerAllowStall` is
	 * on (and following later changes to it), otherwise `'oldest'`. With stalls
	 * allowed, `'oldest'` can stall writes permanently: a writer to one database
	 * waits for memory held by other databases that nothing is writing to, so
	 * nothing flushes them. Without stalls, `'largestAcrossDBs'` has measured
	 * slower. Can be changed while databases are open; an explicit value stays
	 * in effect for the life of the process.
	 */
	writeBufferManagerFlushPolicy?: WriteBufferManagerFlushPolicy;
};

export type WriteBufferManagerFlushPolicy = 'oldest' | 'largest' | 'largestAcrossDBs';

const nativeExtRE = /\.node$/;
const req = createRequire(import.meta.url);

/**
 * Locates the native binding in the `build` directory, then the `prebuilds`
 * directory.
 *
 * @returns The path to the native binding.
 */
function locateBinding(): string {
	const baseDir = dirname(dirname(fileURLToPath(import.meta.url)));

	// check build directory
	for (const type of ['Release', 'Debug'] as const) {
		try {
			const dir = join(baseDir, 'build', type);
			const files = readdirSync(dir);
			for (const file of files) {
				if (nativeExtRE.test(file)) {
					return resolve(dir, file);
				}
			}

			/* v8 ignore next -- @preserve */
		} catch {}
	}

	// determine the Linux C runtime
	let runtime = '';
	if (process.platform === 'linux') {
		let isMusl = false;
		try {
			isMusl = readFileSync('/usr/bin/ldd', 'utf8').includes('musl');
		} catch {
			// `/usr/bin/ldd` likely doesn't exist
			if (typeof process.report?.getReport === 'function') {
				process.report.excludeEnv = true;
				const report = process.report.getReport() as unknown as {
					header?: { glibcVersionRuntime?: string };
					sharedObjects?: string[];
				};
				isMusl =
					(!report?.header || !report.header.glibcVersionRuntime) &&
					Array.isArray(report?.sharedObjects) &&
					report.sharedObjects.some(
						(obj) => obj.includes('libc.musl-') || obj.includes('ld-musl-')
					);
			}
			try {
				isMusl =
					isMusl ||
					execSync('ldd --version', {
						encoding: 'utf8',
						stdio: 'pipe',
					}).includes('musl');
			} catch {
				// ldd may not exist on some systems such as Docker Hardened Images
			}
		}
		runtime = isMusl ? '-musl' : '-glibc';
	}

	// the following lines are non-trivial to test, so we'll ignore them
	/* v8 ignore next 10 -- @preserve */

	// check node_modules
	try {
		return require.resolve(`@harperfast/rocksdb-js-${process.platform}-${process.arch}${runtime}`);
	} catch {}

	throw new Error('Unable to locate rocksdb-js native binding');
}

export type RegistryStatusTransaction = {
	/** The transaction id assigned by the database descriptor. */
	id: number;
	/** Milliseconds since the transaction handle was created. */
	ageMs: number;
};

export type RegistryStatusDB = {
	path: string;
	closeError?: string;
	/** A prior close failed and `shutdown()`/`destroy()` is currently retrying it. */
	closeRetrying?: boolean;
	destroyCleanupPending?: boolean;
	refCount: number;
	columnFamilies: string[];
	transactions: number;
	/**
	 * One entry per live transaction handle. An `ageMs` beyond any plausible request lifetime,
	 * against a nonzero `rocksdb.num-snapshots`, identifies a handle holding back reclamation for
	 * its whole database.
	 */
	transactionDetails: RegistryStatusTransaction[];
	closables: number;
	locks: number;
	userSharedBuffers: number;
	listenerCallbacks: number;
};

export type RegistryStatus = RegistryStatusDB[];

const bindingPath = locateBinding();
// console.log(`Loading binding from ${bindingPath}`);
const binding = req(bindingPath);

// Node runs no env cleanup hook for the main thread on process.exit().
if (isMainThread) {
	let exitShutdownRan = false;
	const shutdownOnExit = () => {
		if (exitShutdownRan) return;
		exitShutdownRan = true;
		// A failed exit shutdown may have left data unflushed; don't report success.
		if (!binding.shutdownOnExit() && !process.exitCode) {
			process.exitCode = 1;
		}
	};
	process.on('exit', shutdownOnExit);
	// In Node, an `exit` listener that throws skips every later one, this one included.
	process.on('uncaughtExceptionMonitor', () => {
		if ((process as { _exiting?: boolean })._exiting) shutdownOnExit();
	});
}

/**
 * The native `BackgroundError` constructor (a real `Error` subclass). Exported
 * as both a value — for `err instanceof BackgroundError` — and, via declaration
 * merging with the interface above, a type. Instances are produced by the
 * `'error'` event and `db.getLastError()`; consumers rarely construct their own.
 * The `details` param is required and typed to the instance fields so a bare
 * `new BackgroundError()` (which would omit `severity` / `writesDisabled` / …)
 * is a type error.
 */
export const BackgroundError: new (
	details: Pick<
		BackgroundError,
		'message' | 'severity' | 'severityName' | 'writesDisabled' | 'reason' | 'reasonName'
	> & { type?: string }
) => BackgroundError = binding.BackgroundError;

/**
 * Live state of the process-wide `WriteBufferManager` singleton — see
 * {@link getWriteBufferManagerStats}.
 */
export type WriteBufferManagerStats = {
	/**
	 * Whether a manager has been created in this process. `bufferSize`,
	 * `memoryUsage`, `mutableMemoryUsage`, `stallActive`, `stallActiveMs`,
	 * `watchdogRunning` and `columnFamilies` are 0/false when not; `allowStall`
	 * and `costToCache` still reflect the configured setting, and
	 * `inventoryAvailable` is `true`.
	 */
	enabled: boolean;
	/** The manager's budget in bytes (`writeBufferManagerSize`, live). */
	bufferSize: number;
	/** Total memtable memory charged to the manager, in bytes. */
	memoryUsage: number;
	/** The share of `memoryUsage` held by active (mutable) memtables, in bytes. */
	mutableMemoryUsage: number;
	allowStall: boolean;
	costToCache: boolean;
	/**
	 * The flush policy in effect: the live manager's, or the one a manager would
	 * be created with (see `writeBufferManagerFlushPolicy`).
	 */
	flushPolicy: WriteBufferManagerFlushPolicy;
	stallActive: boolean;
	/**
	 * How long the current stall has been active, in milliseconds; 0 when not
	 * stalled. Sampled once a second by the stall watchdog, so it is 0 for the
	 * first second of a stall and whenever `watchdogRunning` is false.
	 */
	stallActiveMs: number;
	/**
	 * Whether the stall watchdog is running. It runs only while a manager exists
	 * with `writeBufferManagerAllowStall`, and only when
	 * `ROCKSDB_JS_WBM_STALL_WARN_MS` is not `0`.
	 */
	watchdogRunning: boolean;
	/**
	 * Live column families across every database attached to this manager. A
	 * dropped column family keeps charging the manager until its last handle
	 * closes, so it is counted until then.
	 */
	columnFamilies: number;
	/**
	 * `false` when the column-family inventory could not be collected because the
	 * database registry was locked — most plausibly by a close that is itself
	 * waiting out this stall. `columnFamilies` is then `0` and
	 * `maxWriteBufferSizeToMaintain` empty; every other field is still live.
	 */
	inventoryAvailable: boolean;
	/**
	 * Effective per-column-family `max_write_buffer_size_to_maintain` (as a decimal
	 * string) to the number of those column families holding it. Effective, not
	 * requested: RocksDB rewrites a requested `0` for a transaction database.
	 */
	maxWriteBufferSizeToMaintain: Record<string, number>;
};

export const config: (options: RocksDatabaseConfig) => void = binding.config;
/**
 * Reads the live state of the process-wide `WriteBufferManager`: its budget,
 * charged memory, mutable share, stall state, and attached column-family
 * inventory. The manager is shared by every database and worker thread in the
 * process.
 *
 * A WriteBufferManager stall does not pass through RocksDB's `WriteController`,
 * so it is not reflected by `rocksdb.stall.micros`, `db.isWriteStalled()`, or
 * the `'writeStall'` event. Use `stallActive` to distinguish this condition from
 * an idle database.
 *
 * @example
 * ```typescript
 * const wbm = getWriteBufferManagerStats();
 * if (wbm.stallActive) {
 * 	log.warn(`writes stalled for ${wbm.stallActiveMs}ms`);
 * }
 * ```
 */
export const getWriteBufferManagerStats: () => WriteBufferManagerStats =
	binding.getWriteBufferManagerStats;
export const FRESH_VERSION_FLAG: number = binding.constants.FRESH_VERSION_FLAG;
export const addGlobalListener: (event: string, callback: (...args: any[]) => void) => void =
	binding.addListener;
export const removeGlobalListener: (event: string, callback: (...args: any[]) => void) => boolean =
	binding.removeListener;
export const globalListenerCount: (event: string) => number = binding.listenerCount;
export const globalNotify: (event: string, args?: any[]) => boolean = binding.notify;
export const constants: {
	ALWAYS_CREATE_NEW_BUFFER_FLAG: number;
	NOT_IN_MEMORY_CACHE_FLAG: number;
	ONLY_IF_IN_MEMORY_CACHE_FLAG: number;
	POPULATE_VERSION_FLAG: number;
	FRESH_VERSION_FLAG: number;
	/**
	 * Producer flag in a value's metadata word (4 big-endian bytes at offset 8, top byte `0x0E`,
	 * low 24 bits flags), declaring that this version does NOT uniquely identify the value —
	 * the producer has stored more than one distinct value under it.
	 *
	 * Set it and the VerificationTable stops treating version equality as evidence for this value:
	 * a read never answers `FRESH_VERSION_FLAG` for it and never publishes its version to a slot,
	 * so a consumer holding a differing cached copy at that version cannot have it confirmed.
	 * Clear it again on the next write that gives the value a version of its own.
	 *
	 * Read only from values in a column family that opted into the verification table. Do not call
	 * `populateVersion()` for a marked version: that explicit primitive never sees the value and
	 * cannot enforce this flag.
	 */
	VERSION_NOT_UNIQUE_FLAG: number;
	/**
	 * Bit in the value header's metadata word (see `VERSION_NOT_UNIQUE_FLAG`) saying an expiry
	 * follows the word: a big-endian float64 of epoch milliseconds at value offset 12. The
	 * `compactionFilter` expiration rule reads it.
	 */
	RECORD_EXPIRATION_FLAG: number;
	/**
	 * Bit in the value header's metadata word marking a deletion record. The `compactionFilter`
	 * tombstone rule removes such a value once its version (the float64 at offset 0) is older
	 * than the retention time.
	 */
	RECORD_TOMBSTONE_FLAG: number;
	/**
	 * Sentinel value resolved (not rejected) by `commit()` when
	 * `coordinatedRetry: true` and the transaction encountered an IsBusy
	 * conflict. JS should retry the transaction body immediately.
	 */
	RETRY_NOW_VALUE: number;
	TRANSACTION_LOG_TOKEN: number;
	TRANSACTION_LOG_ENTRY_HEADER_SIZE: number;
	TRANSACTION_LOG_ENTRY_LAST_FLAG: number;
	TRANSACTION_LOG_ENTRY_ABORTED_FLAG: number;
	/** 1 when the linked RocksDB exports the conflict check run before the log write. */
	PRELOG_CONFLICT_CHECK: number;
	TRANSACTION_LOG_FILE_HEADER_SIZE: number;
	ITERATOR_REVERSE_FLAG: number;
	ITERATOR_INCLUSIVE_END_FLAG: number;
	ITERATOR_EXCLUSIVE_START_FLAG: number;
	ITERATOR_INCLUDE_VALUES_FLAG: number;
	ITERATOR_NEEDS_STABLE_VALUE_BUFFER_FLAG: number;
	ITERATOR_CONTEXT_IS_TRANSACTION_FLAG: number;
	ITERATOR_HAS_TRANSACTION_ID_FLAG: number;
	ITERATOR_RESULT_DONE: number;
	ITERATOR_RESULT_FAST: number;
	ITERATOR_RESULT_RELEASED: number;
} = binding.constants;
/**
 * The friendly names of every compression algorithm compiled into the loaded
 * RocksDB native binding, e.g. `['none', 'snappy', 'lz4', 'zstd']`. The set is
 * fixed for a given binary (it depends on which compression libraries RocksDB
 * was linked against), so this is a static list. `'none'` (no compression) is
 * always present. Use it to validate a `compression` option or to pick an
 * algorithm that is actually available at runtime.
 */
export const supportedCompression: readonly string[] = Object.freeze(
	binding.supportedCompression as string[]
);
export const NativeDatabase: NativeDatabase = binding.Database;
export const NativeIterator: typeof NativeIteratorCls = binding.Iterator;
export const NativeTransaction: NativeTransaction = binding.Transaction;
export const TransactionLog: TransactionLog = binding.TransactionLog;
/**
 * Returns the status of every database currently held by the native registry.
 * Walks every registered descriptor, so it samples live state rather than
 * reading a stored property.
 */
export const getRegistryStatus: () => RegistryStatus = binding.registryStatus;
/**
 * @deprecated Use {@link getRegistryStatus} instead. This alias will be removed
 * in v3.0.0.
 */
export const registryStatus: () => RegistryStatus = getRegistryStatus;
/**
 * Flushes every open database and cancels its outstanding compactions, then
 * releases the registry.
 *
 * **Throws** the first failure it encounters: a close whose native teardown
 * failed (that descriptor stays quarantined — call `shutdown()` again to retry
 * it), or a `lifecycleWaitSeconds` timeout waiting on a concurrent
 * open/destroy/shutdown. Called from JavaScript that a synchronous database
 * call runs on this thread (an options getter), it throws without changing
 * anything, since it would wait for that call forever. A quarantining close also emits
 * `database:closeFailed`; a timeout has no event, so the throw is its only
 * signal.
 *
 * You do not need to call it at exit: when rocksdb-js loads on the main
 * thread it registers a `process.on('exit')` listener that does the same and
 * reports failures to stderr and the exit code instead of throwing (see the
 * `shutdownOnExit` config option). Calling it yourself as well is safe.
 */
export const shutdown: () => void = binding.shutdown;
export const currentThreadId: () => number = binding.currentThreadId;

/**
 * Reads the process-wide steady clock: `std::chrono::steady_clock` as
 * fractional milliseconds from an unspecified origin that is fixed for the life
 * of the process. Every sample in the process — main thread and every
 * `worker_threads` worker, whenever started or restarted, on Node and Bun
 * — is in one domain, and the difference between two samples is real elapsed
 * time unaffected by wall-clock steps. Non-decreasing but not unique (two
 * samples may be equal; treat `==` as "not later"). Windows QPC samples from
 * different threads within one native tick also have ambiguous ordering.
 * Clock readings alone do not prove causality. Not comparable with
 * `Date.now()`, `db.getMonotonicTimestamp()` or transaction timestamps, and not
 * meaningful across processes or restarts. Time spent in host suspend is
 * platform-defined. No open database is needed.
 */
export const steadyClockNow: () => number = binding.steadyClockNow;

/**
 * Raises the process-wide monotonic timestamp clock — the one behind
 * `db.getMonotonicTimestamp()`, every transaction's initial timestamp and so
 * every transaction-log batch key — to at least `timestamp` (Unix epoch
 * milliseconds). Every timestamp the process issues after the call is strictly
 * greater than `timestamp`, across every database and `worker_threads` worker.
 * Timestamps already issued and timestamps adopted with `txn.setTimestamp()`
 * are unaffected. No open database is needed.
 *
 * Use it to carry a floor the caller persisted across a restart, which a
 * backward wall-clock step would otherwise let the new process reissue. The
 * floor is in memory only and is not a fence: restore it before the process
 * starts any transaction it originates, and pass only floors this node
 * persisted itself, since the clock stays that far ahead until wall time
 * catches up.
 *
 * @returns `true` if the clock was raised: `timestamp` was ahead of both the
 * wall clock and every timestamp already issued. `false` if the clock was
 * already at or above it.
 * @throws {TypeError} If `timestamp` is not a number.
 * @throws {RangeError} If `timestamp` is not finite, is not greater than 0, is
 * not less than 8.64e15, or is more than ten years ahead of the wall clock.
 */
export const raiseTimestampFloor: (timestamp: number) => boolean = binding.raiseTimestampFloor;

/**
 * Advises the kernel that the file-backed pages of every mapped transaction log
 * are cold (Linux MADV_COLD), so they are reclaimed first under memory pressure
 * without being freed — useful during replication catch-up, where a full read of
 * the logs would otherwise inflate the container's reclaimable cache toward its
 * cgroup limit. No-op on kernels < 5.4, macOS, and Windows.
 *
 * The transaction log registry is a process-global singleton shared across all
 * worker threads, so a single call cools every worker's maps. Call it on an
 * interval from one thread (e.g. an `unref()`ed timer on the main thread).
 *
 * @returns the number of maps cooled and total file-backed bytes advised.
 */
export const coolTransactionLogs: () => { maps: number; bytes: number } =
	binding.coolTransactionLogs;

/**
 * Number of live transaction-log memory maps across the process. Internal —
 * used by tests to verify that releasing a frozen log's mapping buffer unmaps
 * the underlying mapping rather than leaving it retained.
 */
export const getTransactionLogMapCount: () => number = binding.getTransactionLogMapCount;

/** Process-wide count of failed mapping-buffer creates (test probe). */
export const getTransactionLogMapBufferCreateFailures: () => number =
	binding.getTransactionLogMapBufferCreateFailures;

/** Process-wide count of times a database close entered its wait for a busy transaction (test probe). */
export const getTransactionDrainWaits: () => number = binding.getTransactionDrainWaits;

/**
 * Whether this runtime can back transaction-log memory maps with a SharedArrayBuffer: the shared
 * buffer API is exported and the addon could be pinned. An individual mapping can still fall back to
 * an external buffer if creating its shared buffer fails. Internal — used by tests.
 */
export const supportsSharedTransactionLogMaps: () => boolean =
	binding.supportsSharedTransactionLogMaps;

/**
 * Number of coordinated-retry wake callbacks registered on verification-table
 * locks across the process. Internal — used by tests to verify that a park
 * ending by timeout, env teardown, or close leaves no registration behind.
 */
export const lockWakeCallbackCount: () => number = binding.lockWakeCallbackCount;

/**
 * The calling thread's counters for the per-transaction iterator pool: pooled
 * iterators created, and idle ones reused by a later range. Internal — used by
 * tests to prove a range was served by a reused iterator.
 */
export const iteratorPoolStats: () => { created: number; reused: number } =
	binding.iteratorPoolStats;

/**
 * Whether transaction `getRange()` reuses pooled native iterators (off with
 * `ROCKSDB_JS_ITERATOR_POOL=0`). Internal.
 */
export const iteratorPoolEnabled: boolean = binding.iteratorPoolEnabled;

/**
 * Test-only: restores every process-global `*ForTesting` switch to its default and returns the
 * names of those that were not at it. `test/setup.ts` runs it before each Vitest file.
 */
export const resetTestSwitchesForTesting: () => string[] = binding.resetTestSwitchesForTesting;

/**
 * Test-only: force the next `count` transaction commits to fail with TryAgain (rolled back, so
 * no data is committed), reproducing a stranded-snapshot conflict deterministically. Pass 0 to
 * disarm. Used by the ERR_TRY_AGAIN retry regression test.
 */
export const forceTryAgainForTesting: (count: number) => void = binding.forceTryAgainForTesting;

/**
 * Test-only: turn the RocksDB conflict check before the transaction-log write off (`true`) or back
 * on, so a test can make a logged batch conflict at commit from a stale snapshot.
 */
export const disablePrelogConflictCheckForTesting: (disabled: boolean) => void =
	binding.disablePrelogConflictCheckForTesting;

/** Test-only: run the pre-log conflict check on retries alone (`true`, the default) or on every attempt. */
export const setPrelogConflictCheckRetriesOnlyForTesting: (retriesOnly: boolean) => void =
	binding.setPrelogConflictCheckRetriesOnlyForTesting;

/**
 * Test-only seam: makes the physical column-family drop report failure.
 * `0` = inert, `1` = fail without dropping (the retry performs the drop),
 * `2` = drop for real and then report failure (the retry resolves as
 * "already dropped"). Process-global, like `forceTryAgainForTesting`.
 */
export const forceDropFailureForTesting: (mode: 0 | 1 | 2) => void =
	binding.forceDropFailureForTesting;

/**
 * Test-only seam: makes every directory sync report this errno (`0` = inert). Process-global.
 * Directory sync is a no-op on Windows, so it has no effect there.
 */
export const forceDirectorySyncErrorForTesting: (errno: number) => void =
	binding.forceDirectorySyncErrorForTesting;

/** Replaces enabled transaction read/write test delays with an untimed latch; false releases it. */
export const setTransactionDelayLatchForTesting: (enabled: boolean) => void =
	binding.setTransactionDelayLatchForTesting;

/** Reports whether a transaction call has entered the armed test latch. */
export const isTransactionDelayLatchedForTesting: () => boolean =
	binding.isTransactionDelayLatchedForTesting;

/** Parks one selected transaction write after its retirement precheck. */
export const setTransactionStagingDelayForTesting: (countdown: number, delayMs: number) => void =
	binding.setTransactionStagingDelayForTesting;

/** Reports whether the selected transaction write is parked. */
export const isTransactionStagingDelayedForTesting: () => boolean =
	binding.isTransactionStagingDelayedForTesting;

export const setTransactionReadDelayForTesting: (delayMs: number) => void =
	binding.setTransactionReadDelayForTesting;

export const isTransactionReadDelayedForTesting: () => boolean =
	binding.isTransactionReadDelayedForTesting;

/** Reports whether a transaction is parked at the native commit seam. */
export const isTransactionCommitExecuteDelayedForTesting: () => boolean =
	binding.isTransactionCommitExecuteDelayedForTesting;

/** Reports whether a transaction close() is waiting in its async-work drain. */
export const isTransactionCloseDrainingForTesting: () => boolean =
	binding.isTransactionCloseDrainingForTesting;

/** Reports whether a transaction is parked in close() at the test seam. */
export const isTransactionCloseDelayedForTesting: () => boolean =
	binding.isTransactionCloseDelayedForTesting;

/**
 * Reports whether shutdown waited for the latched transaction close: its drain found an operation
 * in flight, or its closables sweep waited for the close to finish.
 */
export const isTransactionCloseAwaitedByShutdownForTesting: () => boolean =
	binding.isTransactionCloseAwaitedByShutdownForTesting;

/** Reports whether a flush is parked by `ROCKSDB_JS_FLUSH_DROP_LATCH_MS` after its column snapshot. */
export const isFlushDropLatchParkedForTesting: () => boolean =
	binding.isFlushDropLatchParkedForTesting;

/** Reports whether a physical drop is paused before calling RocksDB. */
export const isDropBeforeNativeDelayedForTesting: () => boolean =
	binding.isDropBeforeNativeDelayedForTesting;

/** Reports whether the parked flush was released by a physical drop of a snapshotted family. */
export const isFlushDropLatchReleasedByDropForTesting: () => boolean =
	binding.isFlushDropLatchReleasedByDropForTesting;

/** Reports whether a flush callback is delayed after its descriptor lookup. */
export const isFlushCompletedDelayedForTesting: () => boolean =
	binding.isFlushCompletedDelayedForTesting;

export const setTransactionCommitAdmissionDelayForTesting: (
	delayMs: number,
	afterRegistration?: boolean
) => void = binding.setTransactionCommitAdmissionDelayForTesting;

export const isTransactionCommitAdmissionDelayedForTesting: () => boolean =
	binding.isTransactionCommitAdmissionDelayedForTesting;

/**
 * Test-only: makes the next `count` async operations reaching `stage` throw `std::bad_alloc` —
 * `1` while constructing the async state, `2` in the worker's execute, `3` in the completion, `4` in
 * the registry purge's close-claim allocation, `5` as a registered async commit is dispatched,
 * `6` in a `withLock()` completion with its pin held, `7` before retry context allocation, `8` after
 * retry TSFN creation, `9` before a retried commit begins its replacement RocksDB transaction.
 */
export const forceAsyncExceptionForTesting: (
	stage: 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9,
	count: number
) => void = binding.forceAsyncExceptionForTesting;

/** Delays one selected watchdog join in the concurrent-shutdown regression test. */
export const setWriteBufferManagerJoinDelayForTesting: (
	countdown: number,
	delayMs: number
) => void = binding.setWriteBufferManagerJoinDelayForTesting;

/**
 * Creates a native file lock using the specified file path (`flock` on POSIX,
 * `LockFileEx` on Windows), creating the file and any missing parent
 * directories. Exclusive by default; pass `shared` for a shared (reader) lock
 * that coexists with other shared holders but conflicts with an exclusive
 * holder in either direction. Returns an opaque non-zero token to pass to
 * `fileLockRelease`, or `0` if a conflicting holder — in any process,
 * container, or worker thread — currently has it. Throws on a hard error. The
 * OS handle is owned entirely in native code (no fd crosses into JS), and the
 * kernel releases the lock when the handle closes, including on process death.
 */
export const tryFileLock: (file: string, shared?: boolean) => number = binding.tryFileLock;

/**
 * Releases a file lock acquired via `tryFileLock`. A no-op for
 * token `0` or an unknown token.
 */
export const fileLockRelease: (token: number) => void = binding.fileLockRelease;

// Module-level backup management functions. These operate on a backup directory
// and do not require an open database. Wrapped by the `backups` namespace in
// `backup.ts`; creating a backup is a `RocksDatabase` instance method.
export const nativeBackupRestore: (
	resolve: ResolveCallback<void>,
	reject: RejectCallback,
	backupDir: string,
	dbDir: string,
	walDir: string,
	options?: {
		backupId?: number;
		keepLogFiles?: boolean;
		mode?: RestoreOptions['mode'];
	}
) => void = binding.backupRestore;
export const nativeBackupList: (
	resolve: ResolveCallback<BackupInfo[]>,
	reject: RejectCallback,
	backupDir: string
) => void = binding.backupList;
export const nativeBackupDelete: (
	resolve: ResolveCallback<void>,
	reject: RejectCallback,
	backupDir: string,
	backupId: number
) => void = binding.backupDelete;
export const nativeBackupPurge: (
	resolve: ResolveCallback<void>,
	reject: RejectCallback,
	backupDir: string,
	keepCount: number
) => void = binding.backupPurge;
export const nativeBackupVerify: (
	resolve: ResolveCallback<void>,
	reject: RejectCallback,
	backupDir: string,
	backupId: number,
	verifyWithChecksum: boolean,
	verifyTables: boolean
) => void = binding.backupVerify;

// Module-level transaction log store validation. Operates on a store directory
// (a closed database's store or a backup snapshot) and does not require an open
// database. Wrapped by `validateTransactionLogStore` in
// `validate-transaction-log.ts`.
export const nativeValidateTransactionLog: (
	resolve: ResolveCallback<TransactionLogStoreValidation>,
	reject: RejectCallback,
	path: string,
	strict: boolean
) => void = binding.validateTransactionLog;

export const stats: {
	StatsLevel: {
		DisableAll: number;
		ExceptTickers: number;
		ExceptHistogramOrTimers: number;
		ExceptTimers: number;
		ExceptDetailedTimers: number;
		ExceptTimeForMutex: number;
		All: number;
	};
} = binding.stats;

export const version: string = binding.version;
