import {
	constants,
	type LogBuffer,
	type PositionedTransactionEntry,
	TransactionLog,
	type TransactionLogIterator,
	type TransactionLogPosition,
	type TransactionLogQueryOptions,
} from './load-binding.ts';

const FLOAT_TO_UINT32 = new Float64Array(1);
const UINT32_FROM_FLOAT = new Uint32Array(FLOAT_TO_UINT32.buffer);
// `_findExactStart()` out-parameter: [stop, tail, segment removals]
const EXACT_START_SPAN = new Float64Array(3);

type IteratorControl = (
	operation: 'peek' | 'close' | 'reached' | 'scanEnd',
	logId?: number,
	position?: number,
	atSegmentEnd?: boolean
) => IteratorResult<PositionedTransactionEntry> | boolean | number | void;
const ITERATOR_TOKEN = Symbol('transactionLogIterator');
// Captured so a subclass overriding equals() cannot vouch for a foreign bound.
const logEquals: (this: TransactionLog, other: unknown) => boolean =
	TransactionLog.prototype.equals;

class LogIterator implements TransactionLogIterator {
	#sourceLog: TransactionLog;
	#control: IteratorControl;
	next: () => IteratorResult<PositionedTransactionEntry>;

	constructor(
		token: typeof ITERATOR_TOKEN,
		sourceLog: TransactionLog,
		next: LogIterator['next'],
		control: IteratorControl
	) {
		if (token !== ITERATOR_TOKEN) throw new TypeError('Transaction log iterators require query()');
		this.#sourceLog = sourceLog;
		this.next = next;
		this.#control = control;
	}

	static cursor(value: unknown): LogIterator | undefined {
		if (typeof value === 'object' && value !== null && #control in value) return value;
	}

	static isFrom(value: LogIterator, sourceLog: TransactionLog): boolean {
		return logEquals.call(sourceLog, value.#sourceLog);
	}

	[Symbol.iterator](): TransactionLogIterator {
		return this;
	}

	peek(): IteratorResult<PositionedTransactionEntry> {
		return this.#control('peek') as IteratorResult<PositionedTransactionEntry>;
	}

	close(): void {
		this.#control('close');
	}

	// undefined means closed: there is no bound, rather than a bound not yet reached.
	static reached(
		value: LogIterator,
		logId: number,
		position: number,
		atSegmentEnd?: boolean
	): boolean | undefined {
		return value.#control('reached', logId, position, atSegmentEnd) as boolean | undefined;
	}

	// undefined means closed, as for reached().
	static scanEnd(value: LogIterator, logId: number, size: number): number | undefined {
		return value.#control('scanEnd', logId, size) as number | undefined;
	}
}

const mappingOrigins = new WeakMap<
	ArrayBufferLike,
	{ logId: number; byteOffset: number; dataView: DataView }
>();

// The position is derived from `data` rather than stored: an extra field costs every entry,
// whether its position is read or not. The frame header in front of `data` must still describe
// this entry, so a replaced `data` throws rather than answering for another frame.
class LogEntry implements PositionedTransactionEntry {
	declare timestamp: number;
	declare endTxn: boolean;
	declare data: Buffer;

	constructor(timestamp: number, endTxn: boolean, data: Buffer) {
		this.timestamp = timestamp;
		this.endTxn = endTxn;
		this.data = data;
	}

	get nextPosition(): TransactionLogPosition {
		const data = this.data;
		const origin = mappingOrigins.get(data?.buffer);
		const frame = data?.byteOffset - TRANSACTION_LOG_ENTRY_HEADER_SIZE;
		if (
			origin === undefined ||
			frame < origin.byteOffset + TRANSACTION_LOG_FILE_HEADER_SIZE ||
			origin.dataView.getFloat64(frame) !== this.timestamp ||
			origin.dataView.getUint32(frame + 8) !== data.byteLength
		) {
			throw new TypeError("nextPosition is unavailable once an entry's data is replaced");
		}
		return {
			sequence: origin.logId,
			offset: data.byteOffset - origin.byteOffset + data.byteLength,
		};
	}
}

const {
	TRANSACTION_LOG_FILE_HEADER_SIZE,
	TRANSACTION_LOG_ENTRY_HEADER_SIZE,
	TRANSACTION_LOG_ENTRY_LAST_FLAG,
	TRANSACTION_LOG_ENTRY_ABORTED_FLAG,
} = constants;

/**
 * Number of consecutive well-formed frames that, on their own, signal that real log data has
 * resumed after a framing break. Kept in step with `RESYNC_MIN_FRAMES` in
 * `src/binding/transaction_log/transaction_log_recovery.cpp`, which uses the same heuristic to
 * classify a break as mid-file corruption (valid entries follow) rather than a torn tail.
 */
const RESYNC_MIN_FRAMES = 8;

/**
 * Thrown when an entry's framing is broken. `resyncPosition` is the offset where valid framing
 * resumes, when one was found: the frames after a mid-log break are intact and reachable, and
 * only the broken span between `position` and `resyncPosition` is unreadable. It is `undefined`
 * for a torn tail, where nothing follows the break.
 *
 * The iterator is left positioned at `resyncPosition` (or at end-of-log when there is none), so a
 * caller that chooses to recover the entries past the break calls `next()` again.
 */
export class CorruptFrameError extends RangeError {
	/** Sequence number of the log file the break is in. */
	logId: number;
	/** Offset of the broken frame. */
	position: number;
	/** Offset where valid framing resumes, or `undefined` when nothing valid follows. */
	resyncPosition?: number;
	/** Bytes between the break and the resume point that cannot be read. */
	unreadableBytes: number;

	constructor(
		message: string,
		logId: number,
		position: number,
		resyncPosition: number | undefined
	) {
		super(
			resyncPosition === undefined
				? message
				: `${message}; valid framing resumes at ${resyncPosition.toString(16)}, ${
						resyncPosition - position
					} byte(s) unreadable`
		);
		this.name = 'CorruptFrameError';
		this.logId = logId;
		this.position = position;
		this.resyncPosition = resyncPosition;
		this.unreadableBytes = resyncPosition === undefined ? 0 : resyncPosition - position;
	}
}

/**
 * Thrown when an iterator advances past segments it never read and that can no longer be read —
 * typically ones retention purged while the reader lagged. The entries they held cannot be
 * recovered from this log, so a consumer replicating it must not treat the stream as contiguous.
 * Missing sequence numbers prove only that continuity is unknown, not that each held entries.
 *
 * The iterator is left positioned at the start of `resumeLogId`, so a caller that accepts the
 * discontinuity calls `next()` again to continue from there.
 *
 * Not a `RangeError`: this is not broken framing, and consumers classify those by class.
 */
export class TransactionLogGapError extends Error {
	/** Sequence number of the last segment this iterator read up to. */
	logId: number;
	/** Sequence number of the segment iteration resumes in. */
	resumeLogId: number;
	/** Segments between `logId` and `resumeLogId` that could not be read. Empty segments are not counted. */
	unavailableLogCount: number;

	constructor(logId: number, resumeLogId: number, unavailableLogCount: number) {
		super(
			`Transaction log iterator skipped ${unavailableLogCount} unavailable segment(s) between log ${logId} and log ${resumeLogId}; entries in them were not read`
		);
		this.name = 'TransactionLogGapError';
		this.logId = logId;
		this.resumeLogId = resumeLogId;
		this.unavailableLogCount = unavailableLogCount;
	}
}

/** Readable input ended before the iterator's physical `until` bound. Retry after input is available. */
export class TransactionLogUntilUnreachedError extends Error {
	logId: number;
	position: number;

	constructor(logId: number, position: number) {
		super(
			`Transaction log reader stopped at position ${position.toString(16)} of log ${logId}, short of the iterator it reads until`
		);
		this.name = 'TransactionLogUntilUnreachedError';
		this.logId = logId;
		this.position = position;
	}
}

/**
 * Whether a complete, in-bounds frame begins at `pos`. The only sane bound on an entry's length is
 * the written extent: a single entry can legitimately exceed the rotation threshold (the first
 * entry written to a fresh file is always written in full). A zero timestamp is the
 * end-of-entries marker, not a frame.
 */
function frameFits(dataView: DataView, pos: number, dataEnd: number): boolean {
	if (pos + TRANSACTION_LOG_ENTRY_HEADER_SIZE > dataEnd) {
		return false;
	}
	if (dataView.getFloat64(pos) === 0) {
		return false;
	}
	const length = dataView.getUint32(pos + 8);
	if (length === 0) {
		return false;
	}
	return pos + TRANSACTION_LOG_ENTRY_HEADER_SIZE + length <= dataEnd;
}

/**
 * Finds the offset in `[from, dataEnd)` where valid log framing resumes: a run of at least
 * `RESYNC_MIN_FRAMES` well-formed frames, or a run that lands exactly on `dataEnd`. Returns
 * `undefined` when nothing resumes (a torn tail).
 *
 * `dataEnd` must be the **written extent**, not the mapped capacity. The log's memory map is
 * pre-extended well past the data, and every offset inside that zero padding reads as an
 * end-of-entries marker — so scanning against the map would both lose the exact-end signal (the
 * chain can never land on a capacity that data does not reach) and, if a zero were accepted as a
 * terminator, let a chain "end" anywhere in megabytes of padding. Against the written extent the
 * end is a single offset, so a chain landing on it is ~1/2^32 to be coincidence.
 *
 * The JS counterpart of `findFramingResumeOffset()` in `transaction_log_recovery.cpp`, which the
 * open-time scan and the timestamp index use to keep walking past the same break.
 */
function findResyncPosition(dataView: DataView, from: number, dataEnd: number): number | undefined {
	const lastStart = dataEnd - TRANSACTION_LOG_ENTRY_HEADER_SIZE;
	for (let start = from; start <= lastStart; start++) {
		let pos = start;
		let frames = 0;
		while (frames < RESYNC_MIN_FRAMES && frameFits(dataView, pos, dataEnd)) {
			pos += TRANSACTION_LOG_ENTRY_HEADER_SIZE + dataView.getUint32(pos + 8);
			if (++frames >= RESYNC_MIN_FRAMES || pos === dataEnd) {
				return start;
			}
		}
	}
}

/**
 * Builds the report for a broken frame, with the offset iteration should continue from.
 */
function corruptFrame(
	message: string,
	transactionLog: TransactionLog,
	dataView: DataView,
	logBuffer: LogBuffer,
	position: number,
	limit: number,
	size: number,
	readUncommitted: boolean
): { error: CorruptFrameError; nextPosition: number } {
	// An uncommitted read's `limit` is the extent as of its last refresh, so resolve the live one
	// and let the resync reach entries appended since; a committed read stays bounded at the
	// watermark. Resolved here, on a break, because the getter crosses into native. Never the
	// mapped capacity: every offset in the map's zero fill reads as an end-of-entries marker, so
	// scanning against it both loses the exact-end signal and byte-scans megabytes of padding on
	// the JS thread, reporting a recoverable mid-log break as a torn tail (invariant 11). The
	// mapping carries the append-owned extent even after the store forgets a purged segment.
	let dataEnd = limit;
	if (readUncommitted) {
		dataEnd = Math.min(logBuffer.length, logBuffer.size ?? readableExtent(logBuffer));
	}
	const resyncPosition = findResyncPosition(dataView, position + 1, dataEnd);
	return {
		error: new CorruptFrameError(message, logBuffer.logId, position, resyncPosition),
		// With no resume point iteration is over, so land past `size` as well as the readable end:
		// a committed `size` that over-reports the mapped buffer would otherwise leave
		// `position < size`, and the next call would re-enter the loop and read off the end.
		nextPosition: resyncPosition ?? Math.max(dataEnd || limit, size, position + 1),
	};
}

function isUint32(value: unknown): value is number {
	return Number.isInteger(value) && (value as number) >= 0 && (value as number) <= 0xffffffff;
}

/**
 * Proves that `offset` is an entry boundary by walking frames from the segment header, resyncing
 * past a framing break as the reader does so that a position it yields after one is accepted.
 * Returns the last boundary at or below `offset` that ends a transaction (where batch state is
 * known without reading further back), or -1 when `offset` is not a boundary. `dataEnd` must be
 * the bound the reader itself would resync against.
 */
function startPositionAnchor(logBuffer: LogBuffer, offset: number, dataEnd: number): number {
	if (offset > dataEnd) {
		return -1;
	}
	const dataView = logBuffer.dataView;
	let position = TRANSACTION_LOG_FILE_HEADER_SIZE;
	let anchor = position;
	while (position < offset) {
		// the same checks, in the same order, as the reader's loop in next()
		if (position + TRANSACTION_LOG_ENTRY_HEADER_SIZE <= dataEnd) {
			if (!dataView.getFloat64(position)) {
				return -1;
			}
			const length = dataView.getUint32(position + 8);
			if (length !== 0 && position + TRANSACTION_LOG_ENTRY_HEADER_SIZE + length <= dataEnd) {
				position += TRANSACTION_LOG_ENTRY_HEADER_SIZE;
				const flags = logBuffer[position - 1];
				position += length;
				if ((flags & TRANSACTION_LOG_ENTRY_LAST_FLAG) !== 0) {
					anchor = position;
				}
				continue;
			}
		}
		const resyncPosition = findResyncPosition(dataView, position + 1, dataEnd);
		if (resyncPosition === undefined || resyncPosition > offset) {
			return -1;
		}
		position = anchor = resyncPosition;
	}
	return position === offset ? anchor : -1;
}

// Out-parameters of `seedBatchState()`: the batch state a sequential reader holds at the offset.
let seededEndedTransaction = true;
let seededTimestamp = Number.NaN;
let seededSkippingAborted = false;

/**
 * Replays the reader's transaction-start rule (see "Aborted batches" in
 * src/binding/transaction_log/DESIGN.md) over the frames in `[anchor, offset)`, which
 * `startPositionAnchor()` proved. A committed read runs this only once the watermark covers
 * `offset`: before that, the batch may still be marked aborted.
 */
function seedBatchState(logBuffer: LogBuffer, anchor: number, offset: number): void {
	const dataView = logBuffer.dataView;
	let endedTransaction = true;
	let previousTimestamp = Number.NaN;
	let skippingAborted = false;
	for (let position = anchor; position < offset;) {
		const timestamp = dataView.getFloat64(position);
		const length = dataView.getUint32(position + 8);
		position += TRANSACTION_LOG_ENTRY_HEADER_SIZE;
		const flags = logBuffer[position - 1];
		const aborted = (flags & TRANSACTION_LOG_ENTRY_ABORTED_FLAG) !== 0;
		if (endedTransaction || timestamp !== previousTimestamp || aborted) {
			skippingAborted = aborted;
		}
		endedTransaction = (flags & TRANSACTION_LOG_ENTRY_LAST_FLAG) !== 0;
		previousTimestamp = timestamp;
		position += length;
	}
	seededEndedTransaction = endedTransaction;
	seededTimestamp = previousTimestamp;
	seededSkippingAborted = skippingAborted;
}

/**
 * `startPositionAnchor()` for a start position in a mapped segment, against the bound the reader
 * would resync with: the committed extent for an offset at or below it, otherwise the written
 * extent. The live committed watermark is a batch boundary by construction and needs no walk.
 */
function proveStartPosition(
	transactionLog: TransactionLog,
	logBuffer: LogBuffer,
	offset: number,
	readUncommitted: boolean
): number {
	FLOAT_TO_UINT32[0] = transactionLog._lastCommittedPosition![0];
	const committedLogId = UINT32_FROM_FLOAT[1];
	const committedOffset = UINT32_FROM_FLOAT[0];
	if (committedLogId === logBuffer.logId && committedOffset === offset) {
		return offset;
	}
	const extent = readableExtent(logBuffer);
	let dataEnd = extent;
	if (!readUncommitted && committedLogId >= logBuffer.logId) {
		const committedEnd =
			committedLogId === logBuffer.logId ? Math.min(committedOffset, extent) : extent;
		if (offset <= committedEnd) {
			dataEnd = committedEnd;
		}
	}
	return startPositionAnchor(logBuffer, offset, dataEnd);
}

function notEntryBoundary(sequence: number, offset: number): RangeError {
	return new RangeError(
		`startPosition offset ${offset} is not an entry boundary of transaction log ${sequence}`
	);
}

/**
 * Returns an iterable for transaction entries within the specified range of timestamps
 * This iterable can be iterated over multiple times, and subsequent iterations will continue
 * from where the last iteration left off, allowing for iteration through the log file
 * to resume after more transactions have been committed.
 * @param start
 * @param end
 * @param exactStart - if this is true, the function will try to find the transaction that
 * exactly matches the start timestamp, and then return all subsequent transactions in the log
 * regardless of whether their timestamp is before or after the start
 */
Object.defineProperty(TransactionLog.prototype, 'query', {
	value(
		this: TransactionLog,
		{
			start,
			end,
			exactStart,
			startFromLastFlushed,
			readUncommitted,
			exclusiveStart,
			until,
			startPosition,
		}: TransactionLogQueryOptions = {}
	): TransactionLogIterator {
		let untilCursor = LogIterator.cursor(until);
		if (until !== undefined && (!untilCursor || !LogIterator.isFrom(untilCursor, this))) {
			throw new TypeError('until must be an iterator from query() on the same transaction log');
		}
		let startSequence = 0;
		let startOffset = 0;
		if (startPosition !== undefined) {
			if (start !== undefined || exactStart || startFromLastFlushed || exclusiveStart) {
				throw new TypeError(
					'startPosition cannot be combined with start, exactStart, exclusiveStart or startFromLastFlushed'
				);
			}
			// read once: an accessor must not change the value between the check and its use
			startSequence = startPosition?.sequence;
			startOffset = startPosition?.offset;
			if (!isUint32(startSequence) || startSequence === 0 || !isUint32(startOffset)) {
				throw new TypeError(
					'startPosition must be { sequence, offset } with a positive integer sequence and a non-negative integer offset'
				);
			}
			if (startOffset < TRANSACTION_LOG_FILE_HEADER_SIZE) {
				if (startOffset !== 0) {
					throw notEntryBoundary(startSequence, startOffset);
				}
				startOffset = TRANSACTION_LOG_FILE_HEADER_SIZE;
			}
		}
		if (!this._lastCommittedPosition) {
			// if this is the first time we are querying the log, initialize the last committed position and memory map cache
			const lastCommittedPosition = this._getLastCommittedPosition();
			this._lastCommittedPosition = new Float64Array(lastCommittedPosition.buffer);
			this._logBuffers = new Map<number, WeakRef<LogBuffer>>();
		}
		end ??= Number.MAX_VALUE;

		const transactionLog = this;
		let { logId: latestLogId, size } = loadLastPosition(this, !!readUncommitted);
		let logId = latestLogId;
		let position = 0;
		let dataView: DataView | undefined;
		// weak: this is a fast path over the `_logBuffers` cache, and a strong reference here
		// outlives every retention purge, keeping the unlinked segment's mapping resident for the
		// life of the process (HarperFast/harper#2337)
		let logBuffer: LogBuffer | undefined = this._currentLogBuffer?.deref(); // try the current one first
		let foundExactStart = false;
		// An exact-start lookup may jump from `stop` to `tail`: the native index proved no entry
		// between them has a timestamp at or below `start`. `stopLogId` 0 means no jump is pending.
		let stopLogId = 0;
		let stopPosition = 0;
		let tailLogId = 0;
		let tailPosition = 0;
		let segmentRemovals = 0;
		// Abort decisions are made where a transaction starts; see "Aborted batches" in
		// src/binding/transaction_log/DESIGN.md.
		let previousEndedTransaction = true;
		let previousTimestamp = Number.NaN;
		let skippingAborted = false;

		if (startSequence !== 0) {
			logId = startSequence;
			position = startOffset;
			start = 0;
		} else if (start === undefined && !startFromLastFlushed) {
			// if no start timestamp is specified, start from the last committed position
			position = size;
			if (position === 0) {
				// if the file is empty, start after the header
				position = TRANSACTION_LOG_FILE_HEADER_SIZE;
			}
			start = 0;
		} else {
			if (startFromLastFlushed) {
				// read from the last flushed position
				FLOAT_TO_UINT32[0] = this._getLastFlushed();
				if (FLOAT_TO_UINT32[0] === 0) {
					// no flushes have ever occurred, go to the beginning (which is actually after the file header)
					FLOAT_TO_UINT32[0] = this._findPosition(0);
				}
				start ??= 0; // if no start timestamp is specified, include all
			} else if (exactStart) {
				const startPosition = this._findExactStart(start!, EXACT_START_SPAN);
				FLOAT_TO_UINT32[0] = EXACT_START_SPAN[0];
				stopLogId = UINT32_FROM_FLOAT[1];
				stopPosition = UINT32_FROM_FLOAT[0];
				FLOAT_TO_UINT32[0] = EXACT_START_SPAN[1];
				tailLogId = UINT32_FROM_FLOAT[1];
				tailPosition = UINT32_FROM_FLOAT[0];
				segmentRemovals = EXACT_START_SPAN[2];
				FLOAT_TO_UINT32[0] = startPosition;
			} else {
				// otherwise, find the log file that contains the start timestamp, and find the position within that file
				FLOAT_TO_UINT32[0] = this._findPosition(start!);
			}
			// extract the log file ID from the 64-bit float returned by _findPosition, which is stored in the high 32 bits of the float
			logId = UINT32_FROM_FLOAT[1];
			// and position from the low 32 bits of the float
			position = UINT32_FROM_FLOAT[0];
			if (position === 0) {
				// if the file is empty, start after the header
				position = TRANSACTION_LOG_FILE_HEADER_SIZE;
			}
		}
		const positionedAt = position;
		if (
			stopLogId !== 0 &&
			pastStop(logId, position, stopLogId, stopPosition) &&
			mayJumpTo(untilCursor, tailLogId, tailPosition)
		) {
			stopLogId = 0;
			if (skipToTail(this, logId, position, tailLogId, tailPosition, segmentRemovals)) {
				logId = tailLogId;
				position = tailPosition;
				logBuffer = tailLogBuffer ?? logBuffer;
			}
			tailLogBuffer = undefined;
		}
		// Segments at or below this were never part of this iterator's history, so crossing them is
		// not a gap.
		let gapFloor = logId;
		let startUnmapped = false;
		let startMissing = false;

		if (logBuffer === undefined || logBuffer.logId !== logId) {
			// if the current log buffer is not the one we want, load the memory map
			logBuffer = getLogMemoryMap(this, logId);

			// if this is the latest, cache for easy access, unless...
			// if we are reading uncommitted, we might be a log file ahead of the committed transaction
			// also, it is pointless to cache the latest log file in a memory map on Windows, because it is not growable
			if (
				logBuffer &&
				latestLogId === logId &&
				!readUncommitted &&
				this._currentLogBuffer?.deref() !== logBuffer
			) {
				// only re-wrap on a change: a WeakRef per query() is an allocation on the hot path
				this._currentLogBuffer = new WeakRef(logBuffer);
			}

			if (logBuffer === undefined) {
				logBuffer = placeholderLogBuffer(logId);
				size = 0;
				startUnmapped = logId > 0;
				if (
					positionedAt <= TRANSACTION_LOG_FILE_HEADER_SIZE ||
					(logId > 0 && this.getLogFileSize(logId) > 0)
				) {
					// the starting segment is not written yet, or is live but could not be mapped: what
					// it holds past `position` is ours to read, so losing it unread is a gap
					gapFloor = logId - 1;
				}
			}
		}

		// See "Positioned starts" in src/binding/transaction_log/DESIGN.md.
		let startAnchor = -1;
		let startProofPending = false;
		if (startSequence !== 0) {
			if (!startUnmapped) {
				if (startOffset > TRANSACTION_LOG_FILE_HEADER_SIZE) {
					startAnchor = proveStartPosition(this, logBuffer, startOffset, !!readUncommitted);
					if (startAnchor < 0) {
						throw notEntryBoundary(startSequence, startOffset);
					}
					if (startAnchor === startOffset) {
						startAnchor = -1;
					}
				}
			} else {
				// whatever the segment held past the start is ours to read, so losing it is a gap
				gapFloor = logId - 1;
				if (this.getLogFileSize(logId) > 0) {
					startProofPending = startOffset > TRANSACTION_LOG_FILE_HEADER_SIZE;
				} else {
					const committedLogId = loadLastPosition(this, false).logId;
					// Missing below the watermark means purged; purge moves the watermark past any segment
					// it removes, so one at or past it was never written.
					if (logId >= committedLogId) {
						if (startOffset > TRANSACTION_LOG_FILE_HEADER_SIZE) {
							throw notEntryBoundary(startSequence, startOffset);
						}
						// The writer is on the written head or, after a rotation, the sequence past it;
						// only that second case needs the store's current sequence.
						const headLogId = loadLastPosition(this, true).logId;
						if (
							logId > headLogId + 1 ||
							(logId === headLogId + 1 && logId > this.getStats().currentSequenceNumber)
						) {
							throw new RangeError(
								`startPosition sequence ${logId} is past the end of the transaction log`
							);
						}
					}
				}
			}
		}

		dataView = logBuffer.dataView;

		if (latestLogId < logId) {
			size = 0;
		} else if (latestLogId > logId && !startUnmapped) {
			const cachedSize = logBuffer.size;
			if (cachedSize === undefined) {
				size = logBuffer.size = readableExtent(logBuffer);
			} else {
				size = cachedSize;
			}
		}

		let peeked: IteratorResult<PositionedTransactionEntry> | undefined;
		let peekedLogId = 0;
		let peekedPosition = 0;
		let closed = false;
		let needsCursorCheck = untilCursor !== undefined || startUnmapped || startAnchor >= 0;

		const iterator = new LogIterator(
			ITERATOR_TOKEN,
			transactionLog,
			function next() {
				// See "Iterator handoff" in src/binding/transaction_log/DESIGN.md.
				let scanEnd = size;
				if (needsCursorCheck) {
					if (peeked) {
						const result = peeked;
						if (!closed) {
							peeked = undefined;
							needsCursorCheck = untilCursor !== undefined;
						}
						return result;
					}
					if (untilCursor) {
						const limit = LogIterator.scanEnd(untilCursor, logBuffer!.logId, size);
						if (limit === undefined) {
							untilCursor = undefined;
							needsCursorCheck = startUnmapped || startAnchor >= 0;
						} else {
							if (
								position >= limit &&
								LogIterator.reached(
									untilCursor,
									logBuffer!.logId,
									position,
									position >= size &&
										logBuffer!.length > 0 &&
										position >= readableExtent(logBuffer!)
								)
							) {
								return { done: true, value: undefined };
							}
							scanEnd = limit;
						}
					}
					if (startUnmapped) {
						const mapped = getLogMemoryMap(transactionLog, logBuffer!.logId);
						if (mapped) {
							if (startProofPending) {
								startAnchor = proveStartPosition(
									transactionLog,
									mapped,
									position,
									!!readUncommitted
								);
								if (startAnchor < 0) {
									iterator.close();
									throw notEntryBoundary(mapped.logId, position);
								}
								if (startAnchor === position) {
									startAnchor = -1;
								}
								startProofPending = false;
							}
							logBuffer = mapped;
							dataView = mapped.dataView;
						} else {
							// Observe rotation before the extent, so an append racing rotation cannot be missed.
							const latestLogId = loadLastPosition(transactionLog, !!readUncommitted).logId;
							const fileSize = transactionLog.getLogFileSize(logBuffer!.logId);
							if (startProofPending && fileSize > 0 && position >= fileSize) {
								if (position > fileSize) {
									const error = notEntryBoundary(logBuffer!.logId, position);
									iterator.close();
									throw error;
								}
								// A retired segment's size is its marked logical end. An active one's can end
								// inside a torn frame (a read-only open does not recover it), so it waits to map.
								if (logBuffer!.logId < latestLogId) {
									startProofPending = false;
								}
							}
							if (logBuffer!.logId >= latestLogId || fileSize > position) {
								return endOfReadable(untilCursor, logBuffer!, position);
							}
							if (fileSize === 0) {
								// Probe from below the missing segment without moving its advertised cursor.
								startMissing = true;
								startProofPending = false;
							}
						}
						startUnmapped = false;
						needsCursorCheck = untilCursor !== undefined || startAnchor >= 0;
						size = 0;
					}
					if (startAnchor >= 0) {
						if (!readUncommitted) {
							FLOAT_TO_UINT32[0] = transactionLog._lastCommittedPosition![0];
							if (
								!pastStop(UINT32_FROM_FLOAT[1], UINT32_FROM_FLOAT[0], startSequence, position + 1)
							) {
								// Until the watermark passes the start, the enclosing batch may still be marked
								// aborted; its marker is synced before the watermark is released past it.
								return endOfReadable(untilCursor, logBuffer!, position);
							}
						}
						seedBatchState(logBuffer!, startAnchor, position);
						previousEndedTransaction = seededEndedTransaction;
						previousTimestamp = seededTimestamp;
						skippingAborted = seededSkippingAborted;
						startAnchor = -1;
						needsCursorCheck = untilCursor !== undefined;
					}
				}
				let timestamp: number;

				if (position >= size) {
					// our position is beyond the size limit, get the updated
					// size in case we can keep reading further from the same block
					const { logId: latestLogId, size: latestSize } = loadLastPosition(
						transactionLog,
						!!readUncommitted
					);
					size = latestLogId < logBuffer!.logId ? 0 : latestSize;
					if (latestLogId > logBuffer!.logId) {
						// if it is not the latest log, get the file size
						size = logBuffer!.size ?? (logBuffer!.size = readableExtent(logBuffer!));
						if (position >= size) {
							if (
								untilCursor &&
								LogIterator.reached(
									untilCursor,
									logBuffer!.logId,
									position,
									logBuffer!.length > 0 && position >= readableExtent(logBuffer!)
								)
							) {
								return { done: true, value: undefined };
							}
							// we can't read any further in this block, go to the next block
							const fromLogId = logBuffer!.logId - (startMissing ? 1 : 0);
							const nextLogBuffer = nextReadableLogBuffer(
								transactionLog,
								fromLogId,
								latestLogId,
								gapFloor
							);
							if (!nextLogBuffer && startMissing && startSequence !== 0) {
								// A purged start position whose successor is not readable yet: the loss is known
								// now, so report it and wait at the successor instead of reading as caught up.
								// the first successor with entries, past registered ones that are gone or empty
								let resumeLogId = transactionLog._nextLogId(logBuffer!.logId);
								let empty = 0;
								while (resumeLogId !== 0 && resumeLogId < latestLogId) {
									const fileSize = transactionLog.getLogFileSize(resumeLogId);
									if (fileSize > TRANSACTION_LOG_FILE_HEADER_SIZE) break;
									if (fileSize > 0) empty++;
									resumeLogId = transactionLog._nextLogId(resumeLogId);
								}
								if (resumeLogId === 0 || resumeLogId > latestLogId) {
									resumeLogId = latestLogId;
								}
								const lastLogId = Math.max(fromLogId, gapFloor);
								logBuffer = placeholderLogBuffer(resumeLogId);
								dataView = logBuffer.dataView;
								position = TRANSACTION_LOG_FILE_HEADER_SIZE;
								size = 0;
								gapFloor = resumeLogId - 1;
								startMissing = false;
								startUnmapped = true;
								needsCursorCheck = true;
								throw new TransactionLogGapError(
									lastLogId,
									resumeLogId,
									resumeLogId - 1 - lastLogId - empty
								);
							}
							if (nextLogBuffer) {
								startMissing = false;
								const unavailable = unavailableLogCount;
								dataView = nextLogBuffer.dataView;
								logBuffer = nextLogBuffer;
								if (latestLogId > logBuffer!.logId) {
									// it is non-current log file, we can safely use or cache the size
									size = logBuffer!.size ?? (logBuffer!.size = readableExtent(logBuffer!));
								} else {
									size = latestSize; // use the latest position from loadLastPosition
								}
								position = TRANSACTION_LOG_FILE_HEADER_SIZE;
								previousEndedTransaction = true;
								if (unavailable > 0) {
									throw new TransactionLogGapError(
										Math.max(fromLogId, gapFloor),
										logBuffer.logId,
										unavailable
									);
								}
							}
						}
					}
					scanEnd = untilCursor
						? (LogIterator.scanEnd(untilCursor, logBuffer!.logId, size) ?? size)
						: size;
				}

				if (position >= scanEnd) {
					return endOfReadable(untilCursor, logBuffer!, position);
				}
				let jumpRefused = false;
				// `size` is an entry boundary in both modes (only whole entries advance it), so the
				// pre-extended map must never be the bound: a torn length short of it would pass and
				// misframe every later read. The clamp covers a `size` that over-reports the buffer,
				// where `subarray` would silently truncate. The throw leaves `position` at the
				// resume point (HarperFast/harper#2016, #2063).
				let limit = Math.min(size, logBuffer!.length);
				do {
					try {
						timestamp = dataView!.getFloat64(position);
					} catch (error) {
						(error as Error).message += ` at position ${position.toString(16)} of log ${
							logBuffer!.logId
						} (size=${size}, log buffer length=${logBuffer!.length})`;
						throw error;
					}
					if (!timestamp) {
						// we have gone beyond the last transaction and reached the end
						return endOfReadable(untilCursor, logBuffer!, position);
					}

					if (position + TRANSACTION_LOG_ENTRY_HEADER_SIZE > limit) {
						const broken = corruptFrame(
							`Corrupt transaction log: truncated entry header at position ${position.toString(16)} of log ${
								logBuffer!.logId
							} (available=${limit - position})`,
							transactionLog,
							dataView!,
							logBuffer!,
							position,
							limit,
							size,
							!!readUncommitted
						);
						position = broken.nextPosition;
						previousEndedTransaction = true;
						throw broken.error;
					}
					const length = dataView!.getUint32(position + 8);
					if (length === 0 || position + TRANSACTION_LOG_ENTRY_HEADER_SIZE + length > limit) {
						const broken = corruptFrame(
							length === 0
								? `Corrupt transaction log entry at position ${position.toString(16)} of log ${
										logBuffer!.logId
									}: zero-length entry`
								: `Corrupt transaction log entry at position ${position.toString(16)} of log ${
										logBuffer!.logId
									}: declared length ${length} overruns the log (limit=${limit})`,
							transactionLog,
							dataView!,
							logBuffer!,
							position,
							limit,
							size,
							!!readUncommitted
						);
						position = broken.nextPosition;
						previousEndedTransaction = true;
						throw broken.error;
					}
					position += TRANSACTION_LOG_ENTRY_HEADER_SIZE;
					const flags = logBuffer![position - 1];
					const aborted = (flags & TRANSACTION_LOG_ENTRY_ABORTED_FLAG) !== 0;
					if (previousEndedTransaction || timestamp !== previousTimestamp || aborted) {
						skippingAborted = aborted;
					}
					previousEndedTransaction = (flags & TRANSACTION_LOG_ENTRY_LAST_FLAG) !== 0;
					previousTimestamp = timestamp;
					let matchesRange: boolean;
					if (skippingAborted) {
						matchesRange = false;
					} else if (foundExactStart) {
						// already found the exact start, only need to match on remaining conditions
						matchesRange = (!exclusiveStart || timestamp !== start) && timestamp < end;
					} else if (exactStart) {
						// in exact start mode, we are look for the exact identifying timestamp of the first transaction
						matchesRange = false;
						if (timestamp === start) {
							matchesRange = !exclusiveStart;
							// after finding this transaction, match all remaining (but still respecting end and exclusiveStart
							foundExactStart = true;
							stopLogId = 0;
						}
					} else {
						// no exact start, so just match on conditions
						matchesRange =
							(exclusiveStart ? timestamp > start! : timestamp >= start!) && timestamp < end;
					}
					// The native span was built over every indexed entry, aborted ones included, so a jump
					// is as valid past an aborted frame as past a live one.
					if (
						!matchesRange &&
						stopLogId !== 0 &&
						!jumpRefused &&
						pastStop(logBuffer!.logId, position + length, stopLogId, stopPosition)
					) {
						if (mayJumpTo(untilCursor, tailLogId, tailPosition)) {
							stopLogId = 0;
							position += length;
							if (
								skipToTail(
									transactionLog,
									logBuffer!.logId,
									position,
									tailLogId,
									tailPosition,
									segmentRemovals
								)
							) {
								if (tailLogBuffer) {
									logBuffer = tailLogBuffer;
									dataView = tailLogBuffer.dataView;
								}
								position = tailPosition;
								previousEndedTransaction = true;
								size = 0;
							}
							tailLogBuffer = undefined;
							return iterator.next();
						}
						jumpRefused = true;
					}
					const entryStart = position;
					position += length;
					if (matchesRange) {
						// fits in the same block, just subarray the data out
						return {
							done: false,
							value: new LogEntry(
								timestamp,
								previousEndedTransaction,
								logBuffer!.subarray(entryStart, position)
							),
						};
					}
					if (position >= scanEnd) {
						if (untilCursor && LogIterator.reached(untilCursor, logBuffer!.logId, position)) {
							return { done: true, value: undefined };
						}
						// move to the next log file
						const { logId: latestLogId, size: latestSize } = loadLastPosition(
							transactionLog,
							!!readUncommitted
						);
						size = latestLogId < logBuffer!.logId ? 0 : latestSize;
						if (latestLogId > logBuffer!.logId) {
							size = logBuffer!.size ?? readableExtent(logBuffer!);
							if (!readUncommitted) {
								logBuffer!.size = size;
							}
							if (position < size) {
								scanEnd = untilCursor
									? (LogIterator.scanEnd(untilCursor, logBuffer!.logId, size) ?? size)
									: size;
								limit = Math.min(size, logBuffer!.length);
								continue;
							}
							if (
								untilCursor &&
								LogIterator.reached(
									untilCursor,
									logBuffer!.logId,
									position,
									logBuffer!.length > 0 && position >= readableExtent(logBuffer!)
								)
							) {
								return { done: true, value: undefined };
							}

							const fromLogId = logBuffer!.logId;
							const nextLogBuffer = nextReadableLogBuffer(
								transactionLog,
								fromLogId,
								latestLogId,
								gapFloor
							);
							if (!nextLogBuffer) {
								// nothing past this segment is mappable yet (mid-rotation, 0-byte at
								// mmap time, FS race); stop cleanly rather than dereferencing an
								// undefined buffer, and pick it up on the next poll
								return endOfReadable(untilCursor, logBuffer!, position);
							}
							const unavailable = unavailableLogCount;
							logBuffer = nextLogBuffer;
							dataView = logBuffer.dataView;
							if (latestLogId === logBuffer.logId) {
								size = latestSize;
							} else {
								const cachedSize = logBuffer.size;
								if (cachedSize === undefined) {
									size = readableExtent(logBuffer);
									if (!readUncommitted) {
										logBuffer.size = size;
									}
								} else {
									size = cachedSize;
								}
							}
							position = TRANSACTION_LOG_FILE_HEADER_SIZE;
							previousEndedTransaction = true;
							if (unavailable > 0) {
								throw new TransactionLogGapError(
									Math.max(fromLogId, gapFloor),
									logBuffer.logId,
									unavailable
								);
							}
						}
						scanEnd = untilCursor
							? (LogIterator.scanEnd(untilCursor, logBuffer!.logId, size) ?? size)
							: size;
						limit = Math.min(size, logBuffer!.length);
					}
				} while (position < scanEnd);
				return endOfReadable(untilCursor, logBuffer!, position);
			},
			function control(operation, fromLogId, fromPosition, atSegmentEnd) {
				if (operation === 'peek') {
					if (peeked) {
						return peeked;
					}
					const result = iterator.next();
					if (!result.done) {
						peeked = result;
						needsCursorCheck = true;
						peekedLogId = logBuffer!.logId;
						peekedPosition =
							position - result.value.data.length - TRANSACTION_LOG_ENTRY_HEADER_SIZE;
					}
					return result;
				}
				if (operation === 'close') {
					closed = true;
					needsCursorCheck = true;
					peeked = { done: true, value: undefined };
					logBuffer = undefined;
					dataView = undefined;
					untilCursor = undefined;
					return;
				}
				if (closed) {
					return;
				}
				const boundLogId = peeked ? peekedLogId : logBuffer!.logId;
				const boundPosition = peeked
					? peekedPosition
					: startProofPending
						? TRANSACTION_LOG_FILE_HEADER_SIZE
						: position;
				if (operation === 'scanEnd') {
					if (boundLogId !== fromLogId) {
						return boundLogId > fromLogId! ? fromPosition : 0;
					}
					return boundPosition < fromPosition! ? boundPosition : fromPosition;
				}
				if (startProofPending) {
					return false;
				}
				return (
					pastStop(fromLogId!, fromPosition!, boundLogId, boundPosition) ||
					(!!atSegmentEnd &&
						boundLogId === fromLogId! + 1 &&
						boundPosition === TRANSACTION_LOG_FILE_HEADER_SIZE)
				);
			}
		);
		return iterator;
	},
});

/**
 * Stands in for a starting segment until next() maps it. It keeps that segment's `logId` so an
 * advance never restarts below the iterator's position.
 */
function placeholderLogBuffer(logId: number): LogBuffer {
	const logBuffer = Buffer.alloc(0) as unknown as LogBuffer;
	logBuffer.logId = logId;
	logBuffer.size = 0;
	logBuffer.dataView = new DataView(logBuffer.buffer);
	return logBuffer;
}

function endOfReadable(
	untilCursor: LogIterator | undefined,
	logBuffer: LogBuffer,
	position: number
): IteratorResult<PositionedTransactionEntry> {
	if (
		untilCursor &&
		LogIterator.reached(
			untilCursor,
			logBuffer.logId,
			position,
			logBuffer.length > 0 && position >= readableExtent(logBuffer)
		) === false
	) {
		throw new TransactionLogUntilUnreachedError(logBuffer.logId, position);
	}
	return { done: true, value: undefined };
}

function pastStop(logId: number, position: number, stopLogId: number, stopPosition: number) {
	return logId > stopLogId || (logId === stopLogId && position >= stopPosition);
}

function mayJumpTo(untilCursor: LogIterator | undefined, logId: number, position: number) {
	// A jump can land on the bound, but cannot pass it. Offsets are integer byte positions.
	return !untilCursor || LogIterator.reached(untilCursor, logId, position - 1) !== true;
}

// Out-parameter of `skipToTail()`: the tail's mapping when it is in another segment. Set only on
// success and cleared by callers once used, so it never pins a mapping (invariant 30).
let tailLogBuffer: LogBuffer | undefined;

/**
 * Whether an exact-start lookup at `position` of `fromLogId` may take its one-shot jump to the tail.
 * next() calls it on a frame boundary, so a mapping error leaves a resumable cursor; from query()
 * the error escapes before any iterator exists. The removal
 * check follows the mapping and holds the store's lock, so a purge either declines the jump (the
 * scan then reports the gap) or follows it like a purge of segments already read.
 */
function skipToTail(
	transactionLog: TransactionLog,
	fromLogId: number,
	position: number,
	tailLogId: number,
	tailPosition: number,
	segmentRemovals: number
): boolean {
	tailLogBuffer = undefined;
	if (tailLogId === fromLogId) {
		return tailPosition > position;
	}
	if (tailLogId < fromLogId) {
		return false;
	}
	const mapped = getLogMemoryMap(transactionLog, tailLogId);
	if (mapped === undefined || transactionLog._segmentRemovals() !== segmentRemovals) {
		return false;
	}
	tailLogBuffer = mapped;
	return true;
}

// Out-parameter of `nextReadableLogBuffer()`: how many skipped sequence numbers above `gapFloor`
// could not be read. A module slot, so an ordinary advance allocates nothing.
let unavailableLogCount = 0;

/**
 * Maps the next readable segment after `fromLogId`, skipping a run retention has deleted —
 * stopping at the hole wedges the iterator there for every later poll (invariant 30).
 *
 * The jump target is `_nextLogId()`, the successor over the store's registered segments — *not*
 * `_findPosition(0)`, which names the bottom of the contiguous run ending at the current segment
 * and so lands *past* a survivor sitting between two holes.
 */
function nextReadableLogBuffer(
	transactionLog: TransactionLog,
	fromLogId: number,
	latestLogId: number,
	gapFloor: number
): LogBuffer | undefined {
	unavailableLogCount = 0;
	let candidateLogId = fromLogId + 1;
	while (candidateLogId <= latestLogId) {
		const logBuffer = getLogMemoryMap(transactionLog, candidateLogId);
		if (logBuffer) {
			if (
				candidateLogId === latestLogId ||
				readableExtent(logBuffer) > TRANSACTION_LOG_FILE_HEADER_SIZE
			) {
				return logBuffer;
			}
		} else {
			const fileSize = transactionLog.getLogFileSize(candidateLogId);
			if (fileSize > TRANSACTION_LOG_FILE_HEADER_SIZE) {
				// the store still has entries in it, so it is durable history that is merely
				// unmappable right now; stop and pick it up on the next poll
				return;
			}
			if (fileSize === 0 && candidateLogId > gapFloor) {
				unavailableLogCount++;
			}
		}
		// A registered segment can also be absent — unlinked out of band, or by another
		// process's retention, before this process's purge run forgets it. Its successor can
		// be absent too, so keep probing rather than stopping at the first one that will not
		// map: stopping there is the permanent wedge this function exists to prevent.
		const nextLogId = transactionLog._nextLogId(candidateLogId);
		if (nextLogId === 0) {
			return;
		}
		unavailableLogCount += Math.max(0, nextLogId - 1 - Math.max(candidateLogId, gapFloor));
		candidateLogId = nextLogId;
	}
}

/**
 * The bound for reading `logBuffer`. Native advances this append-owned extent only after a
 * successful write. It remains attached to the mapping after purge forgets the file object, so
 * readers retain committed history without interpreting a partial failed append as another frame.
 */
function readableExtent(logBuffer: LogBuffer): number {
	const extent = (logBuffer as Partial<LogBuffer>).readableExtent;
	if (extent === undefined) {
		throw new Error(`Transaction log buffer ${logBuffer.logId} has no readableExtent`);
	}
	return Math.min(logBuffer.length, extent);
}

function getLogMemoryMap(transactionLog: TransactionLog, logId: number): LogBuffer | undefined {
	if (logId <= 0) {
		return;
	}
	let logBuffer = transactionLog._logBuffers!.get(logId)?.deref();
	if (logBuffer) {
		// if we have a cached buffer, return it
		return logBuffer;
	}
	try {
		logBuffer = transactionLog._getMemoryMapOfFile(logId);
	} catch (error) {
		(error as Error).message += ` (log file ID: ${logId})`;
		throw error;
	}
	if (!logBuffer) {
		return;
	}
	logBuffer.logId = logId;
	logBuffer.dataView = new DataView(logBuffer.buffer);
	mappingOrigins.set(logBuffer.buffer, {
		logId,
		byteOffset: logBuffer.byteOffset,
		dataView: logBuffer.dataView,
	});
	transactionLog._logBuffers!.set(logId, new WeakRef(logBuffer)); // add to cache
	let maxMisses = 3;
	for (const [logId, reference] of transactionLog._logBuffers!) {
		// clear out any references that have been collected
		if (reference.deref() === undefined) {
			transactionLog._logBuffers!.delete(logId);
		} else if (--maxMisses === 0) {
			break;
		}
	}
	return logBuffer;
}

function loadLastPosition(
	transactionLog: TransactionLog,
	readUncommitted: boolean
): { logId: number; size: number } {
	// atomically copy the full 64-bit last committed position word to a local variable so we can read it without memory tearing
	FLOAT_TO_UINT32[0] = transactionLog._lastCommittedPosition![0];
	let logId = UINT32_FROM_FLOAT[1];
	let size = 0;

	if (readUncommitted) {
		// if we are reading uncommitted transactions, we need to read the entire log file to find the latest position
		let nextSize = 0;
		let nextLogId = logId || 1;
		while (true) {
			nextSize = transactionLog.getLogFileSize(nextLogId);
			if (nextSize === 0) {
				// if the size is zero, there is no next log file, we are done
				break;
			} else {
				size = nextSize;
				logId = nextLogId++;
			}
		}
	} else {
		// otherwise, just use the last committed position, which indicates the latest committed transaction in the log
		size = UINT32_FROM_FLOAT[0];
	}
	return { logId, size };
}
