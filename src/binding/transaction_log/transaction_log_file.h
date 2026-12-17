#ifndef __TRANSACTION_LOG_FILE_H__
#define __TRANSACTION_LOG_FILE_H__

#include <chrono>
#include <algorithm>
#include <filesystem>
#include <mutex>
#include <map>
#include <atomic>
#include <functional>
#include <limits>
#include <string>
#include <utility>
#include "core/debug.h"
#include "core/encoding.h"
#include "core/exception.h"
#include "core/platform.h"
#include "transaction_log/transaction_log_recovery.h"

#ifdef _WIN32
	#define PLATFORM_WINDOWS
#else
	#define PLATFORM_POSIX
#endif

#ifdef PLATFORM_WINDOWS
	// prevent Windows macros from interfering with our function names
	#define WIN32_LEAN_AND_MEAN
	#ifndef NOMINMAX
		#define NOMINMAX
	#endif
	#include <windows.h>
	#include <io.h>

// define iovec for Windows compatibility
struct iovec {
	void* iov_base;
	size_t iov_len;
};
#else
	#include <fcntl.h>
	#include <unistd.h>
	#include <sys/uio.h>
	#include <sys/mman.h>
#endif
#include <sys/stat.h>

#define TRANSACTION_LOG_ENABLE_ANONYMOUS_OVERLAY 1
/**
 * `bytesLanded` value meaning the platform could not tell us how much of a failed append reached
 * the file. The caller must then retire the file rather than erase a range it cannot bound.
 */
#define TRANSACTION_LOG_BYTES_LANDED_UNKNOWN (-1)

namespace rocksdb_js {

/**
 * Parses a transaction-log segment filename into its sequence number. The only
 * accepted form is what the writer produces — `<sequence>.txnlog`, a positive
 * decimal uint32 with no leading zeros, sign or padding — so a name this store
 * could not have written is rejected rather than prefix-parsed into an identity
 * that collides with a real segment's. Non-throwing and allocation-free:
 * discovery runs it on every `.txnlog` of every open, floor option or not.
 */
bool parseTransactionLogSegmentName(const std::string& filename, uint32_t& sequenceNumber);

/**
 * Path of the fixed-size append-boundary marker paired with a transaction-log
 * segment. Markers live outside the store directory so existing directory
 * listings and backup enumeration continue to contain only log data.
 */
std::filesystem::path transactionLogAppendBoundaryMarkerPath(
	const std::filesystem::path& logPath
);

/**
 * Reads a persisted append boundary. Returns 0 when no marker exists or the
 * marker records a clean segment; throws when an existing marker is malformed.
 */
uint32_t readTransactionLogAppendBoundaryMarker(
	const std::filesystem::path& logPath
);

class TransactionLogFormatException final : public std::exception {
	std::string message;
public:
	explicit TransactionLogFormatException(std::string msg) noexcept : message(std::move(msg)) {}
	const char* what() const noexcept override { return message.c_str(); }
};

/**
 * A segment written by a newer release. Unlike a malformed segment it fails the store: skipping it
 * would hide its history and let this build append older-format segments after it.
 */
class TransactionLogVersionException final : public std::exception {
	std::string message;
public:
	explicit TransactionLogVersionException(std::string msg) noexcept : message(std::move(msg)) {}
	const char* what() const noexcept override { return message.c_str(); }
};

/**
 * Returns false for anything open() rejects as malformed, so the normal open path handles it.
 */
bool checkTransactionLogSegmentVersion(const std::filesystem::path& logPath);

std::string unsupportedVersionMessage(const std::filesystem::path& logPath, unsigned version);

class TransactionLogOpenException final : public std::exception {
	std::string message;
public:
	explicit TransactionLogOpenException(std::string msg) noexcept : message(std::move(msg)) {}
	const char* what() const noexcept override { return message.c_str(); }
};

/** A marker failure makes the safe logical end unknowable and must fail load. */
class TransactionLogAppendBoundaryException final : public std::exception {
	std::string message;
public:
	explicit TransactionLogAppendBoundaryException(std::string msg) noexcept : message(std::move(msg)) {}
	const char* what() const noexcept override { return message.c_str(); }
};

/** A sync that could not open its file. Nothing was synced, so unlike a failed sync it can be repeated. */
class TransactionLogSyncNotAttempted final : public std::exception {
	std::string message;
public:
	explicit TransactionLogSyncNotAttempted(std::string msg) noexcept : message(std::move(msg)) {}
	const char* what() const noexcept override { return message.c_str(); }
};

/**
 * How much of a failed append reached the file, derived from where the file
 * pointer ended up relative to the offset the batch started writing at.
 *
 * A pointer BEHIND the origin is not "nothing landed" — it is nonsense for a
 * write, and reporting 0 would tell the caller there is nothing to erase and
 * nothing to retire, leaving the file appendable over a partial entry. Report
 * it as unknown so the caller retires the file instead.
 *
 * Used by the Windows append path (`WriteFile` does not promise to set
 * `lpNumberOfBytesWritten` on failure); defined here, unconditionally, so it
 * is testable off Windows.
 */
inline int64_t landedBytesFromFilePointer(int64_t pointerAfterWrite, int64_t writeOrigin) {
	int64_t landed = pointerAfterWrite - writeOrigin;
	return landed >= 0 ? landed : TRANSACTION_LOG_BYTES_LANDED_UNKNOWN;
}

} // namespace rocksdb_js

#define TRANSACTION_LOG_TOKEN 0x574f4f46
#define TRANSACTION_LOG_FILE_TIMESTAMP_POSITION 5
#define TRANSACTION_LOG_FILE_HEADER_SIZE 13
#define TRANSACTION_LOG_ENTRY_HEADER_SIZE 13
#define TRANSACTION_LOG_ENTRY_LAST_FLAG 0x01
#define TRANSACTION_LOG_FORMAT_VERSION 1
// Set on the first entry of a batch whose commit failed terminally; readers skip the whole batch.
#define TRANSACTION_LOG_ENTRY_ABORTED_FLAG 0x02
#define TRANSACTION_LOG_APPEND_BOUNDARY_MARKER_TOKEN 0x52455449
#define TRANSACTION_LOG_APPEND_BOUNDARY_MARKER_SIZE 12

#ifdef ROCKSDB_JS_NATIVE_TESTS
// Forward declaration so that the friend designation inside namespace
// rocksdb_js can refer to the global-scope test accessor.
struct WriteBatchToFileTestAccessor;
struct EraseTailTestAccessor;
#endif

namespace rocksdb_js {

// forward declarations
struct MemoryMap;
struct TransactionLogEntryBatch;

/**
 * What one segment's timestamp index proves about a target timestamp, for an exact-start lookup
 * deciding which part of the log it can skip.
 */
struct TimestampSpan final {
	/**
	 * Offset past which no indexed entry has a timestamp at or below the target; 0 when no indexed
	 * entry can.
	 */
	uint32_t lastAtOrBelow = 0;
	/**
	 * The last batch boundary at or before the end of the indexed region; nothing past the indexed
	 * region has been examined. A skip lands here, so a reader never resumes inside a batch whose
	 * first entry (and its flags) it has not read.
	 */
	uint32_t indexedBatchEnd = 0;
	/** The last framing break in the indexed region (0 when none); a skip must not cross one. */
	uint32_t lastBreak = 0;
	/** The last batch boundary before the first framing break. */
	uint32_t batchEndBeforeBreak = 0;
	/** Indexing reached the segment's written extent. */
	bool complete = false;
};

struct TransactionLogFile final {
	/**
	 * The path to the transaction log file.
	 */
	std::filesystem::path path;

	/**
	 * The sequence number of the transaction log file.
	 */
	uint32_t sequenceNumber;

#ifdef PLATFORM_WINDOWS
	/**
	 * The Windows file handle for the transaction log file.
	 */
	HANDLE fileHandle = INVALID_HANDLE_VALUE;
#else
	/**
	 * The POSIX file descriptor for the transaction log file.
	 */
	int fd = -1;
#endif

	/**
	 * The version of the file format.
	 */
	uint8_t version = TRANSACTION_LOG_FORMAT_VERSION;

	/**
	 * The timestamp of the most recent transaction log batch that has been
	 * written to the file.
	 */
	double timestamp;

	/**
	 * The size of the file in bytes.
	 */
	std::atomic<uint32_t> size = 0;

	/**
	 * The size of the file at the last flush operation.
	 */
	uint32_t lastFlushedSize = 0;

	/**
	 * Advanced by every in-place abort marker (markEntryAborted), which rewrites a byte without
	 * growing the file, so a flush must compare it as well as the size. Guarded by fileMutex.
	 */
	uint64_t mutationGeneration = 0;

	/** `mutationGeneration` as of the last successful sync. Guarded by fileMutex. */
	uint64_t lastFlushedGeneration = 0;

	/**
	 * `mutationGeneration` as of the last failed sync. After a failed fsync the kernel may have
	 * cleaned pages it never wrote, so a marker at or below it is not made durable by a later sync:
	 * syncThrough() refuses it and the caller writes it again. Guarded by fileMutex.
	 */
	uint64_t failedGeneration = 0;

	/**
	 * Serializes syncs, so a sync that is already covered returns without another fdatasync: one sync
	 * releases every abort marker written before it began. Lock order: syncMutex -> fileMutex.
	 */
	std::mutex syncMutex;

	/**
	 * Offset just past the last entry that closed a transaction (carried
	 * `TRANSACTION_LOG_ENTRY_LAST_FLAG`), as observed by the open-time recovery
	 * scan; 0 if this file holds no complete transaction or was never scanned.
	 * Only written by recoverTail() / scanForLastCompleteTransactionEnd() before
	 * the store is published, and read by TransactionLogStore::load() to seed the
	 * committed watermark — see scanForLastCompleteTransactionEnd() for files that
	 * skip recovery.
	 */
	std::atomic<uint32_t> lastCompleteTransactionEnd = 0;

	/**
	 * The time of the last write to this file, kept in-memory to avoid a
	 * stat() syscall on every commit for the maxAgeThreshold check and on
	 * every stats poll for the retention gauges. Seeded to "now" at
	 * construction, corrected to the on-disk mtime when an existing file is
	 * registered (TransactionLogStore::registerLogFile) or opened, and
	 * updated after each successful writeEntries() call. Atomic because
	 * collectStats() reads it without holding writeMutex.
	 */
	std::atomic<std::chrono::system_clock::time_point> fileLastWriteTime = std::chrono::system_clock::now();

	/**
	 * The memory map of the file. Guarded by fileMutex: every read, copy, and
	 * reassignment of this shared_ptr (and every mutation of the pointed-to
	 * MemoryMap, e.g. the MAP_FIXED overlay) must hold fileMutex. Concurrent
	 * access to a single shared_ptr instance where one party writes is a data
	 * race. The mapping is created/replaced only in getMemoryMapLocked(), which
	 * requires fileMutex; the public getMemoryMap() wrapper acquires it.
	 *
	 * Held with a strong reference only while this is the store's current
	 * (actively-written) log file — the writer extends the MAP_FIXED overlay
	 * through it and findPositionByTimestamp indexes against it. Once the file is
	 * frozen (rotated out via downgradeMapToFrozen), the strong reference is
	 * dropped and the map lives in `frozenMapCache` instead, so the JS external
	 * buffer becomes its sole owner and the mapping is unmapped when JS releases
	 * it. (POSIX only; Windows always retains a strong reference here.)
	 *
	 * Lock order is fileMutex -> indexMutex (open() holds fileMutex and reaches
	 * findPositionByTimestamp() -> indexMutex). findPositionByTimestamp() honors
	 * that order: it takes fileMutex only for the getMemoryMapLocked() call and
	 * releases it before taking indexMutex for the scan, so it never holds both
	 * in the opposite order.
	 */
	std::shared_ptr<MemoryMap> memoryMap = nullptr;

	/**
	 * Weak handle to the most recent map handed out for a frozen file. Lets
	 * concurrent/subsequent readers of the same frozen log share one mapping
	 * while a strong reference (a live JS external buffer, or a transient caller)
	 * still exists, without the file itself retaining the mapping: when the last
	 * such reference is released the mapping is unmapped. Re-mapped on demand if
	 * it has expired by the time another reader asks.
	 */
	std::weak_ptr<MemoryMap> frozenMapCache;

	// Smallest capacity handed to a reader; append admission preserves every live view.
	// Guarded by fileMutex, and retained even after readers release their views.
	uint32_t readerCapacity = 0;

#if TRANSACTION_LOG_ENABLE_ANONYMOUS_OVERLAY && defined(PLATFORM_POSIX)
	/**
	 * The file size at which the last MAP_FIXED overlay was applied over the
	 * anonymous base mapping. Used to avoid redundant mmap calls; only
	 * re-overlay when the file has grown past the current overlay's page
	 * boundary.
	 */
	std::atomic<uint32_t> lastOverlaySize = 0;
#endif

	/**
	 * The mutex used to protect the file (open/close, read/write, etc).
	 */
	std::mutex fileMutex;

	std::map<double, uint32_t> positionByTimestampIndex;
	uint32_t lastIndexedPosition = TRANSACTION_LOG_FILE_TIMESTAMP_POSITION;
	/**
	 * How far findPositionByTimestamp() has already searched, without success, for the point
	 * where framing resumes after the break now sitting at lastIndexedPosition. The byte-wise
	 * search spans the whole corrupt gap and runs under the store's dataSetsMutex, so repeating
	 * it on every seek would stall writers and readers alike; a search is only worth redoing once
	 * the mapped region has grown past what it already covered. Zero whenever lastIndexedPosition
	 * is not parked at an unresolved break: both paths that leave a break clear it, as does
	 * resetTimestampIndex(), and the paths that advance through a well-framed entry cannot run
	 * while parked (the walk re-detects the break before reaching them).
	 */
	uint32_t resyncSearchedExtent = 0;
	/**
	 * Bounds on the indexed entries positionByTimestampIndex omits because their timestamp is below
	 * the running maximum. Constant-size on purpose: they only have to say whether a segment can
	 * hold a target timestamp and where its last such candidate ends (see TimestampSpan).
	 */
	double minOutOfOrderTimestamp = std::numeric_limits<double>::infinity();
	uint32_t lastOutOfOrderEnd = 0;
	/** End of the last indexed entry that closed a batch (TRANSACTION_LOG_ENTRY_LAST_FLAG). */
	uint32_t lastIndexedBatchEnd = TRANSACTION_LOG_FILE_HEADER_SIZE;
	/** lastIndexedBatchEnd when the index walk reached its first framing break; 0 when none. */
	uint32_t batchEndBeforeIndexedBreak = 0;
	/** Offset of the last framing break the index walk reached; 0 when none. */
	uint32_t lastIndexedBreak = 0;
	std::mutex indexMutex;

	/**
	 * True once an entry batch has been appended to this file since it was (re)opened.
	 * findPositionByTimestamp() only corrects this->size down to the true written extent (the
	 * reopen path, where size is seeded from a memory-map-padded on-disk size) while this is
	 * false — i.e. during startup replay, when there are no concurrent writers. Once appends
	 * begin, a zero timestamp encountered while indexing is a transient artifact of the reader's
	 * memory-map view lagging a concurrent append (size is bumped only after the bytes are
	 * written), so the read path must NOT mutate the append-owned size — doing so truncates the
	 * counter and freezes the index, intermittently hiding committed entries (HarperFast/harper#1148).
	 */
	std::atomic<bool> hasAppendedSinceOpen = false;

	/**
	 * Largest entry key appended in this process. It is the file's largest key only while
	 * `appendMaxExact`: this process created the file, so every entry in it was appended here.
	 * Guarded by fileMutex.
	 */
	double appendMaxKey = 0;
	bool appendMaxExact = false;

	/**
	 * Largest entry key a purge scan proved this file holds. `scannedExtent` is 0 for a rotated file,
	 * which never changes again, else the size the scan covered. Guarded by fileMutex.
	 */
	double scannedMaxKey = 0;
	bool maxKeyScanned = false;
	uint32_t scannedExtent = 0;

	/**
	 * True once a failed append may have left bytes past `size`. The file is refused for further
	 * appends; the store persists `size` to the preallocated boundary marker before rotating, so the
	 * orphaned bytes remain outside the logical file both now and after restart instead of becoming a
	 * mid-file break with valid entries on both sides (HarperFast/rocksdb-js#748).
	 */
	std::atomic<bool> appendBoundaryLost = false;

	/**
	 * Last safe logical extent persisted after an uncertain append. A non-zero
	 * value is authoritative across restarts even when the physical file still
	 * contains orphaned bytes beyond it.
	 */
	std::atomic<uint32_t> retiredAppendBoundary = 0;

	/** Whether this store-owned file maintains a persistent boundary marker. */
	bool appendBoundaryMarkerEnabled = false;

	/**
	 * When true, open() touches nothing on disk: the fd/handle is opened
	 * read-only without creating the file or its parent directory, an existing
	 * append-boundary marker is read but never created, repaired, or removed,
	 * an empty file is rejected instead of header-initialized, and (Windows)
	 * the mapping path neither pre-extends nor SetEndOfFile()s. Set for files
	 * owned by a read-only/secondary open, whose log directory may belong to a
	 * live writer in another process (see TransactionLogStore::readOnly).
	 */
	bool readOnly = false;

	/**
	 * Suppresses repeated backup warnings for the same malformed segment. The extent remains
	 * unresolved so each backup still verifies whether the segment has since become readable.
	 */
	std::atomic<bool> malformedBackupWarningEmitted = false;

	/** Empty when the last removeFile() succeeded or the file was already gone. */
	std::error_code lastRemoveError;

	/**
	 * Copy of lastRemoveError taken under fileMutex. The field is a plain
	 * std::error_code, so an unlocked read can tear its value/category pair
	 * against a concurrent retirement or close removing the same file.
	 */
	std::error_code getLastRemoveError();

	TransactionLogFile(
		const std::filesystem::path& p,
		const uint32_t seq,
		bool appendBoundaryMarkerEnabled = false
	);

	// prevent copying
	TransactionLogFile(const TransactionLogFile&) = delete;
	TransactionLogFile& operator=(const TransactionLogFile&) = delete;

	~TransactionLogFile();

	/**
	 * Closes the log file.
	 */
	void close();

	/**
	 * Flushes any buffered data to disk, including abort markers written since the last flush.
	 */
	void flush();

	/**
	 * Sets TRANSACTION_LOG_ENTRY_ABORTED_FLAG on the entry header at `offset`, as `current | 0x02`,
	 * writing that one byte and nothing else. The header must start a frame inside the logical extent
	 * and carry `expectedTimestamp`. Returns the mutation generation a syncThrough() must reach for the
	 * marker to be durable. An entry already marked is written again: after a failed sync the kernel
	 * may have dropped the dirty page, so a retry must dirty it anew. Throws on a mismatch or I/O error.
	 */
	uint64_t markEntryAborted(uint32_t offset, double expectedTimestamp);

	/**
	 * Makes the next flush() sync this file even when it is closed and nothing is appended to it:
	 * for a segment an earlier process may have left unsynced.
	 */
	void requireSync();

	/** Syncs the file unless a sync since `generation` was reached already covers it. */
	void syncThrough(uint64_t generation);

	/**
	 * Persists the current logical size as the last safe boundary. The marker is
	 * preallocated before the first append, so retirement overwrites a fixed extent
	 * rather than extending it. Throws unless persistence succeeds.
	 */
	void persistAppendBoundaryRetirement();

	/**
	 * Gets the last write time of the log file or throws an error if the file
	 * does not exist.
	 */
	std::chrono::system_clock::time_point getLastWriteTime();

	/**
	 * Checks if the log file is currently open.
	 */
	inline bool isOpen() const {
#ifdef PLATFORM_WINDOWS
		return this->fileHandle != INVALID_HANDLE_VALUE;
#else
		return this->fd != -1;
#endif
	}

	/**
	 * Opens the log file for reading and writing.
	 */
	void open(const double latestTimestamp);

	/**
	 * Opens an existing log file without creating either it or its parent.
	 * Returns false when the pathname is absent at the atomic OS open.
	 */
	bool openExisting(const double latestTimestamp);

	/**
	 * Open-time crash recovery for the v1 format. Scans the file's framing and,
	 * if a torn/partial entry is detectable at the tail (e.g. an O_APPEND short
	 * write interrupted by a crash), truncates the file back to the last valid
	 * entry boundary and flushes. A Windows file is pre-extended with zeros, so a
	 * durable entry header whose payload was only partly written is indistinguishable
	 * from a complete payload ending in zeros and is not detectable without a checksum.
	 * If a framing break is found mid-file with valid
	 * entries still following it, the file is left intact — truncating would
	 * discard committed/replicated entries — and the break is logged so the
	 * reader's per-entry guards can surface it. Then, via
	 * discardUnclosedTransaction(), drops any whole entries left over from a batch
	 * that never closed. Must be called after open() and before the file receives
	 * any appends; only meaningful for the active (current) log file. Bytes before
	 * protectedPosition are retained because txn.state proves RocksDB flushed them.
	 */
	void recoverTail(uint32_t protectedPosition = 0);

	/**
	 * Open-time framing scan via positional header reads. Precondition: the caller
	 * holds fileMutex. Throws DBException if a read fails or is short of the
	 * requested bytes — that is not a torn tail. Recovery bounds the walk by
	 * this->size (append-owned written extent), not the mapped/pre-extended size.
	 */
	RecoveryScan scanRecoveryLocked(
		double plausibleBound = std::numeric_limits<double>::infinity(),
		std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt
	);

	/**
	 * Drops the trailing entries of a transaction that never closed, so the file
	 * ends on a transaction boundary. Unlike the torn-tail truncation these are
	 * whole, well-framed entries — only the batch's final entry carries
	 * `TRANSACTION_LOG_ENTRY_LAST_FLAG`, so a crash mid-batch leaves valid framing
	 * around an incomplete transaction. Keeping them would let the *next* batch's
	 * flag close the phantom group once the committed watermark moves past them.
	 *
	 * No-op unless the scan proves the run is exactly one interrupted batch of a
	 * flag-setting writer (see `RecoveryScan::unclosedTailIsOneTransaction` and
	 * `lastCompleteTransactionEnd`); ambiguous tails are kept and warned about.
	 * Called by recoverTail() with fileMutex held.
	 *
	 * @param scan       The scan recoverTail() already ran on this file.
	 * @param entriesEnd End of the entries after any torn-tail truncation.
	 * @param protectedPosition Earliest offset that recovery may erase.
	 */
	void discardUnclosedTransaction(
		const RecoveryScan& scan, uint32_t entriesEnd, uint32_t protectedPosition
	);

	/**
	 * The offset this file must end at so it does not end mid-transaction:
	 * `scan.lastCompleteTransactionEnd` when the scan proves the trailing run is
	 * one interrupted batch of a flag-setting writer, otherwise `entriesEnd`
	 * (keep the bytes). Warns about the ambiguous cases it keeps. Shared by the
	 * two ways a file can be shortened — erasing the bytes
	 * (discardUnclosedTransaction) and retiring the segment at a lower logical
	 * boundary — so the two cannot drift apart. Caller holds fileMutex.
	 */
	uint32_t unclosedTransactionBoundary(
		const RecoveryScan& scan, uint32_t entriesEnd, uint32_t protectedPosition
	);
	void resetTimestampIndex();

	/**
	 * Returns the offset just past this file's last complete transaction (0 if it
	 * holds none). recoverTail() already computes this for the active file; this
	 * is for the older, rotated files the store walks back through when the active
	 * one ends mid-transaction. Throws DBException on I/O failure; load() catches
	 * that and falls back toward txn.state.
	 */
	uint32_t scanForLastCompleteTransactionEnd();

	struct MaxEntryScan final {
		double maxTimestamp = 0;
		double maxImplausibleTimestamp = 0;
		RecoveryScan::Kind kind = RecoveryScan::Kind::Clean;
		uint32_t validEnd = 0;
		/** Bytes this walk read, reported so a budget failure can be sized. */
		uint64_t scannedBytes = 0;
	};

	/**
	 * The largest batch key still durable in this file, for the monotonic clock
	 * floor. It must run *after* open-time recovery — a key that recoverTail()
	 * truncated away is no longer durable and must not reach the floor. It takes
	 * no file lock: the only shared state it reads is the retired append boundary
	 * (one atomic load), and the extent and bytes both come from the private
	 * stream scanTransactionLogForFloor() opens, under that function's stricter
	 * termination proof. Throws DBException on I/O failure.
	 */
	MaxEntryScan scanMaxEntryTimestamp(
		double plausibleBound,
		std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt
	);

	/** This file's largest entry key, when it is known without reading the file. */
	bool knownMaxEntryKey(double& maxKey);

	/** Caches a scan's result: `extent` 0 for a rotated file, else the size the scan covered. */
	void recordScannedMaxKey(double maxKey, uint32_t extent);

	/**
	 * Closes the log file and removes it.
	 *
	 * @returns `true` if the file was removed, `false` if it did not exist.
	 */
	bool removeFile();

	/**
	 * Platform specific body of removeFile(). Precondition: the caller already
	 * holds fileMutex (open() does, and must discard a file whose header write
	 * failed part-way).
	 */
	bool removeFileLocked();

	/**
	 * Platform specific body of close(). Precondition: the caller already holds
	 * fileMutex — open() does, and must not leave a handle (or, on Windows, the
	 * mapping its index scan created) behind when it rejects a file.
	 */
	void closeLocked();

	/** Durably initialize a temporary marker, then atomically publish it if absent. */
	void ensureAppendBoundaryMarker();

	/**
	 * The read-only half of ensureAppendBoundaryMarker: adopt an existing
	 * marker's boundary (it caps what this reader may expose) and never create,
	 * repair, or remove one — the marker tree belongs to the writer, which may
	 * be live in another process. Platform-independent (it touches no fd or
	 * HANDLE), so both platform bodies call this rather than keeping two copies
	 * that drift.
	 */
	void loadAppendBoundaryMarkerReadOnly();

	/** Durably overwrite the existing marker with a non-zero logical boundary. */
	void writeAppendBoundaryMarker(uint32_t boundary);

	/**
	 * Body of open(). Precondition: the caller already holds fileMutex.
	 */
	bool openLocked(const double latestTimestamp, bool createIfMissing = true);

	/**
	 * Counts the committed entry frames in this log file by reading its on-disk
	 * image and walking the v1 framing. Used by purge to report how many entries
	 * each removed file held; counting is extra work, so it runs only when the
	 * caller opts in. Cold path (purge only). Never throws — returns 0 if the
	 * file is missing, unreadable, or malformed (a purge must not be aborted by a
	 * counting failure). Reads through a fresh handle so it works whether or not
	 * this file is currently open (POSIX uses pread; Windows shares read access).
	 */
	uint32_t countEntries() const;

	/**
	 * Lazily opens the file and writes a batch under fileMutex. A capacity refusal
	 * leaves the batch incomplete for the caller to rotate. A failed lazy open
	 * closes the handle and throws TransactionLogOpenException.
	 *
	 * @param batch The batch of entries to write with state tracking.
	 * @param maxFileSize The maximum file size limit (0 = no limit).
	 * @param latestTimestamp The header timestamp when creating a segment.
	 * @returns The offset the first entry of this call was appended at, read after the lazy open, or
	 * 0 when nothing was written.
	 */
	uint32_t writeEntries(TransactionLogEntryBatch& batch, const uint32_t maxFileSize = 0, double latestTimestamp = 0);

	/**
	 * Return a memory map of the file and mark it as in use. Thin wrapper that
	 * acquires fileMutex (the guard for memoryMap) and delegates to
	 * getMemoryMapLocked(). Callers must NOT already hold fileMutex — a caller
	 * that does (the open path) calls getMemoryMapLocked() directly instead.
	 *
	 * @param fileSize The capacity to allocate when no live mapping covers the file
	 *   (max file size for the current file, which is still growing; the frozen file
	 *   size otherwise). Raised to the append-owned size under fileMutex, so a handout
	 *   always covers the file. Once exposed to a reader, an active mapping is reused
	 *   and append admission prevents its capacity from being exceeded.
	 * @param isCurrent Whether this is the store's current (actively-written) log
	 *   file. The current file retains a strong reference in `memoryMap` (the
	 *   writer and index need it); a frozen file does not — it is weak-cached in
	 *   `frozenMapCache` and ownership passes to the returned shared_ptr (and thus
	 *   to the JS external buffer), so the mapping is freed when JS releases it.
	 *   (POSIX only; Windows always retains a strong reference.)
	 */
	std::shared_ptr<MemoryMap> getMemoryMap(uint32_t fileSize, bool isCurrent);

	/**
	 * Drops the strong reference to this file's memory map, retaining only a weak
	 * handle. Called when the file is rotated out (no longer current): a reader
	 * that mapped it while it was current would otherwise keep the mapping pinned
	 * for the life of this object. After this, the mapping is owned solely by any
	 * live JS external buffer and is unmapped when that buffer is released.
	 */
	void downgradeMapToFrozen();

	/**
	 * Platform-specific body of getMemoryMap(): creates or reuses the mapping and,
	 * depending on isCurrent, (re)assigns this->memoryMap (strong ref, current
	 * file) or retains only this->frozenMapCache (weak handle, frozen file).
	 * Precondition: the caller already holds fileMutex. Returns nullptr for an
	 * empty/too-small file.
	 */
	std::shared_ptr<MemoryMap> getMemoryMapLocked(uint32_t fileSize, bool isCurrent);

	/** Publish append-owned size to an existing mapping. Caller holds fileMutex. */
	void publishReadableExtentLocked();

	/**
	 * Hints the kernel that this log's file-backed pages are cold (MADV_COLD),
	 * so they are reclaimed first under memory pressure without being freed.
	 * Scoped to the file-backed `[0, actualSize)` region only (page-floored) —
	 * never the MAP_PRIVATE|MAP_ANONYMOUS zero-fill overlay tail, where eviction
	 * would be destructive. Non-destructive and idempotent, so it is safe under
	 * the concurrent, not-perfectly-sequential reader pattern (replication +
	 * real-time consumers reading the same log at different offsets): a re-read
	 * of a not-yet-reclaimed cold page just re-activates it for free.
	 *
	 * No-op on kernels without MADV_COLD (< 5.4, latched on EINVAL), on macOS,
	 * and on Windows.
	 *
	 * @returns The number of bytes advised (0 if nothing was advised).
	 */
	size_t adviseCold();

	/**
	 * On POSIX, extends the MAP_FIXED file overlay to cover any new pages
	 * written since the last overlay. Called after writes that grow the file
	 * so that cached JS buffers see the new data without re-acquiring.
	 * No-op on Windows where the file is pre-extended to maxFileSize.
	 *
	 * Precondition: the caller must already hold fileMutex (it touches
	 * memoryMap). Both call sites satisfy this — writeEntries() holds it, and
	 * getMemoryMapLocked() runs with it held.
	 */
#if TRANSACTION_LOG_ENABLE_ANONYMOUS_OVERLAY
	void updateMemoryMapOverlay();
#endif

	/**
	 * Finds the position in this log file with the oldest transaction that is equal to, or newer than, the provided timestamp.
	 *
	 * @param isCurrent Whether this is the store's current (actively-written) log
	 *   file; forwarded to getMemoryMapLocked() to decide strong-vs-weak map
	 *   ownership (see getMemoryMap).
	 * @param fileMutexHeld true when the caller already holds fileMutex (the
	 *   open() -> openFile() -> here path on Windows). When false, this acquires
	 *   fileMutex only for the getMemoryMapLocked() call and releases it before
	 *   scanning. Passing true while NOT holding fileMutex, or false while
	 *   holding it, is a bug (the latter self-deadlocks).
	 * @param span When non-null, filled from the same indexed extent the position came from.
	 */
	uint32_t findPositionByTimestamp(
		double timestamp, uint32_t mapSize, bool isCurrent, bool fileMutexHeld = false, TimestampSpan* span = nullptr
	);

	/**
	 * Platform specific function that writes data to the log file.
	 */
	int64_t writeToFile(const void* buffer, uint32_t size, int64_t offset = -1);

#ifdef ROCKSDB_JS_NATIVE_TESTS
	// Expose writeBatchToFile to the gtest test accessor without pulling
	// gtest headers into the production build.
	friend struct ::WriteBatchToFileTestAccessor;
	friend struct ::EraseTailTestAccessor;

	/**
	 * Resets the process-global MADV_COLD-unsupported latch (see adviseCold) so
	 * that each test starts from a known state. Test-only.
	 */
	static void resetAdviseColdSupportForTests();

	/**
	 * Overrides the `bytesLanded` a failed append reports, so the unknown-extent and
	 * over-report branches — reachable only from the Windows backend in production —
	 * can be exercised on POSIX. INT64_MIN disables the override. Test-only.
	 */
	static std::atomic<int64_t> forcedBytesLandedForTests;

	/**
	 * Counts the byte-wise resync searches the index walk has run, so a test can prove the
	 * failed-extent memo (resyncSearchedExtent) elides a repeat search rather than only
	 * returning the same position. Guarded by indexMutex like the memo itself. Test-only.
	 */
	uint32_t resyncSearchCountForTests = 0;

	/**
	 * Runs once the index walk has acquired its mapping and released fileMutex: the
	 * window in which an append can land past an internal index mapping. Test-only.
	 */
	std::function<void()> afterIndexMapAcquiredForTests;

	/**
	 * Runs between writeEntries()' lazy open and its first append: the window in which a
	 * reader handout would fix a capacity smaller than an oversized first batch. Test-only.
	 */
	std::function<void()> afterLazyOpenForTests;

	/**
	 * Runs in flush() just before the sync call; throwing from it simulates a failed sync.
	 */
	std::function<void()> beforeSyncForTests;

	/** Runs in markEntryAborted() before the marker is written; throwing simulates a failed write. */
	std::function<void()> beforeMarkForTests;

	static std::atomic<bool> forceMapFailureForTests;
#endif

private:
	/**
	 * Latches `true` if madvise(MADV_COLD) ever returns EINVAL (kernel < 5.4),
	 * after which adviseCold() no-ops without issuing the syscall. Process-global
	 * because the kernel either supports the advice or it does not.
	 */
	static std::atomic<bool> madvColdUnsupported;

	/**
	 * Platform specific function that opens the log file for reading and writing.
	 */
	bool openFile(bool createIfMissing = true);

	/**
	 * Platform specific function that reads data from the log file.
	 */
	int64_t readFromFile(void* buffer, uint32_t size, int64_t offset = -1);

	/** Platform specific body of flush(). Caller holds syncMutex, not fileMutex. */
	void flushSyncHeld();

	/**
	 * Platform specific: reads the entry header at `offset` through a separate, non-appending
	 * descriptor, checks it with checkAbortMarkerHeader(), and writes back its flags byte with the
	 * aborted flag set. Caller holds fileMutex.
	 */
	void writeAbortMarkerLocked(uint32_t offset, uint32_t extent, double expectedTimestamp);

	/** Throws unless `header` starts a frame of `expectedTimestamp` that ends inside `extent`. */
	void checkAbortMarkerHeader(const char* header, uint32_t offset, uint32_t extent, double expectedTimestamp);

	/**
	 * Reads `n` bytes at `offset` via readFromFile, retrying short reads and EINTR.
	 * Precondition: caller holds fileMutex. Returns false on error or unexpected EOF.
	 */
	bool readBytes(uint32_t offset, void* dest, uint32_t n);

	/**
	 * Platform specific function that writes multiple buffers to the log file.
	 *
	 * NOTE: `iovecs` is non-const and may be mutated on partial writes (the
	 * partially-written iovec is advanced in place). Callers must not reuse
	 * the array after this returns. Taking a mutable pointer lets us avoid
	 * copying into a scratch buffer on the hot write path.
	 *
	 * POSIX advances partially-written iovecs in place; Windows writes from
	 * local state and leaves the array untouched. Callers must treat it as
	 * consumed in either case.
	 *
	 * @param bytesLanded Set to the number of bytes that reached the file, or to
	 *   TRANSACTION_LOG_BYTES_LANDED_UNKNOWN when the platform cannot report it. On a
	 *   hard error (return -1) those bytes may still be on disk. Any positive or
	 *   unknown extent retires the segment so later appends cannot turn that
	 *   trailing partial into a mid-file framing break.
	 */
	int64_t writeBatchToFile(iovec* iovecs, int iovcnt, int64_t& bytesLanded);

	/**
	 * Platform specific function that truncates the file to `newSize` bytes and
	 * flushes the change to disk so a subsequent crash cannot resurrect the
	 * dropped bytes. Returns `true` on success. Caller holds fileMutex. On
	 * Windows, recovery must run before any mapping is handed to another owner.
	 */
	bool truncateFile(uint32_t newSize);

	/**
	 * Platform specific fallback for bytes that `truncateFile()` could not
	 * shrink away: overwrite `[newSize, entriesEnd)` with zeros so the
	 * zero-timestamp end-of-entries convention marks the boundary instead.
	 * Returns `true` when the range is neutralized; on failure the segment is
	 * retired (see `retireAfterFailedZeroTail`). Caller holds fileMutex and
	 * updates `size` itself on success.
	 *
	 * Windows only, and the reason both recovery paths need it: sections there
	 * are mandatory, so any live mapping of this file — a reader's in this
	 * process, or another process's — makes `SetEndOfFile` fail. Leaving the
	 * bytes is not benign, because appends resume at `size`: a later shorter
	 * batch would leave them past its own end, reading as an entry instead of
	 * the end-of-entries marker. POSIX returns false: its fd is `O_APPEND`, so
	 * an in-place rewrite is not available (same reason `eraseTail()`
	 * truncates there), and `ftruncate` does not care about live mappings.
	 */
	bool zeroTailLocked(uint32_t newSize, uint32_t entriesEnd);

#ifdef PLATFORM_WINDOWS
	/**
	 * Retires the segment after a zero-fill that may have overwritten part of
	 * `[newSize, size)` without finishing: `size` drops to `newSize`, appends
	 * are refused, and the store persists the boundary and rotates on the next
	 * write. Always returns false (the repair did not succeed). Caller holds
	 * fileMutex.
	 */
	bool retireAfterFailedZeroTail(uint32_t newSize, const char* stage);
#endif

	/**
	 * Platform specific function that makes the entries in `[newSize, entriesEnd)`
	 * disappear from every reader and frees the range for the next append. Unlike
	 * truncateFile() this must work on Windows too: the bytes are real entries, not
	 * a partial tail that the framing scan detected. Both platforms
	 * truncate; Windows first drops the cached read-only mapping because mapped
	 * ranges prevent SetEndOfFile from shrinking the file. Returns `true` on
	 * success. Caller holds fileMutex, guarantees no outstanding mapping owner,
	 * and must update `size` itself.
	 */
	bool eraseTail(uint32_t newSize, uint32_t entriesEnd);

	/**
	 * Writes a batch of transaction log entries to the log file using version 1
	 * of the transaction log file format.
	 *
	 * @param batch The batch of entries to write with state tracking.
	 * @param maxFileSize The maximum file size limit (0 = no limit).
	 * @returns The offset the entries were appended at, or 0 when nothing was written.
	 */
	uint32_t writeEntriesV1(TransactionLogEntryBatch& batch, const uint32_t maxFileSize);
};

struct MemoryMap final {
	/**
	 * The memory map of the file.
	 */
	void* map = nullptr;

	/**
	 * The size of the memory map that has been mapped.
	 **/
	uint32_t mapSize = 0;

	/**
	 * The size of the file (while it is being written, this is the max file size, but when done, it can't expand, so we set the file size)
	 **/
	uint32_t fileSize = 0;

	/**
	 * The append-owned logical extent that readers may consume. This stays
	 * authoritative after purge unlinks the file and the mapping outlives its
	 * TransactionLogFile, so physical orphan bytes never become log entries.
	 * Bounded by mapSize; append admission preserves every reader handout.
	 */
	std::atomic<uint32_t> readableExtent = 0;

	/**
	 * Count of live MemoryMap instances across the process. Lets tests verify
	 * that releasing all JS references to a (frozen) log's external buffer
	 * actually unmaps the mapping rather than leaving it retained.
	 */
	static std::atomic<int64_t> liveCount;

	MemoryMap(void* map, uint32_t mapSize, uint32_t readableExtent) : map(map), mapSize(mapSize), fileSize(mapSize), readableExtent(std::min(readableExtent, mapSize)) {
		liveCount.fetch_add(1, std::memory_order_relaxed);
	}

	~MemoryMap() {
		DEBUG_LOG("MemoryMap::~MemoryMap map=%p, mapSize=%u\n", this->map, this->mapSize);
#ifdef PLATFORM_WINDOWS
		if (this->map != nullptr) {
			::UnmapViewOfFile(this->map);
		}
#else
		if (this->map != nullptr) {
			::munmap(this->map, this->mapSize);
		}
#endif
		liveCount.fetch_sub(1, std::memory_order_relaxed);
	}
};

} // namespace rocksdb_js

#endif
