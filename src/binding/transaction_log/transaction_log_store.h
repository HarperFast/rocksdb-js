#ifndef __TRANSACTION_LOG_STORE_H__
#define __TRANSACTION_LOG_STORE_H__

#include <string>
#include <filesystem>
#include <fstream>
#include <algorithm>
#include <map>
#include <vector>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <functional>
#include <optional>
#include "rocksdb/db.h"
#include "transaction_log_entry.h"
#include "transaction_log_file.h"
#include "transaction_log_policy.h"
#include "transaction_log_purge_record.h"

#define RECENTLY_COMMITTED_POSITIONS_SIZE 24

namespace rocksdb_js {

// forward declarations
struct TransactionLogEntryBatch;
struct TransactionLogFile;
struct MemoryMap;
#ifdef ROCKSDB_JS_NATIVE_TESTS
struct TransactionLogStoreTestPeer;
#endif

#define LOG_POSITION_SIZE 8

/**
* Structure to hold the last committed position of a transaction log file, that
* is exposed to JS through an external buffer.
*
* The size of this union is stored in `LOG_POSITION_SIZE`.
*/
union LogPosition {
	struct {
		/**
		* This offset relative to the start of the log file.
		*/
		uint32_t positionInLogFile;
		/**
		* The sequence number of the log file.
		*/
		uint32_t logSequenceNumber;
	};

	/**
	 * The full position of the last committed transaction, combining the sequence
	 * with the offset within the file, as a single 64-bit word that can be accessed
	 * from JS.
	 */
	double fullPosition;

	bool operator()(const LogPosition a, const LogPosition b) const {
		// Comparing fullPosition is presumably faster than comparing the individual fields and should work on little-endian...
		// unless compilers can figure this out?
		return a.logSequenceNumber == b.logSequenceNumber ? a.positionInLogFile < b.positionInLogFile : a.logSequenceNumber < b.logSequenceNumber;
	};

	bool operator<(const LogPosition& other) const {
		return logSequenceNumber == other.logSequenceNumber ? positionInLogFile < other.positionInLogFile : logSequenceNumber < other.logSequenceNumber;
	}

	LogPosition() = default;

	LogPosition(uint32_t positionInLogFile, uint32_t logSequenceNumber) {
		this->positionInLogFile = positionInLogFile;
		this->logSequenceNumber = logSequenceNumber;
	}

	LogPosition(const LogPosition& other) = default;

	LogPosition& operator=(const LogPosition& other) {
		this->positionInLogFile = other.positionInLogFile;
		this->logSequenceNumber = other.logSequenceNumber;
		return *this;
	}
};

struct LoggedBatch final {
	LogPosition start = { 0, 0 };
	double timestamp = 0;

	explicit operator bool() const {
		return start.logSequenceNumber != 0;
	}
};

/** The committed head and the last transaction a committed read returns before it. */
struct LastCommitted final {
	LogPosition end = { 0, 0 };
	LoggedBatch transaction;
};

/**
 * Publishes a `LastCommitted` to readers that take no lock. `publish()` callers are serialized by
 * the store's dataSetsMutex. It writes the slot readers are not directed to, then directs them to
 * it, so a publisher paused part-way leaves the previous publication readable. `read()` returns a
 * value that was the published one at some point during the call, so successive reads never go
 * backwards. It repeats when a publication moved the index during it. See DESIGN.md, "Last committed
 * transaction".
 */
class LastCommittedCell final {
public:
	void publish(const LastCommitted& value) {
		const auto same = [](const LogPosition& a, const LogPosition& b) {
			return a.positionInLogFile == b.positionInLogFile && a.logSequenceNumber == b.logSequenceNumber;
		};
		if (same(this->published.end, value.end) && same(this->published.transaction.start, value.transaction.start) &&
			this->published.transaction.timestamp == value.transaction.timestamp) {
			return;
		}
		this->published = value;
		const uint32_t next = this->current.load(std::memory_order_relaxed) ^ 1;
		Slot& slot = this->slots[next];
		slot.version.fetch_add(1);
		slot.endOffset.store(value.end.positionInLogFile);
		slot.endSequence.store(value.end.logSequenceNumber);
		slot.startOffset.store(value.transaction.start.positionInLogFile);
		slot.startSequence.store(value.transaction.start.logSequenceNumber);
		slot.timestamp.store(value.transaction.timestamp);
		slot.version.fetch_add(1);
		this->current.store(next);
	}

	LastCommitted read() const {
		for (;;) {
			const uint32_t index = this->current.load();
			const Slot& slot = this->slots[index];
			const uint64_t before = slot.version.load();
			if (before & 1) {
				// only after `current` moved to the other slot, which is complete
				continue;
			}
			LastCommitted value;
			value.end = { slot.endOffset.load(), slot.endSequence.load() };
			value.transaction.start = { slot.startOffset.load(), slot.startSequence.load() };
			value.transaction.timestamp = slot.timestamp.load();
			// The index check rejects a slot refilled for a publication that has not moved the
			// index yet: returning it would let the next read, still directed at the other slot,
			// go backwards.
			if (slot.version.load() == before && this->current.load() == index) {
				return value;
			}
		}
	}

private:
	struct Slot final {
		/** Odd while a publication is writing this slot. */
		std::atomic<uint64_t> version{ 0 };
		std::atomic<uint32_t> endOffset{ 0 };
		std::atomic<uint32_t> endSequence{ 0 };
		std::atomic<uint32_t> startOffset{ 0 };
		std::atomic<uint32_t> startSequence{ 0 };
		std::atomic<double> timestamp{ 0 };
	};
	Slot slots[2];
	std::atomic<uint32_t> current{ 0 };
	/** The last value published. Publisher only. */
	LastCommitted published;
};

/** See DESIGN.md, "Last committed transaction". */
struct UncommittedPosition final {
	LogPosition position;
	LoggedBatch batch;
	/** Among batches released after `position` and before the next entry. */
	LoggedBatch lastReleased;
};

/**
 * A span of the log that holds no entry with a timestamp at or below an exact-start target, so the
 * lookup can jump from `stop` to `tail`. Both are zero when nothing can be skipped.
 */
struct ExactStartSpan final {
	LogPosition stop = { 0, 0 };
	LogPosition tail = { 0, 0 };
	uint64_t segmentRemovals = 0;
};

/**
* Holds a RocksDB sequence number (which Rocks uses to track the version of the database and is returned by flush events)
* and the corresponding position in the transaction log.
*/
struct SequencePosition { // forward declaration doesn't work here because it is used in an array
	rocksdb::SequenceNumber rocksSequenceNumber;
	LogPosition position;
};

/**
 * A plain (no N-API) snapshot of a transaction log store's statistics. Produced
 * by `TransactionLogStore::collectStats()` and converted to a JavaScript object
 * by the N-API layer. Keeping this free of N-API makes it unit-testable under
 * GoogleTest and reusable by both the per-log (`log.getStats()`) and the
 * DB-level aggregate (`db.getStats()` `txnlog.*` keys) paths.
 *
 * All sizes are in bytes; timestamps are milliseconds since the Unix epoch.
 */
struct TransactionLogStoreStats {
	// identity
	std::string name;
	std::string path;

	// files (on disk)
	uint32_t fileCount = 0;
	uint32_t currentSequenceNumber = 0;
	uint32_t oldestSequenceNumber = 0;
	uint64_t totalSizeBytes = 0;
	uint32_t currentFileSize = 0;

	// memory
	uint64_t mappedBytes = 0;  // virtual address space (current file maps full maxFileSize on POSIX)
	uint64_t overlayBytes = 0; // POSIX file-backed overlay portion (0 on Windows)
	uint32_t activeMaps = 0;

	// transaction state
	int32_t pendingTransactions = 0;
	uint32_t uncommittedTransactions = 0;

	// positions / recovery
	LogPosition nextLogPosition = { 0, 0 };
	LogPosition lastCommittedPosition = { 0, 0 };
	bool hasLastCommittedPosition = false;
	LoggedBatch lastCommittedTransaction;
	LogPosition lastFlushedPosition = { 0, 0 };
	uint64_t replayGapBytes = 0;

	// purge / retention gauges
	double oldestFileAgeMs = 0;
	uint32_t purgeableFiles = 0;
	uint32_t retainedUnflushedFiles = 0;
	uint32_t retentionPins = 0;

	// lifetime totals
	uint64_t transactionsWritten = 0;
	uint64_t entriesWritten = 0;
	uint64_t bytesWritten = 0;
	uint64_t rotations = 0;
	uint64_t filesPurged = 0;
	uint64_t bytesPurged = 0;
	uint64_t purgeRuns = 0;
	uint64_t databaseFlushes = 0;
	uint64_t writeFailures = 0;
	uint64_t abortsMarked = 0;
	uint64_t abortMarkFailures = 0;
	uint64_t watermarkPinnedUs = 0;
	uint64_t pinnedTransactions = 0;
	double lastPurgeMs = 0;

	// config
	uint32_t maxFileSize = 0;
	uint64_t retentionMs = 0;
	float maxAgeThreshold = 0;
	bool policyRecorded = false;
	bool retentionHold = false;
};

/**
 * The canonical set of summarized `txnlog.*` statistics exposed by
 * `db.getStats()`, `db.getStat()`, and the `stats.tickers` catalog. Defined
 * once here as an X-macro — `X(jsKey, TransactionLogStoreStats field)` — so all
 * three stay in sync. Each value is the sum of the named
 * TransactionLogStoreStats field across all of a database's logs.
 * `txnlog.logCount` is the number of logs and is handled separately (it is not
 * a per-store field sum).
 */
#define TRANSACTION_LOG_SUMMARY_LOG_COUNT_KEY "txnlog.logCount"
#define TRANSACTION_LOG_SUMMARY_STATS(X) \
	X("txnlog.fileCount", fileCount) \
	X("txnlog.totalSizeBytes", totalSizeBytes) \
	X("txnlog.mappedBytes", mappedBytes) \
	X("txnlog.overlayBytes", overlayBytes) \
	X("txnlog.activeMaps", activeMaps) \
	X("txnlog.pendingTransactions", pendingTransactions) \
	X("txnlog.uncommittedTransactions", uncommittedTransactions) \
	X("txnlog.transactionsWritten", transactionsWritten) \
	X("txnlog.bytesWritten", bytesWritten) \
	X("txnlog.replayGapBytes", replayGapBytes)

/**
 * A single file to include in a transaction log backup, produced by
 * `TransactionLogStore::snapshotForBackup()`. `byteLimit` is the number of bytes
 * to copy from the start of the file — for the current (actively-appended) log
 * file this is the atomic `size` captured at snapshot time, a stable and
 * complete prefix (the log is append-only and `size` is bumped only after the
 * bytes land). `mtime` is the source's on-disk modified time and MUST be
 * preserved on the destination: the store derives file age (rotation/retention)
 * from mtime, so a restored file with a fresh mtime would break retention.
 * `immutable` is true for clean rotated log files, which are never rewritten
 * and so can be hard-linked instead of copied. Retired files are false even
 * after rotation because their physical inode extends past `byteLimit`.
 *
 * `inlineContents`, when non-empty, holds the file's bytes captured at snapshot
 * time; consumers write these instead of re-reading `sourcePath`. This is used
 * for `txn.state`, which is rewritten in place (not appended) — re-reading it at
 * copy time could observe a newer flushed position that points past the extents
 * captured for the log files, so its content is frozen here.
 */
struct TransactionLogBackupEntry final {
	std::string relativeName;              // e.g. "3.txnlog" or "txn.state"
	std::filesystem::path sourcePath;      // absolute path to the live file
	uint64_t byteLimit;                    // bytes to copy from offset 0
	std::filesystem::file_time_type mtime; // source mtime, to preserve on the copy
	bool immutable;                        // rotated log file → safe to hard-link
	std::string inlineContents;            // if non-empty, use these bytes verbatim
};

struct TransactionLogStore final {
	/**
	 * The name of the transaction log store.
	 */
	std::string name;

	/**
	 * The timestamp of the most recent transaction log batch being written.
	 * This value is used in the transaction log file header timestamp.
	 */
	double latestTimestamp = 0;

	/**
	 * The directory containing the transaction store's sequence log files.
	 */
	std::filesystem::path path;

	/**
	 * The store path spelling returned to callers. `path` remains the immutable
	 * filesystem target used for all I/O.
	 */
	std::filesystem::path displayPath;

	/**
	 * The maximum size of a transaction log file in bytes before it is rotated
	 * to the next sequence number. The constructor normalizes 0 to the default limit.
	 */
	uint32_t maxFileSize;

	/**
	 * The retention period for transaction logs in milliseconds.
	 */
	std::chrono::milliseconds retentionMs;

	/**
	 * The threshold for the transaction log file's last modified time to be
	 * older than the retention period before it is rotated to the next sequence
	 * number. A threshold of 0 means ignore age check.
	 */
	float maxAgeThreshold;

	/**
	 * The three settings above are this log's recorded policy (`txn.policy`), not the opener's
	 * database options. Set before the store is published; afterwards only a later handle whose
	 * entry equals the values in force sets it, having written the record. See DESIGN.md,
	 * "Per-log policy".
	 */
	std::atomic<bool> policyRecorded = false;

	/**
	 * This process has seen the directory sync that follows the record's last change succeed. A
	 * store loaded by an open that did not name the log has not: the record on disk may be one an
	 * earlier open renamed or removed and then failed to sync.
	 */
	std::atomic<bool> policyRecordSynced = false;

	/** The record is on disk and cannot be read. Written before the store is published. */
	bool policyUnreadable = false;

	/**
	 * No automatic retention for this store, whatever `retentionMs` says: its record cannot be
	 * read, it has one and the database retention of the open it answers to is off, or it was
	 * loaded read-only while a writer's entry for it waits. `retentionMs` still drives age
	 * rotation. Written before the store is published.
	 */
	bool retentionHold = false;

	TransactionLogPolicy policy() const {
		return { static_cast<uint64_t>(this->retentionMs.count()), this->maxFileSize, this->maxAgeThreshold };
	}

	/**
	 * Set when this store was loaded by a read-only/secondary open: every file
	 * it registers opens read-only and mutates nothing (see
	 * TransactionLogFile::readOnly), and load() skipped retention and tail
	 * recovery. The append path is unreachable for such a store (guarded at
	 * the N-API layer), and a writable open refuses to adopt it
	 * (EnsureWritableRegistrationSafe).
	 */
	bool readOnly = false;
	bool discoveryIncomplete = false;

	/**
	 * Names of the files discovery could not register, capped at
	 * DISCOVERY_SKIPPED_NAMES (`skippedDiscoveryCount` is the true total). The
	 * refusal they cause outlives the DEBUG_LOG that recorded them — that is
	 * compiled out of release builds.
	 *
	 * Written only from load(), before the store is published: that, not a lock,
	 * is the whole contract, as for `discoveryIncomplete` beside it.
	 */
	static constexpr size_t DISCOVERY_SKIPPED_NAMES = 8;
	std::vector<std::string> discoverySkipped;
	size_t skippedDiscoveryCount = 0;

	void markDiscoverySkipped(const std::filesystem::path& file) {
		discoveryIncomplete = true;
		skippedDiscoveryCount++;
		if (discoverySkipped.size() < DISCOVERY_SKIPPED_NAMES) {
			discoverySkipped.push_back(file.filename().string());
		}
	}

	/**
	 * The current sequence number of the transaction log file. Atomic because it
	 * is written on the write path (under writeMutex) but read on the read path
	 * (getMemoryMap/findPositionByTimestamp under dataSetsMutex) — different
	 * locks, so the accesses would otherwise be a data race. Relaxed ordering is
	 * sufficient: readers only need a coherent value, not ordering against other
	 * state (the mutexes already provide that).
	 */
	std::atomic<uint32_t> currentSequenceNumber = 1;

	/**
	 * The next sequence number to use for the transaction log file.
	 */
	uint32_t nextSequenceNumber = 2;

	/**
	 * The map of sequence numbers to transaction log files.
	 */
	std::map<uint32_t, std::shared_ptr<TransactionLogFile>> sequenceFiles;

	/**
	 * The mutex to protect writing with the transaction log store.
	 */
	std::mutex writeMutex;

	/**
	 * The flag indicating if the transaction log store is closing. Once a store
	 * is closed, it cannot be reopened.
	 *
	 * This is used to prevent concurrent closes and to ensure that no new
	 * operations are added to the store after it is closed.
	 */
	std::atomic<bool> isClosing = false;

	/**
	 * The number of transactions that have been bound to this store (via UseLog
	 * or addLogEntry) but have not yet called writeBatch(). Once writeBatch()
	 * runs the transaction's position is tracked in uncommittedTransactionPositions,
	 * so the counter is decremented there. If the transaction is closed without
	 * ever writing, the counter is decremented in TransactionHandle::close().
	 *
	 * This is used by purgeTransactionLogs() to avoid destroying a store that
	 * still has in-flight transactions that haven't written yet, which would
	 * cause writeBatch() to write to a closed store and create orphaned log files.
	 */
	std::atomic<int> pendingTransactionCount = 0;

	/**
	 * Positions written to log files but not yet committed to RocksDB. Kept as a
	 * sorted vector (ascending) so the minimum is always front(). A sorted vector
	 * is faster than std::set for the small sizes seen here (typically 1–16 entries)
	 * because it avoids per-node heap allocation and is cache-friendly.
	 */
	std::vector<UncommittedPosition> uncommittedTransactionPositions;

	/**
	 * The last batch a committed read returns before `lastCommittedPosition`, among batches released
	 * in this process. Guarded by dataSetsMutex. See DESIGN.md, "Last committed transaction".
	 */
	LoggedBatch lastCommittedBatch;

	/**
	 * What `getLastCommitted()` and `collectStats()` report: the head with `lastCommittedBatch` while
	 * that batch is before the head and its segment is registered. Written only by
	 * `publishLastCommittedLocked()`.
	 */
	LastCommittedCell lastCommitted;

	/**
	 * An array of recent sequence positions to correlate a database sequence number with a transaction log position,
	 * so that when a flush event occurs, we can determine what part of the transaction log has been fully flushed
	 * to the RocksDB database.
	 * We are not attempting to track every single transaction log position and sequence number, there could be a very large
	 * number. Instead this is an array where each n position represents an n^2 frequencies of correlations. This is enough
	 * that we won't lose more than half of what has to be replayed since the last flush.
	 */
	SequencePosition recentlyCommittedSequencePositions[RECENTLY_COMMITTED_POSITIONS_SIZE];

	/**
	 * The mutex to protect the transaction data sets.
	 */
	std::mutex dataSetsMutex;

	/**
	 * A fast mutex that guards pendingTransactionCount increments/decrements,
	 * transactionBindGeneration, and the isClosing assignment in tryClose(). It is
	 * never held during I/O
	 * or any long operation, so it cannot cause the main-thread stalls that
	 * holding writeMutex from UseLog/addLogEntry would cause.
	 *
	 * Lock ordering: transactionBindMutex → writeMutex → dataSetsMutex.
	 */
	std::mutex transactionBindMutex;

	/**
	 * Counts successful binds, so tryClose() can tell that a transaction bound
	 * during its check (see "Conditional close" in DESIGN.md).
	 */
	uint64_t transactionBindGeneration = 0;

	/**
	 * A counter for the number of recentlyCommittedSequencePositions updates we have made so that we can use 2^n modulus
	 * frequencies to assign to recentlyCommittedSequencePositions
	 */
	unsigned int nextSequencePositionsCount = 0;

	/**
	 * Protects flushedStateFile, lastWrittenFlushedPosition, and all I/O on
	 * "txn.state". This is a separate, lightweight lock so that
	 * getLastFlushedPosition() — which is called from doPurge() while
	 * dataSetsMutex is already held — never needs to acquire dataSetsMutex,
	 * eliminating that deadlock path.
	 *
	 * Lock ordering: dataSetsMutex → flushedStateMutex.
	 * Never acquire dataSetsMutex while already holding flushedStateMutex.
	 */
	std::mutex flushedStateMutex;

	/**
	 * Short-lived stream used to persist how much of the transaction log has
	 * reached the database. It is reopened by pathname for every update.
	 */
	std::ofstream flushedStateFile;

	/**
	 * The last flushed position that was written to the state file.
	 */
	LogPosition lastWrittenFlushedPosition = { 0, 0 };

	std::atomic<bool> flushedStateWarningEmitted = false;

	/**
	 * Generation of the correlation ring and txn.state. An all-segment purge
	 * advances it while holding dataSetsMutex; a flush callback captures it with
	 * its position scan and checks it after acquiring flushedStateMutex.
	 */
	std::atomic<uint64_t> flushedStateGeneration = 0;

	/**
	 * See pinRetention(). Incremented under dataSetsMutex, which a purge run
	 * holds throughout; the release needs no lock.
	 */
	std::atomic<uint32_t> retentionPins = 0;

	std::atomic<bool> purgeSyncWarningEmitted = false;

	/**
	 * See DESIGN.md, "Purge watermark". Written under writeMutex, dataSetsMutex and
	 * purgeRecordMutex (or before the store is published); read under purgeRecordMutex.
	 * Defaults to unknown: only a store whose directory this process created starts known.
	 */
	TransactionLogPurgeRecord purgeRecord;
	std::mutex purgeRecordMutex;
	/** Generation of this store's last record write that failed, else 0. Guarded like the writes. */
	uint64_t failedPurgeRecordGeneration = 0;
	std::atomic<bool> purgeRecordWarningEmitted = false;

	/**
	 * For a read-only store, whether load() found every deletion accounted for. It re-reads the
	 * record on each request, since a writer in another process may have purged since.
	 */
	bool purgeHistoryAccountedAtLoad = false;

	/**
	 * Highest record generation a read-only store has read. A later read of a lower one is a newer
	 * slot lost to corruption after its purge ran, so it no longer covers what was deleted.
	 */
	std::atomic<uint64_t> purgeRecordGenerationSeen = 0;

	/**
	 * The next sequence position to use for a new transaction log entry.
	 */
	LogPosition nextLogPosition = { 0, 0 };

	/**
	 * Data structure to hold the last committed position of a transaction log file, that is exposed
	 * to JS through an external buffer with reference counting.
	 */
	std::shared_ptr<LogPosition> lastCommittedPosition;

	/**
	 * Lifetime counters exposed via `collectStats()`. These are observability-only
	 * and never gate behavior, so they are plain relaxed atomics: writers (which
	 * already hold writeMutex/dataSetsMutex) bump them, and `collectStats()` reads
	 * them without taking a lock. `lastPurgeMs` is milliseconds since the Unix
	 * epoch of the most recent purge (0 if never purged).
	 */
	std::atomic<uint64_t> transactionsWritten = 0;
	std::atomic<uint64_t> entriesWritten = 0;
	std::atomic<uint64_t> bytesWritten = 0;
	std::atomic<uint64_t> rotations = 0;
	std::atomic<uint64_t> filesPurged = 0;

	/**
	 * Counts segments leaving any store's `sequenceFiles`, bumped under that store's
	 * dataSetsMutex. An exact-start span crosses segments only while this is unchanged: a segment
	 * removed after the span was computed is a gap the reader must still report. Process-wide so a
	 * store replaced after destroy cannot present a matching count.
	 */
	static std::atomic<uint64_t> segmentRemovals;
	std::atomic<uint64_t> bytesPurged = 0;
	std::atomic<uint64_t> purgeRuns = 0;
	std::atomic<uint64_t> databaseFlushes = 0;
	std::atomic<uint64_t> writeFailures = 0;
	std::atomic<double> lastPurgeMs = 0;

	TransactionLogStore(
		const std::string& name,
		const std::filesystem::path& path,
		const uint32_t maxFileSize,
		const std::chrono::milliseconds& retentionMs,
		const float maxAgeThreshold
	);

	~TransactionLogStore();

	/**
	 * Closes the transaction log store and all associated log files.
	 * Used when the parent database is being closed — always closes regardless
	 * of whether there are active transactions.
	 */
	void close();

	/**
	 * Attempts to close the transaction log store. Returns false (and does not
	 * close) if there are any active transactions — either bound-but-not-yet-
	 * written (pendingTransactionCount > 0) or written-but-not-yet-committed
	 * (non-sentinel uncommitted positions) — or if any transaction bound while
	 * the check ran (transactionBindGeneration changed).
	 *
	 * Used by purgeTransactionLogs() to safely destroy a store.
	 */
	bool tryClose();

	/**
	 * Binds a transaction to this store, or returns false if it is closing.
	 */
	bool tryBindTransaction();

#ifdef ROCKSDB_JS_NATIVE_TESTS
	/**
	 * Runs in tryClose() between the position check and the isClosing latch, with
	 * no locks held.
	 */
	std::function<void()> tryCloseBeforeClosingLatchForTests;
#endif

	/**
	 * Notifies the transaction log store that a RocksDB commit operation has finished.
	 *
	 * `latestSequenceNumber` is read under `dataSetsMutex`, after this position leaves the
	 * uncommitted set, and is paired with the fully committed position for flush correlation.
	 * A sequence read before the lock may not cover a lower position that committed at a later
	 * sequence and left the uncommitted set in between, and a flush at that sequence would then
	 * record a replay start past unflushed data.
	 */
	void commitFinished(LogPosition position, const std::function<rocksdb::SequenceNumber()>& latestSequenceNumber);

	/**
	 * Cleans up when a transaction handle is closed or garbage collected without
	 * having successfully committed (e.g. commit failed with IsBusy and was
	 * abandoned without retrying), removing its position from the uncommitted set.
	 */
	void commitAborted(LogPosition position, bool marked = false);

	/**
	 * Terminal failure of a logged batch: marks it aborted in place (TRANSACTION_LOG_ENTRY_ABORTED_FLAG
	 * on the entry at `firstEntry`), syncs the marker, then releases `position` as commitAborted()
	 * does. If marking or syncing fails, the batch becomes a failed cancellation: `position` stays
	 * pinned, appends are refused, and retryFailedCancellations() tries again. Returns whether the batch
	 * is resolved. See DESIGN.md, "Abort markers".
	 */
	bool cancelBatch(LogPosition firstEntry, double timestamp, LogPosition position) noexcept;

	/** Retries every failed cancellation; returns whether none remain. */
	bool retryFailedCancellations() noexcept;

	/** Whether the batch logged at `position` is a failed cancellation still awaiting a retry. */
	bool isFailedCancellation(LogPosition position);

	/**
	 * Set once a batch is logged with abort markers on: from then on a backup waits for the batches
	 * it captures unresolved (see snapshotForBackup()).
	 */
	std::atomic<bool> abortMarkersInUse = false;

	/** Lifetime counts for stats: batches marked aborted, and marker writes or syncs that failed. */
	std::atomic<uint64_t> abortsMarked = 0;
	std::atomic<uint64_t> abortMarkFailures = 0;

	/**
	 * Time logged batches spent holding the committed-read watermark back after their first
	 * conflict, until they committed or ended, and how many such batches. Readers behind the
	 * watermark wait that long.
	 */
	std::atomic<uint64_t> watermarkPinnedUs = 0;
	std::atomic<uint64_t> pinnedTransactions = 0;

	/**
	 * Called when a database flush job begins: syncs every segment, so a table file never holds a
	 * write whose log entry a crash could lose.
	 */
	void databaseFlushBegin(rocksdb::SequenceNumber rocksSequenceNumber);

	/**
	 * Called when a database flush covering `rocksSequenceNumber` has finished: records how much of
	 * the log has reached table files. The position is chosen first, then anything appended since the
	 * last sync is synced, then the position is written, so it never names bytes a crash could lose.
	 */
	void databaseFlushed(rocksdb::SequenceNumber rocksSequenceNumber);

	/**
	 * databaseFlushed() for a flush the caller asked for, which may have had nothing to write and so
	 * reached no flush listener. Returns without touching a file when nothing was appended and the
	 * position already written is current. See DESIGN.md, "An explicit flush reports its position".
	 */
	void explicitFlushCompleted(rocksdb::SequenceNumber rocksSequenceNumber);

	/**
	 * Memory maps the transaction log file for the given sequence number and
	 * returns a strong reference. For a frozen file the log file keeps only a
	 * weak handle, so this reference (handed to the JS external buffer) owns the
	 * mapping; releasing it unmaps the file.
	 *
	 * Returns nullptr for a registered segment that is no longer on disk, rather
	 * than recreating it — see `openIfPresent()`.
	 **/
	std::shared_ptr<MemoryMap> getMemoryMap(uint32_t logSequenceNumber);

	/**
	 * Advances currentSequenceNumber to the next sequence, first downgrading the
	 * memory map of the file being rotated away from to a weak reference (so a
	 * reader that mapped it while current no longer pins it), then resets
	 * nextLogPosition to the beginning of the new sequence. Must be called on the
	 * write path (under writeMutex).
	 */
	void rotateToNextSequence(const std::shared_ptr<TransactionLogFile>& oldFile);

	/**
	* Get the log file size.
	**/
	uint64_t getLogFileSize(uint32_t logSequenceNumber);

	/**
	 * The lowest registered sequence number greater than `sequenceNumber`, or 0
	 * when none exists.
	 *
	 * The successor over `sequenceFiles`, which is what a reader advancing past a
	 * purged run actually needs. `findPositionByTimestamp(0)` is not that: it walks
	 * *backward* from the current sequence and stops at the first gap, so it names
	 * the bottom of the contiguous run ending at the current segment. With more than
	 * one hole — a `purge({all})` that continued past a segment it could not unlink,
	 * or segments deleted out of band and registered that way at load — that answer
	 * is past a survivor, whose committed entries the reader then never sees.
	 */
	uint32_t nextSequenceAfter(uint32_t sequenceNumber);

	/**
	 * Get the shared represention object representing the last committed position.
	 **/
	std::weak_ptr<LogPosition> getLastCommittedPosition();

	/**
	 * The committed head and the last transaction a committed read returns before it, from one
	 * publication. Takes no lock, except on a store whose head nothing has seeded yet: that one call
	 * seeds it under flushedStateMutex, then dataSetsMutex.
	 */
	LastCommitted getLastCommitted();

	/**
	 * Seeds the committed watermark as a first query() does while it is still zero. Caller holds
	 * `dataSetsMutex`.
	 */
	void seedLastCommittedPositionLocked(LogPosition flushedPosition);

	/**
	 * Finds the transaction log file position with the oldest transaction that is equal to, or
	 * newer than, the provided timestamp. When `span` is non-null, also fills in the part of the
	 * log from that position onward that can hold no entry at or below the timestamp.
	 */
	LogPosition findPositionByTimestamp(double timestamp, ExactStartSpan* span = nullptr);

	/**
	 * Reads and returns the last flushed position from the txn.state file.
	 */
	LogPosition getLastFlushedPosition();

	struct DurableKeyScan final {
		double largestKey = 0;
		double refusedKey = 0;
		/** Segment the refused key came from, so the message can name it. */
		std::string refusedKeySegment;
		bool complete = true;
		bool budgetExhausted = false;
		bool stoppedAtBreak = false;
		bool tornTail = false;
		bool readFailed = false;
		bool discoveryIncomplete = false;
		std::vector<std::string> discoverySkipped;
		size_t skippedDiscoveryCount = 0;
		/**
		 * Segments walked, segments the store holds, and the bytes those walks
		 * read. Reported with a budget failure so an operator can size
		 * `ROCKSDB_JS_TIMESTAMP_FLOOR_SCAN_MS` from what this store actually
		 * costs rather than by trial.
		 */
		size_t segmentsScanned = 0;
		size_t segmentsTotal = 0;
		uint64_t bytesScanned = 0;
		/** Wall time the whole walk took, one sample per scan, never per frame. */
		std::chrono::milliseconds elapsed{ 0 };
	};

	DurableKeyScan scanLargestDurableKey(
		double plausibleBound,
		std::chrono::milliseconds budget
	);

	/**
	 * Returns a point-in-time snapshot of the files that make up this store, for
	 * backup. Enumerates the sequence files under `dataSetsMutex` (holding
	 * shared_ptrs so they outlive the lock), capturing each file's current `size`
	 * as the byte limit and its on-disk mtime, plus the `txn.state` side file if
	 * present. Rotated files (sequence < current) are marked `immutable`. A malformed
	 * header is excluded with a once-per-file warning because it has no readable
	 * entries. Environmental open/read failures propagate so callers cannot publish
	 * a silently incomplete backup; `collectTransactionLogBackupEntries()` converts
	 * them to a `rocksdb::Status` before control returns to a backup worker.
	 *
	 * `capturedState`, when given, is used in place of the live `txn.state`, which
	 * a later flush may have advanced: the entry a backup captured before listing
	 * its table files (`captureFlushedStateForBackup()`), or an empty one to copy
	 * the store without a position. An all-segment purge since `capturedGeneration`
	 * drops it, as the purge drops the live one: it describes segments the copy no
	 * longer holds.
	 */
	std::vector<TransactionLogBackupEntry> snapshotForBackup(
		const std::function<bool()>& abandon = nullptr,
		bool waitForUnresolved = true,
		const std::optional<TransactionLogBackupEntry>* capturedState = nullptr,
		std::optional<uint64_t> capturedGeneration = std::nullopt
	);

	/**
	 * Reads `txn.state` inline for a backup, or nothing when the store has none or
	 * it is empty, so the store replays in full. Throws when the file holds a
	 * partial or oversized record, which could decode as a position ahead of the
	 * table files.
	 */
	std::optional<TransactionLogBackupEntry> captureFlushedStateForBackup();

	/**
	 * Holds off ordinary (non-destroy) retention purges of `store` until the
	 * returned handle is released. Take it before snapshotForBackup(); see
	 * DESIGN.md for why.
	 */
	static std::shared_ptr<void> pinRetention(const std::shared_ptr<TransactionLogStore>& store);

	/**
	 * Fills `out` with a point-in-time snapshot of this store's statistics
	 * (file/memory/transaction gauges, purge gauges, and lifetime counters).
	 *
	 * Reads the lifetime counters lock-free, then takes dataSetsMutex to walk
	 * the sequence files. The last-flushed position is read up front (before
	 * dataSetsMutex) to keep the dataSetsMutex → flushedStateMutex lock ordering.
	 */
	void collectStats(TransactionLogStoreStats& out);

	/**
	 * Purges transaction logs. By default, it deletes transaction log files older than the
	 * retention period (3 days). If `before` is provided, it deletes transaction log files older
	 * than the specified timestamp. If `all` is true, it deletes all transaction log files.
	 * `suppressAge` turns the retention period off for this run, as `retentionHold` does for every
	 * run: only `before` and `all` then choose files.
	 */
	void purge(
		std::function<void(const std::filesystem::path&, uint32_t entryCount)> visitor,
		const bool all,
		const uint64_t before,
		const bool countEntries = false,
		const bool suppressAge = false
	);

	struct PurgeWatermark final {
		bool known = false;
		/** Upper bound on every entry key purged from this log; meaningful only when known. */
		double purgedThrough = 0;
	};

	PurgeWatermark getPurgeWatermark();

	/**
	 * Makes an unknown watermark known at `max(watermark, baseline)`, durably, when the record proves
	 * every deletion since it began was recorded: `baseline` must cover what was deleted before it. A
	 * known or untracked record is left as it is. Returns the resulting watermark; throws when the
	 * store is closing or the record cannot be written. See DESIGN.md, "Purge baseline".
	 */
	PurgeWatermark setPurgeBaseline(double baseline);

	TransactionLogPurgeRecord purgeRecordSnapshot();

	/**
	 * Marks a store whose directory this process just created as known with nothing purged, and
	 * persists that, so a later open can tell it apart from a store an older release created.
	 */
	void initializeNewPurgeRecord();

	/**
	 * Durably marks the record unknown before destroy removes the store's files, which it may do in
	 * any order. Returns false when that cannot be made durable; destroy must then keep the files.
	 */
	bool invalidatePurgeRecord();

#ifdef ROCKSDB_JS_NATIVE_TESTS
	/** Runs after the purge record is durable and before the first unlink. */
	std::function<void()> afterPurgeRecordPersistedForTests;
	/** Returning true fails the purge record write. */
	std::function<bool()> failPurgeRecordWriteForTests;
	/** Returning true fails the unlink of that sequence's segment. */
	std::function<bool(uint32_t)> failUnlinkForTests;
	/** Runs in a sync walk after it takes the dirty flag and before it lists the segments. */
	std::function<void()> beforeSyncWalkSnapshotForTests;
	std::function<void()> afterSyncWalkSnapshotForTests;
	/** Overrides the per-purge-run scan budget when non-negative. */
	static std::atomic<int64_t> purgeScanBudgetMsForTests;
#endif

	/**
	 * Registers a discovered segment for `sequenceNumber`. Returns false — without
	 * touching the registry, reading its marker or opening it — when that sequence
	 * is already registered; the caller records that as a segment discovery could
	 * not place.
	 */
	bool registerLogFile(const std::filesystem::path& path, const uint32_t sequenceNumber);

	/**
	 * Writes a batch of transaction log entries to the store.
	 *
	 * `logPosition` receives the batch's committed-watermark key, taken before the target segment is
	 * chosen: it orders the batch among uncommitted ones but can be offset 0 of a new segment or the
	 * previous segment's end. `firstEntry`, when given, receives the address where the batch's first
	 * entry was actually written, or {0, 0} if nothing was written.
	 */
	void writeBatch(
		TransactionLogEntryBatch& batch, LogPosition& logPosition, LogPosition* firstEntry = nullptr, bool cancellable = false
	);

	/**
	 * Load all transaction logs from a directory into a new transaction log
	 * store instance. If the retention period is set, any transaction logs that
	 * are older than the retention period will be removed.
	 *
	 * @param path The path to the transaction log store directory.
	 * @param maxFileSize The maximum size of a transaction log before it is
	 * rotated to the next sequence number.
	 * @param retentionMs The retention period for transaction logs.
	 * @param readOnly When true the load mutates nothing on disk: no retention
	 * purge and no tail recovery, because the directory may belong to a live
	 * writer in another process. Comes from the OPENING handle's mode (see
	 * TransactionLogStoreRegistry::DiscoverStores).
	 * @param policy When given, replaces the three settings above with the log's
	 * resolved policy before retention runs.
	 * @returns The transaction log store.
	 */
	static std::shared_ptr<TransactionLogStore> load(
		const std::filesystem::path& path,
		const uint32_t maxFileSize,
		const std::chrono::milliseconds& retentionMs,
		const float maxAgeThreshold,
		const bool readOnly = false,
		const TransactionLogPolicyResolution* policy = nullptr
	);

	/**
	 * Whether the store directory's name is durable in its parent. Creation syncs the parent before
	 * the store is published; for a loaded store the first directory sync does, under syncWalkMutex.
	 */
	bool parentDirectorySynced = false;

	/** Only before the store is published: afterwards its settings are read without a lock. */
	void applyPolicyResolution(const TransactionLogPolicyResolution& resolution);

	/**
	 * Whether load() would rediscover a store of this name on a later open: one
	 * path component that does not start with ".".
	 */
	static bool isDiscoverableName(const std::string& name);

private:
#ifdef ROCKSDB_JS_NATIVE_TESTS
	friend struct TransactionLogStoreTestPeer;

#endif
	/** See DESIGN.md, "A failed sync freezes the flushed state". */
	std::atomic<bool> logSyncFailed = false;

	/**
	 * Set after an append's bytes land, and taken by the next sync walk before it syncs, so an append
	 * that lands during a walk is left for the next one. An append that finds it set leaves it: the
	 * walk that takes it afterwards reads the segment's size under the file mutex the append held,
	 * and a walk that read the size first took the flag before the append could read it.
	 */
	std::atomic<bool> unsyncedAppends = false;

	/** Serializes sync walks, so a walk that finds nothing to sync is not racing one still syncing. */
	std::mutex syncWalkMutex;

	/**
	 * The newest segment whose name a walk has synced into the store directory, under syncWalkMutex.
	 * Syncing a segment makes its bytes durable and not its directory entry.
	 */
	uint32_t directorySyncedThrough = 0;
#ifdef ROCKSDB_JS_NATIVE_TESTS
	uint32_t directorySyncsForTests = 0;
#endif

	/**
	 * Returns what the walk could not open to sync (a closed segment, a directory), or empty.
	 * Nothing is latched for that and the next walk retries; the caller must not publish a position.
	 */
	std::string syncSegments(bool onlyIfAppended);

	struct FailedCancellation {
		LogPosition firstEntry;
		double timestamp;
		LogPosition position;
	};

	/** Guarded by dataSetsMutex. */
	std::vector<FailedCancellation> failedCancellations;

	/**
	 * Positions of unresolved batches logged with abort markers on: the ones that may yet be marked,
	 * so the ones a backup waits for. Guarded by dataSetsMutex.
	 */
	std::vector<LogPosition> cancellablePositions;

	/** Drops `position` from cancellablePositions. Caller holds dataSetsMutex. */
	void eraseCancellable(LogPosition position);

	/** Signalled, while a backup waits, whenever an uncommitted position is released. */
	std::condition_variable positionReleased;
	std::atomic<uint32_t> positionReleaseWaiters = 0;

	/**
	 * Waits until no position in `unresolved` is still uncommitted, or throws once the backup wait
	 * bound passes: a backup must not capture a batch that might yet be aborted. Caller holds
	 * `lock` on dataSetsMutex.
	 */
	void waitForResolution(
		std::unique_lock<std::mutex>& lock, const std::vector<LogPosition>& unresolved, const std::function<bool()>& abandon
	);

	/**
	 * Set while `failedCancellations` is non-empty, or for good once a failed cancellation could not
	 * be recorded at all: the append path tests it without taking dataSetsMutex.
	 */
	std::atomic<bool> cancellationUnresolved = false;
	bool cancellationRecordLost = false;

	/** Marks and syncs one batch; throws on failure. */
	void markAndSync(LogPosition firstEntry, double timestamp);

	/**
	 * Opens a log file for the given sequence number. If the log file does not
	 * exist, it will be created.
	 *
	 * Important! This method must be called with `writeMutex` already locked.
	 *
	 * @param sequenceNumber The sequence number of the log file to open.
	 * @returns The log file.
	 */
	std::shared_ptr<TransactionLogFile> getLogFile(const uint32_t sequenceNumber);

	/**
	 * Resolves `file->size` — the written extent — for a file that was
	 * registered but never opened, by borrowing its handle briefly.
	 *
	 * Discovery leaves every registered file closed (load() opens only the
	 * surviving current one), and a closed file reads `size == 0`, which is
	 * indistinguishable from "empty" to every consumer of the field. Two of them
	 * act on that: the backup snapshot would omit the segment, and doPurge()'s
	 * flushed-position guard would delete a segment whose tail never reached
	 * RocksDB. Anything that makes a decision from `size` must call this first.
	 *
	 * A bare stat is not equivalent: on Windows an active segment is
	 * pre-extended to maxFileSize, so only openFile()'s index scan finds the
	 * real end of entries (see AGENTS.md invariant 5).
	 *
	 * Borrows the handle only — a file that was closed is closed again, so this
	 * costs its syscalls once per process rather than accumulating fds (or, on
	 * Windows, mappings) for its lifetime. A file that fails to open releases
	 * its handle in open() itself.
	 *
	 * Never touches the active segment: its handle belongs to the write path.
	 *
	 * Important! Must be called with `dataSetsMutex` held so another local purge
	 * cannot detach the registered entry while its extent is being resolved.
	 * The actual open is atomic and non-creating, covering cross-process unlink.
	 */
	void ensureExtent(const std::shared_ptr<TransactionLogFile>& file);

	/**
	 * Opens `file` if it is closed and still present on disk.
	 *
	 * Uses the platform's no-create open rather than a separate existence probe,
	 * so purge cannot unlink between the check and a creating O_CREAT/OPEN_ALWAYS
	 * call. Meaningful only with `dataSetsMutex` held; returns whether it opened.
	 */
	bool openIfPresent(TransactionLogFile& file);

	void recordFlushedPosition(rocksdb::SequenceNumber rocksSequenceNumber, bool quietWhenCurrent);
	void writeFlushedPosition(LogPosition latestSequencePosition, uint64_t observedGeneration);
	void warnFlushedStateFailure(const char* what, const char* detail) noexcept;

	void noteLogSyncFailure(uint32_t sequenceNumber, const char* detail) noexcept;

	void doPurge(
		std::function<void(const std::filesystem::path&, uint32_t entryCount)> visitor = nullptr,
		const bool all = false,
		const uint64_t before = 0,
		const bool countEntries = false,
		std::optional<std::chrono::steady_clock::time_point> scanDeadline = std::nullopt,
		const bool suppressAge = false
	);

	bool ageRetentionEnabled(bool suppressAge) const {
		return this->retentionMs.count() > 0 && !this->retentionHold && !suppressAge;
	}

	/** Throws filesystem_error. */
	bool isPastRetention(TransactionLogFile& file, uint64_t before, bool byAge);

	enum class MaxKeyResolution {
		Resolved,
		/** The file's keys cannot be proven (corruption, or the file is gone): purging it makes the watermark unknown. */
		Unknowable,
		/** The scan budget ran out: keep the file for a later run. */
		OutOfTime,
		/** An I/O error: keep the file for a later run. */
		ReadFailed,
	};

	/** Needs no store lock; a current file's result is kept only while its size is unchanged. */
	MaxKeyResolution resolveMaxKey(
		const std::shared_ptr<TransactionLogFile>& file,
		std::optional<std::chrono::steady_clock::time_point> deadline,
		double& maxKey
	);

	/** Runs before purge() takes writeMutex, so appends do not wait on these reads. */
	void scanPurgeCandidates(uint64_t before, std::chrono::steady_clock::time_point deadline, bool byAge);

	/**
	 * Writes `record` with a generation above the newest on disk, folding in the disk's watermark when
	 * it is ahead; a retry of this store's own failed write reuses that write's generation and slot.
	 * Updates `record` to what was written.
	 */
	bool writePurgeRecord(TransactionLogPurgeRecord& record);

	/** Warns once when the write fails. Caller holds writeMutex and dataSetsMutex. */
	bool persistPurgeRecord(TransactionLogPurgeRecord& record);

	/** load() calls it before retention runs. */
	void loadPurgeRecord();

	/**
	 * Moves the writer off the current segment before purge unlinks it; the
	 * next append creates the next segment. Requires writeMutex and dataSetsMutex.
	 */
	void retireCurrentSequenceLocked();

	/**
	 * Syncs txn.state and its directory before purge deletes the highest
	 * registered segment. Returns false, warning once, when it cannot.
	 */
	bool syncFlushedStateForPurge();

	/**
	 * Advances the active log file to the next sequence number and records a
	 * rotation. Must be called with writeMutex held (the only paths that rotate
	 * — writeBatch() and doPurge() — both hold it).
	 */
	inline void advanceSequence() {
		this->currentSequenceNumber.store(this->nextSequenceNumber++, std::memory_order_relaxed);
		this->rotations.fetch_add(1, std::memory_order_relaxed);
	}

	// Sorted-vector helpers for uncommittedTransactionPositions.
	// All callers must hold dataSetsMutex.
	void positionInsert(LogPosition pos) {
		auto it = std::lower_bound(uncommittedTransactionPositions.begin(), uncommittedTransactionPositions.end(), pos,
			[](const UncommittedPosition& entry, const LogPosition& value) { return entry.position < value; });
		// Mimic std::set::insert: skip if the element already exists.
		if (it == uncommittedTransactionPositions.end() || pos < it->position) {
			uncommittedTransactionPositions.insert(it, UncommittedPosition{ pos, {}, {} });
		}
	}
	void positionErase(LogPosition pos, bool readable = true) {
		auto it = std::lower_bound(uncommittedTransactionPositions.begin(), uncommittedTransactionPositions.end(), pos,
			[](const UncommittedPosition& entry, const LogPosition& value) { return entry.position < value; });
		if (it == uncommittedTransactionPositions.end() || pos < it->position) {
			return;
		}
		LoggedBatch passed = it->lastReleased;
		if (!passed && readable) {
			passed = it->batch;
		}
		if (passed) {
			if (it == uncommittedTransactionPositions.begin()) {
				this->lastCommittedBatch = passed;
			} else {
				std::prev(it)->lastReleased = passed;
			}
		}
		uncommittedTransactionPositions.erase(it);
	}
	/** Every change to the head, `lastCommittedBatch` or the registered segments ends with this. */
	void publishLastCommittedLocked() {
		LastCommitted value;
		value.end = *this->lastCommittedPosition;
		if (this->lastCommittedBatch && this->lastCommittedBatch.start < value.end &&
			this->sequenceFiles.find(this->lastCommittedBatch.start.logSequenceNumber) != this->sequenceFiles.end()) {
			value.transaction = this->lastCommittedBatch;
		}
		this->lastCommitted.publish(value);
	}
	void setCommittedHeadLocked(LogPosition head) {
		*this->lastCommittedPosition = head;
		this->publishLastCommittedLocked();
	}
	LogPosition fullyCommittedPosition() const {
		return uncommittedTransactionPositions.empty() ? nextLogPosition : uncommittedTransactionPositions.front().position;
	}

	/**
	 * Performs the actual close work. Must be called with both writeMutex and
	 * dataSetsMutex already held, and isClosing already set to true.
	 */
	void doClose();
};

} // namespace rocksdb_js

#endif
