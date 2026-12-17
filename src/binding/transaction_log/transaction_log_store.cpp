#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <vector>
#include "transaction_log_store.h"
#include "core/debug.h"
#include "core/encoding.h"
#include "core/platform.h"
#include "options/db_options.h"
#include "napi/global_events.h"
#include "fstream"

namespace rocksdb_js {

// iostreams do not promise to set errno, so an untouched value must not read as a cause.
static std::string lastSystemError() {
	int error = errno;
	return error ? std::error_code(error, std::system_category()).message() : std::string("stream error");
}

// How long a backup waits for a captured, logged batch to commit or be aborted. Read once per process
// (::getenv races a process.env write from another thread); malformed or non-positive uses the default.
static unsigned backupUnresolvedWaitMs() {
	static const unsigned ms = []() -> unsigned {
		const char* value = ::getenv("ROCKSDB_JS_BACKUP_UNRESOLVED_WAIT_MS");
		if (value == nullptr) {
			return 30000;
		}
		char* end = nullptr;
		unsigned long parsed = ::strtoul(value, &end, 10);
		return end != value && *end == '\0' && parsed > 0 && parsed <= 86400000 ? static_cast<unsigned>(parsed) : 30000;
	}();
	return ms;
}

// Bounds the reads one purge run spends resolving the largest key of files this process did not write,
// so a cold backlog cannot hold an open (which runs retention under the registry lock) for long.
// Files left unresolved are kept and purged by a later run; a deployment whose files take longer to
// read than the budget raises ROCKSDB_JS_PURGE_SCAN_MS, as for the timestamp-floor walk. Read once
// per process (::getenv races a process.env write from another thread).
#ifdef ROCKSDB_JS_NATIVE_TESTS
std::atomic<int64_t> TransactionLogStore::purgeScanBudgetMsForTests = -1;
#endif
static std::chrono::milliseconds purgeScanBudget() {
#ifdef ROCKSDB_JS_NATIVE_TESTS
	int64_t override = TransactionLogStore::purgeScanBudgetMsForTests.load(std::memory_order_relaxed);
	if (override >= 0) {
		return std::chrono::milliseconds(override);
	}
#endif
	static const std::chrono::milliseconds budget(parseDurationMs(
		::getenv("ROCKSDB_JS_PURGE_SCAN_MS"),
		/*defaultMs=*/2000,
		/*maxMs=*/24ULL * 60ULL * 60ULL * 1000ULL
	));
	return budget;
}

// Helper function to extract exception message from exception_ptr
static std::string getExceptionMessage(std::exception_ptr eptr) {
	if (!eptr) {
		return "No exception information available";
	}
	try {
		std::rethrow_exception(eptr);
	} catch (const std::exception& e) {
		return e.what();
	} catch (const std::string& s) {
		return s;
	} catch (const char* s) {
		return s;
	} catch (...) {
		return "Unknown exception type";
	}
}

TransactionLogStore::TransactionLogStore(
	const std::string& name,
	const std::filesystem::path& path,
	const uint32_t maxFileSize,
	const std::chrono::milliseconds& retentionMs,
	const float maxAgeThreshold
) :
	name(name),
	path(path),
	displayPath(path),
	maxFileSize(maxFileSize > 0 ? maxFileSize : DEFAULT_TRANSACTION_LOG_MAX_SIZE),
	retentionMs(retentionMs),
	maxAgeThreshold(maxAgeThreshold) {
	DEBUG_LOG("%p TransactionLogStore::TransactionLogStore Opening transaction log store \"%s\"\n", this, this->name.c_str());
	lastCommittedPosition = std::make_shared<LogPosition>();
	uncommittedTransactionPositions.reserve(16);
	for (int i = 0; i < RECENTLY_COMMITTED_POSITIONS_SIZE; i++) { // initialize recent commits to not match until values are entered
		this->recentlyCommittedSequencePositions[i].position = { 0, 0 };
		this->recentlyCommittedSequencePositions[i].rocksSequenceNumber = 0x7FFFFFFFFFFFFFFF; // maximum int64, won't match any commit
	}
}

std::atomic<uint64_t> TransactionLogStore::segmentRemovals = 0;

TransactionLogStore::~TransactionLogStore() {
	DEBUG_LOG("%p TransactionLogStore::~TransactionLogStore Closing transaction log store \"%s\"\n", this, this->name.c_str());
	this->close();
}

void TransactionLogStore::doClose() {
	// Assumes writeMutex and dataSetsMutex are already held, and isClosing == true.
	std::vector<std::shared_ptr<TransactionLogFile>> logFilesToClose;

	DEBUG_LOG("%p TransactionLogStore::close Closing transaction log store \"%s\"\n", this, this->name.c_str());

	for (auto it = this->sequenceFiles.begin(); it != this->sequenceFiles.end();) {
		auto logFile = it->second;
		logFilesToClose.push_back(logFile);
		it = this->sequenceFiles.erase(it);
		segmentRemovals.fetch_add(1, std::memory_order_relaxed);
	}
	this->publishLastCommittedLocked();

	// Close the state file if it's open. flushedStateMutex must be held for
	// all flushedStateFile access; release it before calling doPurge() since
	// doPurge() → getLastFlushedPosition() will acquire flushedStateMutex
	// itself (and we must not hold it when doPurge re-acquires it).
	{
		std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);
		if (this->flushedStateFile.is_open()) {
			this->flushedStateFile.close();
		}
	}

	for (auto& logFile : logFilesToClose) {
		logFile->close();
	}

	this->doPurge();
}

void TransactionLogStore::close() {
	// set the closing flag to prevent concurrent closes
	bool expected = false;
	if (!this->isClosing.compare_exchange_strong(expected, true)) {
		// already closing, return early
		DEBUG_LOG("%p TransactionLogStore::close Already closing, skipping \"%s\"\n", this, this->name.c_str());
		return;
	}

	if (this->cancellationUnresolved.load(std::memory_order_acquire)) {
		this->retryFailedCancellations();
	}

	std::lock_guard<std::mutex> lock(this->writeMutex);
	std::lock_guard<std::mutex> dataSetsLock(this->dataSetsMutex);
	this->doClose();
}

bool TransactionLogStore::tryClose() {
	// Fast path: already closing.
	if (this->isClosing.load(std::memory_order_relaxed)) {
		return true;
	}

	// Phase 1 — quick count check under transactionBindMutex.
	// transactionBindMutex is a lightweight lock used only for pendingTransactionCount
	// increments and the isClosing assignment; it is never held during I/O.
	uint64_t bindGeneration;
	{
		std::lock_guard<std::mutex> bindLock(this->transactionBindMutex);
		if (this->isClosing.load(std::memory_order_relaxed)) return true;
		bindGeneration = this->transactionBindGeneration;
		if (this->pendingTransactionCount.load(std::memory_order_relaxed) > 0) {
			DEBUG_LOG("%p TransactionLogStore::tryClose Skipping (phase 1): pendingTransactionCount=%d\n",
				this, this->pendingTransactionCount.load(std::memory_order_relaxed));
			return false;
		}
	}

	// Phase 2 — drain any in-progress writeBatch and check uncommitted positions.
	// Acquiring writeMutex here blocks until any concurrent writeBatch() finishes
	// (writeBatch holds writeMutex for its full duration, including the
	// pendingTransactionCount decrement and position insertion at the end).
	{
		std::lock_guard<std::mutex> writeLock(this->writeMutex);
		std::lock_guard<std::mutex> dataLock(this->dataSetsMutex);
		if (this->isClosing.load(std::memory_order_relaxed)) return true;
		for (const auto& [pos, batch, lastReleased] : this->uncommittedTransactionPositions) {
			if (pos.positionInLogFile == this->nextLogPosition.positionInLogFile &&
				pos.logSequenceNumber == this->nextLogPosition.logSequenceNumber) {
				continue; // sentinel entry, not a real transaction
			}
			DEBUG_LOG("%p TransactionLogStore::tryClose Skipping (phase 2): uncommitted position (%u, %u)\n",
				this, pos.logSequenceNumber, pos.positionInLogFile);
			return false;
		}
	}

#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->tryCloseBeforeClosingLatchForTests) {
		this->tryCloseBeforeClosingLatchForTests();
	}
#endif

	// Phase 3 — latch isClosing unless a transaction bound since phase 1: it may
	// have written and left the count after phase 2's scan, so neither check saw it.
	{
		std::lock_guard<std::mutex> bindLock(this->transactionBindMutex);
		if (this->isClosing.load(std::memory_order_relaxed)) return true;
		if (this->transactionBindGeneration != bindGeneration) {
			DEBUG_LOG("%p TransactionLogStore::tryClose Skipping (phase 3): transaction bound during check\n", this);
			return false;
		}
		bool expected = false;
		this->isClosing.compare_exchange_strong(expected, true);
	}

	// Phase 4 — perform the actual close.
	// Any writeBatch() that starts after phase 3 will see isClosing=true and
	// throw immediately. Phase 4 waits for any writeBatch() that already holds
	// writeMutex to finish before we tear down the store.
	{
		std::lock_guard<std::mutex> writeLock(this->writeMutex);
		std::lock_guard<std::mutex> dataLock(this->dataSetsMutex);
		this->doClose();
	}
	return true;
}

bool TransactionLogStore::tryBindTransaction() {
	std::lock_guard<std::mutex> bindLock(this->transactionBindMutex);
	if (this->isClosing.load(std::memory_order_relaxed)) {
		return false;
	}
	this->pendingTransactionCount++;
	this->transactionBindGeneration++;
	return true;
}

std::shared_ptr<TransactionLogFile> TransactionLogStore::getLogFile(const uint32_t sequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	auto it = this->sequenceFiles.find(sequenceNumber);
	std::shared_ptr<TransactionLogFile> logFile = it != this->sequenceFiles.end() ? it->second : nullptr;

	if (!logFile) {
		DEBUG_LOG("%p TransactionLogStore::getLogFile No log file found, creating store \"%s\" (seq=%u)\n",
			this, this->path.string().c_str(), sequenceNumber);

		// ensure the directory exists before creating the file (should already exist)
		DEBUG_LOG("%p TransactionLogStore::getLogFile Creating directory: %s\n", this, this->path.string().c_str());
		rocksdb_js::tryCreateDirectory(this->path);

		std::string filename = std::to_string(sequenceNumber) + ".txnlog";
		auto logFilePath = this->path / filename;
		logFile = std::make_shared<TransactionLogFile>(logFilePath, sequenceNumber, true);
		logFile->readOnly = this->readOnly;
		this->sequenceFiles[sequenceNumber] = logFile;
		this->nextLogPosition = { 0, sequenceNumber };
	}

	return logFile;
}

void TransactionLogStore::rotateToNextSequence(const std::shared_ptr<TransactionLogFile>& oldFile) {
	// The file we are rotating away from is now frozen: drop its strong memory-map
	// reference so the mapping is released once any JS buffers a reader mapped from
	// it while it was current are GC'd, rather than staying pinned until the file
	// is re-read as frozen or purged.
	//
	// Called under writeMutex (the write path). Take dataSetsMutex too so the
	// downgrade + currentSequenceNumber bump are atomic with respect to readers
	// that derive a file's strong-vs-weak map ownership from currentSequenceNumber
	// — getMemoryMap() and findPositionByTimestamp() both compute `isCurrent` under
	// dataSetsMutex. Without this, a reader could read currentSequenceNumber == N
	// (isCurrent=true) and re-pin file N's map strongly in getMemoryMapLocked()
	// after this method has already downgraded it, permanently retaining the
	// mapping and defeating the release. Serializing here forces the reader to be
	// wholly before (sees N, then this downgrade undoes its strong ref) or wholly
	// after (sees N+1, maps frozen/weak). Lock order is writeMutex -> dataSetsMutex,
	// consistent with the rest of the store; no caller holds dataSetsMutex already.
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	if (oldFile) {
		oldFile->downgradeMapToFrozen();
	}
	this->advanceSequence();
	this->nextLogPosition = { 0, this->currentSequenceNumber.load(std::memory_order_relaxed) };
}

std::shared_ptr<MemoryMap> TransactionLogStore::getMemoryMap(uint32_t logSequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	auto it = this->sequenceFiles.find(logSequenceNumber);
	auto logFile = it != this->sequenceFiles.end() ? it->second.get() : nullptr;
	if (!logFile) {
		return nullptr;
	}
	if (!this->openIfPresent(*logFile)) {
		return nullptr;
	}
	// Return a strong reference: for a frozen file the log file itself keeps only
	// a weak handle, so this strong ref (and the JS external buffer it is handed
	// to) is what keeps the mapping alive.
	//
	// `isCurrent` decides strong-vs-weak ownership down in getMemoryMapLocked().
	// We hold dataSetsMutex across the read and the getMemoryMap() call, and
	// rotateToNextSequence() takes the same lock around its downgrade + sequence
	// bump, so this isCurrent value cannot go stale mid-call (a frozen file can
	// never be re-pinned as current here).
	bool isCurrent = this->currentSequenceNumber.load(std::memory_order_relaxed) == logSequenceNumber;
	return logFile->getMemoryMap(isCurrent ? maxFileSize : // if it is the most current log, it will be growing so we need to allocate the max size
			logFile->size.load(std::memory_order_relaxed), // otherwise it is frozen, use the file size
		isCurrent);
}

bool TransactionLogStore::openIfPresent(TransactionLogFile& file) {
	if (file.isOpen()) {
		return true;
	}
	return file.openExisting(this->latestTimestamp);
}

uint32_t TransactionLogStore::nextSequenceAfter(uint32_t sequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	auto it = this->sequenceFiles.upper_bound(sequenceNumber);
	return it == this->sequenceFiles.end() ? 0 : it->first;
}

uint64_t TransactionLogStore::getLogFileSize(uint32_t logSequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);

	if (logSequenceNumber > 0) {
		auto it = this->sequenceFiles.find(logSequenceNumber);
		auto logFile = it != this->sequenceFiles.end() ? it->second.get() : nullptr;
		if (!logFile) {
			return 0;
		}
		if (!this->openIfPresent(*logFile)) {
			return 0;
		}
		return logFile->size;
	}

	// get the total size of all log files
	uint64_t size = 0;
	for (auto& [key, logFile] : this->sequenceFiles) {
		if (!this->openIfPresent(*logFile)) {
			continue;
		}
		size += logFile->size;
	}
	return size;
}

std::weak_ptr<LogPosition> TransactionLogStore::getLastCommittedPosition() {
	// Initialize lastCommittedPosition if it's still at {0, 0} and invalid
	if (this->lastCommittedPosition->fullPosition == 0) {
		// Get flushed position before acquiring lock to avoid deadlock
		LogPosition flushedPosition = this->getLastFlushedPosition();

		std::lock_guard<std::mutex> lock(this->dataSetsMutex);

		// Double-check after acquiring lock
		this->seedLastCommittedPositionLocked(flushedPosition);
	}
	return this->lastCommittedPosition;
}

LastCommitted TransactionLogStore::getLastCommitted() {
	LastCommitted committed = this->lastCommitted.read();
	if (committed.end.logSequenceNumber == 0) {
		// Nothing has seeded the head yet. Same lock order as getLastCommittedPosition().
		LogPosition flushedPosition = this->getLastFlushedPosition();
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		this->seedLastCommittedPositionLocked(flushedPosition);
		committed = this->lastCommitted.read();
	}
	return committed;
}

void TransactionLogStore::seedLastCommittedPositionLocked(LogPosition flushedPosition) {
	if (this->lastCommittedPosition->fullPosition != 0) {
		return;
	}
	LogPosition initialPosition = { 0, 0 };

	// First, try to use the last flushed position from disk
	if (flushedPosition.fullPosition > 0) {
		initialPosition = flushedPosition;
	}
	// If no flushed position exists, use the beginning of the first extant log file
	else if (!this->sequenceFiles.empty()) {
		auto firstLogFile = this->sequenceFiles.begin()->second;
		initialPosition = { TRANSACTION_LOG_FILE_HEADER_SIZE, firstLogFile->sequenceNumber };
	}
	// Otherwise, use current position
	else {
		uint32_t currentSeq = this->currentSequenceNumber.load(std::memory_order_relaxed);
		if (currentSeq > 0) {
			initialPosition = { TRANSACTION_LOG_FILE_HEADER_SIZE, currentSeq };
		}
	}

	this->setCommittedHeadLocked(initialPosition);
}

LogPosition TransactionLogStore::findPositionByTimestamp(double timestamp, ExactStartSpan* span) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	uint32_t currentSeq = this->currentSequenceNumber.load(std::memory_order_relaxed);

	// Built newest segment first, during the descent; see DESIGN.md "Exact-start lookups".
	LogPosition stop = { 0, 0 };
	LogPosition tail = { 0, 0 };
	bool stopFound = false;
	auto addToSpan = [&](uint32_t sequenceNumber, uint32_t newerPresent, const TimestampSpan& segment) {
		if (stopFound) {
			return;
		}
		if (newerPresent == 0 || newerPresent != sequenceNumber + 1 || !segment.complete) {
			tail = { segment.indexedBatchEnd, sequenceNumber };
		}
		uint32_t lastAtOrBelow = segment.lastAtOrBelow;
		if (segment.lastBreak != 0 && lastAtOrBelow <= segment.lastBreak) {
			tail = { segment.batchEndBeforeBreak, sequenceNumber };
			if (lastAtOrBelow != 0) {
				lastAtOrBelow = std::min(lastAtOrBelow, segment.batchEndBeforeBreak);
			}
		}
		if (lastAtOrBelow != 0) {
			stop = { lastAtOrBelow, sequenceNumber };
			stopFound = true;
		}
	};
	auto finish = [&](LogPosition start) {
		if (span) {
			if (!stopFound) {
				stop = start;
			}
			if (stop < tail) {
				span->stop = stop;
				span->tail = tail;
			}
			span->segmentRemovals = segmentRemovals.load(std::memory_order_relaxed);
		}
		return start;
	};

	// Descend through the *registered* segments from the current sequence, stepping by map
	// order rather than by `--sequenceNumber`. That distinction is the whole point: a missing
	// sequence is a hole, not the bottom of the log — a segment can be purged, or deleted out
	// of band and never registered at load — and `find(--sequenceNumber)` ended the walk at
	// the first one, so every older survivor below it became unreachable and a reader asking
	// for an old timestamp silently got only the newest contiguous run (invariant 30).
	//
	// `above` is the registered sequence one step newer than the entry being examined, so the
	// two "the timestamp belongs further up" exits can name a segment that exists instead of
	// `sequenceNumber + 1`, which a hole may have removed.
	auto it = this->sequenceFiles.upper_bound(currentSeq);
	uint32_t above = 0;
	while (it != this->sequenceFiles.begin()) {
		--it;
		uint32_t sequenceNumber = it->first;
		auto logFile = it->second.get();
		bool isCurrent = sequenceNumber == currentSeq;
		// Directory iteration order is unspecified, so registerLogFile() may not have opened an
		// older file before a higher sequence became current. Skip a registered segment that is
		// gone from disk rather than opening it: open() creates, so the walk would leave a
		// header-only ghost behind (openIfPresent).
		if (this->openIfPresent(*logFile)) {
			TimestampSpan segment;
			uint32_t positionInLogFile = logFile->findPositionByTimestamp(
				timestamp,
				isCurrent ? this->maxFileSize : logFile->size.load(std::memory_order_relaxed),
				isCurrent,
				false,
				span ? &segment : nullptr
			);
			if (positionInLogFile == 0xFFFFFFFF) {
				if (above != 0) {
					return finish({ TRANSACTION_LOG_FILE_HEADER_SIZE, above });
				}
				return finish({ logFile->size.load(std::memory_order_relaxed), sequenceNumber });
			}
			if (span) {
				addToSpan(sequenceNumber, above, segment);
			}
			if (positionInLogFile > 0) {
				return finish({ positionInLogFile, sequenceNumber });
			}
			// Only a segment we could actually open becomes `above`: both exits below hand
			// this back as a position to read from, and naming a registered-but-absent
			// segment there would send the reader to a file that is not on disk.
			above = sequenceNumber;
		}
	}
	// Older than every registered segment: start at the beginning of the oldest one that exists,
	// falling back to the current sequence when the store holds no segments at all.
	return finish({ TRANSACTION_LOG_FILE_HEADER_SIZE, above != 0 ? above : currentSeq });
}

TransactionLogStore::DurableKeyScan TransactionLogStore::scanLargestDurableKey(
	double plausibleBound,
	std::chrono::milliseconds budget
) {
	std::vector<std::shared_ptr<TransactionLogFile>> files;
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		files.reserve(this->sequenceFiles.size());
		for (auto it = this->sequenceFiles.rbegin(); it != this->sequenceFiles.rend(); ++it) {
			files.push_back(it->second);
		}
	}

	const auto scanStarted = std::chrono::steady_clock::now();
	const auto deadline = scanStarted + budget;
	const LogPosition flushedPosition = this->getLastFlushedPosition();
	const uint32_t newestSequence = files.empty() ? 0 : files.front()->sequenceNumber;
	auto wasPurged = [this](const std::shared_ptr<TransactionLogFile>& logFile) {
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		auto it = this->sequenceFiles.find(logFile->sequenceNumber);
		return it == this->sequenceFiles.end() || it->second != logFile;
	};
	DurableKeyScan result;
	result.discoveryIncomplete = this->discoveryIncomplete;
	result.complete = !result.discoveryIncomplete;
	result.segmentsTotal = files.size();
	result.discoverySkipped = this->discoverySkipped;
	result.skippedDiscoveryCount = this->skippedDiscoveryCount;

	for (const auto& logFile : files) {
		// Refusal is already decided, and DBRegistry::OpenDB holds databasesMutex
		// across DBDescriptor::open, so scanning further would only stall unrelated
		// opens and closes.
		if (!result.complete || result.refusedKey > 0) {
			break;
		}
		if (std::chrono::steady_clock::now() >= deadline) {
			result.budgetExhausted = true;
			result.complete = false;
			break;
		}

		try {
			auto fileScan = logFile->scanMaxEntryTimestamp(plausibleBound, deadline);
			result.bytesScanned += fileScan.scannedBytes;
			if (fileScan.kind != RecoveryScan::Kind::Incomplete) {
				result.segmentsScanned++;
			}
			if (fileScan.maxTimestamp > result.largestKey) {
				result.largestKey = fileScan.maxTimestamp;
			}
			if (fileScan.maxImplausibleTimestamp > result.refusedKey) {
				result.refusedKey = fileScan.maxImplausibleTimestamp;
				result.refusedKeySegment = logFile->path.filename().string();
			}
			switch (fileScan.kind) {
				case RecoveryScan::Kind::Clean:
					break;
				case RecoveryScan::Kind::MidFileCorruption:
					result.stoppedAtBreak = true;
					result.complete = false;
					break;
				case RecoveryScan::Kind::TruncateTail:
					result.tornTail = true;
					// Only the newest writable segment can end in an interrupted
					// append. A tail break in an older or retired file is durable
					// corruption, even when txn.state has not caught up to it.
					if (logFile->sequenceNumber != newestSequence ||
						logFile->retiredAppendBoundary.load(std::memory_order_relaxed) > 0 ||
						logFile->sequenceNumber < flushedPosition.logSequenceNumber ||
						(logFile->sequenceNumber == flushedPosition.logSequenceNumber &&
							fileScan.validEnd < flushedPosition.positionInLogFile)) {
						result.stoppedAtBreak = true;
						result.complete = false;
					}
					break;
				case RecoveryScan::Kind::Incomplete:
					result.budgetExhausted = true;
					result.complete = false;
					break;
			}
		} catch (const std::exception& e) {
			if (wasPurged(logFile)) {
				continue;
			}
			result.readFailed = true;
			result.complete = false;
			DEBUG_LOG("%p TransactionLogStore::scanLargestDurableKey Failed to scan %s: %s\n",
				this, logFile->path.string().c_str(), e.what());
		} catch (...) {
			if (wasPurged(logFile)) {
				continue;
			}
			result.readFailed = true;
			result.complete = false;
			DEBUG_LOG("%p TransactionLogStore::scanLargestDurableKey Failed to scan %s\n",
				this, logFile->path.string().c_str());
		}
	}

	result.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::steady_clock::now() - scanStarted
	);
	return result;
}

LogPosition TransactionLogStore::getLastFlushedPosition() {
	std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);
	auto stateFilePath = this->path / "txn.state";
	std::ifstream inputFile(stateFilePath, std::ios::binary | std::ios::in);
	LogPosition position = { 0, 0 };

	if (inputFile.is_open()) {
		inputFile.read(reinterpret_cast<char*>(&position), sizeof(position));
		if (inputFile.gcount() != static_cast<std::streamsize>(sizeof(position))) {
			// A torn record must not authorize a purge or a sequence floor.
			position = { 0, 0 };
		}
		inputFile.close();
	}

	return position;
}

void TransactionLogStore::ensureExtent(const std::shared_ptr<TransactionLogFile>& file) {
	if (file->size.load(std::memory_order_relaxed) != 0 || file->isOpen()) {
		return;
	}

	// Never borrow the active segment's handle. Its lifecycle belongs to the
	// write path — load()'s post-discovery activation and writeEntries() open it
	// before appending — so the only way it reads size 0 and closed is the
	// window between getLogFile() creating it and the first append, where 0 is
	// the truth. A close() here would drop a handle (and, on Windows, the mapping)
	// the next append expects to still hold.
	if (file->sequenceNumber == this->currentSequenceNumber.load(std::memory_order_relaxed)) {
		return;
	}

	// The no-create OS open closes the stat/open race with purge: an absent
	// registered segment remains absent instead of becoming a header-only ghost.
	if (!file->openExisting(this->latestTimestamp)) {
		return;
	}
	file->close();
}

std::optional<TransactionLogBackupEntry> TransactionLogStore::captureFlushedStateForBackup() {
	// Inline, because databaseFlushed() rewrites txn.state in place under
	// flushedStateMutex: a later re-read, or an unlocked one, could see a newer or
	// torn position. Never take dataSetsMutex under it (dataSetsMutex →
	// flushedStateMutex).
	std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);

	std::filesystem::path statePath = this->path / "txn.state";
	// A destroy removes the file without this mutex, and a store of the same name can recreate it;
	// the destroyed store is then left out of the backup.
	auto vanished = [this, &statePath]() {
		if (this->isClosing.load(std::memory_order_acquire)) {
			return true;
		}
		std::error_code ec;
		return !std::filesystem::exists(statePath, ec) && !ec;
	};
	std::error_code existsEc;
	const bool exists = std::filesystem::exists(statePath, existsEc);
	if (existsEc) {
		if (vanished()) {
			return std::nullopt;
		}
		throw std::runtime_error("Unable to stat " + statePath.string() + ": " + existsEc.message());
	}
	if (!exists) {
		return std::nullopt;
	}
	std::error_code timeEc;
	auto stateMtime = std::filesystem::last_write_time(statePath, timeEc);
	if (timeEc) {
		if (vanished()) {
			return std::nullopt;
		}
		throw std::runtime_error("Unable to stat " + statePath.string() + ": " + timeEc.message());
	}
	std::ifstream in(statePath, std::ios::binary | std::ios::ate);
	if (!in) {
		if (vanished()) {
			return std::nullopt;
		}
		throw std::runtime_error("Unable to open " + statePath.string());
	}
	std::streamoff len = in.tellg();
	if (len == 0) {
		// A crash between creating the file and its first write; recovery reads it as position zero.
		return std::nullopt;
	}
	if (len != static_cast<std::streamoff>(sizeof(LogPosition))) {
		if (vanished()) {
			return std::nullopt;
		}
		throw std::runtime_error(
			"Unable to read " + statePath.string() + ": it is " + std::to_string(len) + " bytes, expected " +
			std::to_string(sizeof(LogPosition))
		);
	}
	std::string contents(sizeof(LogPosition), '\0');
	in.seekg(0);
	in.read(contents.data(), len);
	if (!in) {
		throw std::runtime_error("Unable to read " + statePath.string());
	}
	TransactionLogBackupEntry stateEntry;
	stateEntry.relativeName = "txn.state";
	stateEntry.sourcePath = statePath;
	stateEntry.byteLimit = static_cast<uint64_t>(len);
	stateEntry.mtime = stateMtime;
	stateEntry.immutable = false;
	stateEntry.inlineContents = std::move(contents);
	return stateEntry;
}

std::vector<TransactionLogBackupEntry> TransactionLogStore::snapshotForBackup(
	const std::function<bool()>& abandon,
	bool waitForUnresolved,
	const std::optional<TransactionLogBackupEntry>* capturedState,
	std::optional<uint64_t> capturedGeneration
) {
	// txn.state comes before the segment sizes: sizes only grow, so its position
	// can never point past the captured extents.
	std::optional<TransactionLogBackupEntry> stateEntry =
		capturedState ? *capturedState : this->captureFlushedStateForBackup();

	// Snapshot the sequence files under dataSetsMutex, copying shared_ptrs so the
	// files outlive the lock (the CoolTransactionLogs pattern). Also capture the
	// current sequence so we can mark rotated (immutable) files.
	std::vector<std::pair<uint32_t, std::shared_ptr<TransactionLogFile>>> files;
	std::vector<uint64_t> byteLimits;
	uint32_t current;
	TransactionLogPurgeRecord purgeRecordCapture;
	bool omittedMalformed = false;
	// With abort markers in use, no append may be mid-flight while the sizes and the unresolved set
	// are captured: an appending batch's bytes count in `size` before its position stops equalling
	// nextLogPosition, the sentinel skipped below. A batch sets abortMarkersInUse before its
	// position is inserted under dataSetsMutex, so a capture that finds it set only at the end
	// is redone under writeMutex.
	for (bool markersInUse = waitForUnresolved && this->abortMarkersInUse.load(std::memory_order_acquire);;) {
		files.clear();
		byteLimits.clear();
		omittedMalformed = false;
		std::unique_lock<std::mutex> writeLock(this->writeMutex, std::defer_lock);
		if (markersInUse) {
			writeLock.lock();
		}
		std::unique_lock<std::mutex> lock(this->dataSetsMutex);
		current = this->currentSequenceNumber.load(std::memory_order_relaxed);
		files.reserve(this->sequenceFiles.size());
		for (const auto& [seq, file] : this->sequenceFiles) {
			// Resolve the written extent of a lazily-registered segment, or the
			// `byteLimit == 0` skip below silently omits it from the backup
			// (directory iteration order decides which segments are lazy, so ext4
			// hits those orders and APFS hides them). close() leaves `size` set, so
			// successful opens cost their syscalls once per process. A malformed file
			// remains unresolved and is retried so a repaired segment can rejoin backups.
			try {
				this->ensureExtent(file);
			} catch (const TransactionLogFormatException& e) {
				// A malformed header has no readable entries, so there is nothing to
				// back up. Other open failures propagate: the segment may be healthy,
				// and reporting success would publish an incomplete backup.
				omittedMalformed = true;
				if (!file->malformedBackupWarningEmitted.exchange(true, std::memory_order_relaxed)) {
					const auto displayFilePath = this->displayPath / file->path.filename();
					std::ostringstream msg;
					msg << "Transaction log segment " << displayFilePath.string()
						<< " could not be opened to measure its extent (" << e.what()
						<< "); it is excluded from this backup.";
					DEBUG_LOG("%p TransactionLogStore::snapshotForBackup WARNING: %s\n", this, msg.str().c_str());
					emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
				}
				continue;
			}
			files.emplace_back(seq, file);
			// `size` is atomic and append-owned, so [0, byteLimit) is a stable,
			// complete prefix even if a concurrent append is in flight (we simply
			// capture the pre-append extent). Captured with the unresolved set below.
			byteLimits.push_back(file->size.load(std::memory_order_relaxed));
		}
		if (!markersInUse && waitForUnresolved && this->abortMarkersInUse.load(std::memory_order_acquire)) {
			markersInUse = true;
			continue;
		}
		if (markersInUse) {
			// A batch still unresolved here may yet be marked aborted, which a copy taken now would
			// not show, and a restore would replay it. Wait until every one commits or is marked.
			std::vector<LogPosition> unresolved = this->cancellablePositions;
			writeLock.unlock();
			this->waitForResolution(lock, unresolved, abandon);
		}
		// After any wait above, which releases dataSetsMutex.
		if (capturedGeneration && *capturedGeneration != this->flushedStateGeneration.load(std::memory_order_relaxed)) {
			stateEntry.reset();
		}
		// With the segment list, under dataSetsMutex, which every purge holds. A restore lacks an omitted
		// segment, and its keys cannot be proven.
		purgeRecordCapture = this->purgeRecordSnapshot();
		if (omittedMalformed) {
			purgeRecordCapture.loseCoverage();
		}
		break;
	}

	std::vector<TransactionLogBackupEntry> entries;
	entries.reserve(files.size() + 2);
	for (size_t i = 0; i < files.size(); i++) {
		const auto& [seq, file] = files[i];
		uint64_t byteLimit = byteLimits[i];
		if (byteLimit == 0) {
			// A just-created current file whose header has not landed yet — nothing
			// to back up, and a header-less file would confuse recovery on restore.
			// The extent is seeded above, so this no longer also means "registered
			// but never opened".
			// Any other file with no extent is gone from disk.
			double maxKey;
			if (seq != current) {
				if (seq > purgeRecordCapture.throughSequence || !file->knownMaxEntryKey(maxKey)) {
					purgeRecordCapture.loseCoverage();
				} else if (maxKey > purgeRecordCapture.watermark) {
					purgeRecordCapture.watermark = maxKey;
				}
			}
			continue;
		}
		std::error_code ec;
		auto mtime = std::filesystem::last_write_time(file->path, ec);
		if (ec) {
			// The file was purged out from under us between the snapshot and now;
			// skip it (a rotated file that's gone contributes nothing to restore).
			// The record captured with it would vouch for a history this backup no longer holds.
			purgeRecordCapture.loseCoverage();
			continue;
		}
		entries.push_back({
			file->path.filename().string(),
			file->path,
			byteLimit,
			mtime,
			// A retired file is frozen but its physical inode includes an orphaned
			// tail beyond byteLimit, so it must take the prefix-copy path.
			seq != current &&
				file->retiredAppendBoundary.load(std::memory_order_relaxed) == 0,
			{}, // read from disk, not inline
		});
	}

	if (stateEntry) {
		entries.push_back(std::move(*stateEntry));
	}

	// A restored log keeps its policy, or the first open after the restore would apply the database
	// retention to it. An unreadable record is restored as an unreadable one, so the log stays on hold.
	std::string policyImage;
	if (this->policyRecorded.load(std::memory_order_relaxed)) {
		policyImage = encodeTransactionLogPolicyRecord(this->policy());
	} else if (this->policyUnreadable) {
		// Not the file's bytes: it may be a link or a FIFO, which is why it could not be read.
		policyImage.assign(1, '\0');
	}
	if (!policyImage.empty()) {
		entries.push_back({
			TRANSACTION_LOG_POLICY_RECORD_NAME,
			this->path / TRANSACTION_LOG_POLICY_RECORD_NAME,
			policyImage.size(),
			std::filesystem::file_time_type::clock::now(),
			false,
			std::move(policyImage),
		});
	}

	// A store with nothing to copy and nothing purged stays out of the backup: a restore recreates it
	// as new, which is what it was.
	if (!entries.empty() || !purgeRecordCapture.known || purgeRecordCapture.watermark > 0) {
		purgeRecordCapture.generation = std::max<uint64_t>(purgeRecordCapture.generation, 1);
		std::string purgeRecordImage = encodeTransactionLogPurgeRecordImage(purgeRecordCapture);
		entries.push_back({
			TRANSACTION_LOG_PURGE_RECORD_NAME,
			this->path / TRANSACTION_LOG_PURGE_RECORD_NAME,
			purgeRecordImage.size(),
			std::filesystem::file_time_type::clock::now(),
			false,
			std::move(purgeRecordImage),
		});
	}

	return entries;
}

void TransactionLogStore::collectStats(TransactionLogStoreStats& out) {
	// identity
	out.name = this->name;
	out.path = this->displayPath.string();

	// lifetime counters and config are lock-free / immutable
	out.transactionsWritten = this->transactionsWritten.load(std::memory_order_relaxed);
	out.entriesWritten = this->entriesWritten.load(std::memory_order_relaxed);
	out.bytesWritten = this->bytesWritten.load(std::memory_order_relaxed);
	out.rotations = this->rotations.load(std::memory_order_relaxed);
	out.filesPurged = this->filesPurged.load(std::memory_order_relaxed);
	out.bytesPurged = this->bytesPurged.load(std::memory_order_relaxed);
	out.purgeRuns = this->purgeRuns.load(std::memory_order_relaxed);
	out.databaseFlushes = this->databaseFlushes.load(std::memory_order_relaxed);
	out.writeFailures = this->writeFailures.load(std::memory_order_relaxed);
	out.abortsMarked = this->abortsMarked.load(std::memory_order_relaxed);
	out.abortMarkFailures = this->abortMarkFailures.load(std::memory_order_relaxed);
	out.watermarkPinnedUs = this->watermarkPinnedUs.load(std::memory_order_relaxed);
	out.pinnedTransactions = this->pinnedTransactions.load(std::memory_order_relaxed);
	out.lastPurgeMs = this->lastPurgeMs.load(std::memory_order_relaxed);
	out.maxFileSize = this->maxFileSize;
	out.retentionMs = static_cast<uint64_t>(this->retentionMs.count());
	out.maxAgeThreshold = this->maxAgeThreshold;
	out.policyRecorded = this->policyRecorded.load(std::memory_order_relaxed);
	out.retentionHold = this->retentionHold;
	out.pendingTransactions = this->pendingTransactionCount.load(std::memory_order_relaxed);
	out.retentionPins = this->retentionPins.load(std::memory_order_relaxed);

	// Read the flushed position before taking dataSetsMutex: getLastFlushedPosition()
	// acquires flushedStateMutex, and the required lock ordering is
	// dataSetsMutex → flushedStateMutex, so we must not already hold dataSetsMutex.
	LogPosition flushedPosition = this->getLastFlushedPosition();
	out.lastFlushedPosition = flushedPosition;

	auto now = std::chrono::system_clock::now();
	bool hasOldest = false;
	std::chrono::system_clock::time_point oldestWriteTime;

	std::lock_guard<std::mutex> lock(this->dataSetsMutex);

	out.currentSequenceNumber = this->currentSequenceNumber;
	out.nextLogPosition = this->nextLogPosition;
	out.fileCount = static_cast<uint32_t>(this->sequenceFiles.size());
	out.uncommittedTransactions = static_cast<uint32_t>(this->uncommittedTransactionPositions.size());
	out.oldestSequenceNumber = this->sequenceFiles.empty() ? 0 : this->sequenceFiles.begin()->first;

	this->seedLastCommittedPositionLocked(flushedPosition);
	const LastCommitted committed = this->lastCommitted.read();
	if (committed.end.logSequenceNumber != 0) {
		out.lastCommittedPosition = committed.end;
		out.hasLastCommittedPosition = true;
		out.lastCommittedTransaction = committed.transaction;
	}

	const bool retentionEnabled = this->ageRetentionEnabled(false);

	for (const auto& [seq, logFile] : this->sequenceFiles) {
		// A registered-but-never-opened older file still reads 0 here (see
		// snapshotForBackup); collectStats is deliberately syscall-free, so it
		// under-reports totalSizeBytes for those until something opens them.
		uint32_t fileSize = logFile->size.load(std::memory_order_relaxed);
		out.totalSizeBytes += fileSize;
		if (seq == this->currentSequenceNumber) {
			out.currentFileSize = fileSize;
		}

		// memory: the memoryMap shared_ptr is guarded by the per-file fileMutex
		// (not dataSetsMutex), so copy it under that lock. mapSize is immutable
		// after construction, so it is safe to read once the pointer is copied.
		std::shared_ptr<MemoryMap> memoryMap;
		{
			std::lock_guard<std::mutex> fileLock(logFile->fileMutex);
			memoryMap = logFile->memoryMap;
		}
		if (memoryMap) {
			out.mappedBytes += memoryMap->mapSize;
			out.activeMaps++;
		}
#if TRANSACTION_LOG_ENABLE_ANONYMOUS_OVERLAY && defined(PLATFORM_POSIX)
		out.overlayBytes += logFile->lastOverlaySize.load(std::memory_order_relaxed);
#endif

		// replay gap: bytes from the flushed position up to the write head, summed
		// across files. A file entirely before the flushed position contributes 0.
		if (seq >= flushedPosition.logSequenceNumber) {
			uint32_t from = (seq == flushedPosition.logSequenceNumber) ? flushedPosition.positionInLogFile : 0;
			uint32_t to = (seq == this->nextLogPosition.logSequenceNumber) ? this->nextLogPosition.positionInLogFile : fileSize;
			if (to > from) {
				out.replayGapBytes += (to - from);
			}
		}

		// purge / retention gauges — mirror the eligibility logic in doPurge().
		// Uses the in-memory fileLastWriteTime (seeded from the on-disk mtime at
		// registration/open and updated on every write) rather than stat()ing
		// each file, so collectStats stays syscall-free while holding
		// dataSetsMutex — important because stats may be polled frequently and
		// writeBatch contends on this mutex.
		auto mtime = logFile->fileLastWriteTime.load(std::memory_order_relaxed);
		if (!hasOldest || mtime < oldestWriteTime) {
			oldestWriteTime = mtime;
			hasOldest = true;
		}
		if (retentionEnabled) {
			auto fileAgeMs = std::chrono::duration_cast<std::chrono::milliseconds>(now - mtime);
			if (fileAgeMs > this->retentionMs) {
				// old enough to purge by retention; only actually purgeable if the
				// whole file lies before the flushed position (see doPurge()).
				// A lazily-registered file reads `size == 0` here (collectStats is
				// syscall-free, so it does not call ensureExtent()), which can
				// count it as purgeable when doPurge() — which does resolve the
				// extent — would retain it. Gauge-only skew; nothing acts on it.
				bool fullyFlushed = !(seq > flushedPosition.logSequenceNumber ||
					(seq == flushedPosition.logSequenceNumber && fileSize > flushedPosition.positionInLogFile));
				if (fullyFlushed) {
					out.purgeableFiles++;
				} else {
					out.retainedUnflushedFiles++;
				}
			}
		}
	}

	if (hasOldest) {
		out.oldestFileAgeMs = static_cast<double>(
			std::chrono::duration_cast<std::chrono::milliseconds>(now - oldestWriteTime).count()
		);
	}
}

void TransactionLogStore::purge(std::function<void(const std::filesystem::path&, uint32_t entryCount)> visitor, const bool all, const uint64_t before, const bool countEntries, const bool suppressAge) {
	auto scanDeadline = std::chrono::steady_clock::now() + purgeScanBudget();
	if (!all) {
		this->scanPurgeCandidates(before, scanDeadline, this->ageRetentionEnabled(suppressAge));
	}
	std::lock_guard<std::mutex> lock(this->writeMutex);
	std::lock_guard<std::mutex> dataSetsLock(this->dataSetsMutex);
	this->doPurge(visitor, all, before, countEntries, scanDeadline, suppressAge);
}

bool TransactionLogStore::isPastRetention(TransactionLogFile& file, uint64_t before, bool byAge) {
	auto mtime = file.getLastWriteTime();
	if (before > 0) {
		auto mtimeMs = std::chrono::duration_cast<std::chrono::milliseconds>(mtime.time_since_epoch()).count();
		if (static_cast<uint64_t>(mtimeMs) < before) {
			return true;
		}
	}
	if (byAge) {
		auto fileAgeMs = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - mtime);
		return fileAgeMs > this->retentionMs;
	}
	return false;
}

TransactionLogStore::MaxKeyResolution TransactionLogStore::resolveMaxKey(
	const std::shared_ptr<TransactionLogFile>& file,
	std::optional<std::chrono::steady_clock::time_point> deadline,
	double& maxKey
) {
	if (file->knownMaxEntryKey(maxKey)) {
		return MaxKeyResolution::Resolved;
	}
	auto isGone = [&file]() {
		std::error_code existsError;
		return !std::filesystem::exists(file->path, existsError) && !existsError;
	};
	bool isCurrent = file->sequenceNumber == this->currentSequenceNumber.load(std::memory_order_relaxed);
	uint32_t extentBefore = file->size.load(std::memory_order_relaxed);
	try {
		// The floor scan proves it saw every durable key; the query index cannot (DESIGN.md, "Purge watermark").
		auto scan = file->scanMaxEntryTimestamp(std::numeric_limits<double>::infinity(), deadline);
		switch (scan.kind) {
			case RecoveryScan::Kind::Clean:
			case RecoveryScan::Kind::TruncateTail:
				maxKey = scan.maxTimestamp;
				if (!isCurrent) {
					file->recordScannedMaxKey(maxKey, 0);
				} else if (extentBefore > 0) {
					file->recordScannedMaxKey(maxKey, extentBefore);
				}
				return MaxKeyResolution::Resolved;
			case RecoveryScan::Kind::MidFileCorruption:
				return MaxKeyResolution::Unknowable;
			case RecoveryScan::Kind::Incomplete:
				return MaxKeyResolution::OutOfTime;
		}
	} catch (const TransactionLogFormatException&) {
		return MaxKeyResolution::Unknowable;
	} catch (...) {
		if (isGone()) {
			return MaxKeyResolution::Unknowable;
		}
		// Shorter than a header (a crash during the header write): it holds no entries.
		std::error_code sizeError;
		auto physicalSize = std::filesystem::file_size(file->path, sizeError);
		if (!sizeError && physicalSize < TRANSACTION_LOG_FILE_HEADER_SIZE) {
			maxKey = 0;
			return MaxKeyResolution::Resolved;
		}
		return MaxKeyResolution::ReadFailed;
	}
	return MaxKeyResolution::ReadFailed;
}

void TransactionLogStore::scanPurgeCandidates(uint64_t before, std::chrono::steady_clock::time_point deadline, bool byAge) {
	if (before == 0 && !byAge) {
		return;
	}
	std::vector<std::shared_ptr<TransactionLogFile>> unscanned;
	auto lastFlushedPosition = this->getLastFlushedPosition();
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		if (this->retentionPins.load(std::memory_order_relaxed) > 0) {
			return;
		}
		uint32_t currentSequence = this->currentSequenceNumber.load(std::memory_order_relaxed);
		for (const auto& [sequenceNumber, logFile] : this->sequenceFiles) {
			if (sequenceNumber > currentSequence || sequenceNumber > lastFlushedPosition.logSequenceNumber) {
				break;
			}
			try {
				if (!this->isPastRetention(*logFile, before, byAge)) {
					break;
				}
			} catch (...) {
				break;
			}
			double maxKey;
			if (!logFile->knownMaxEntryKey(maxKey)) {
				unscanned.push_back(logFile);
			}
		}
	}
	for (const auto& logFile : unscanned) {
		double maxKey;
		auto resolution = this->resolveMaxKey(logFile, deadline, maxKey);
		if (resolution == MaxKeyResolution::OutOfTime || resolution == MaxKeyResolution::ReadFailed) {
			break;
		}
	}
}

bool TransactionLogStore::writePurgeRecord(TransactionLogPurgeRecord& record) {
	TransactionLogPurgeRecord onDisk;
	auto state = readTransactionLogPurgeRecord(this->path, onDisk);
	if (state == TransactionLogPurgeRecordState::Unreadable) {
		return false;
	}
	// A record behind the disk (an unreadable load, or a store built over a directory it did not load)
	// must not land in the slot holding the newer one, nor lower the watermark the disk already holds.
	// This store's own write whose sync failed shows in the page cache but may never reach the disk:
	// its retry rewrites that slot, leaving the last durable one alone, and does not inherit its verdict.
	if (state == TransactionLogPurgeRecordState::Valid && onDisk.generation >= record.generation) {
		bool retry = onDisk.generation == this->failedPurgeRecordGeneration;
		record.generation = retry ? onDisk.generation : onDisk.generation + 1;
		record.watermark = std::max(record.watermark, onDisk.watermark);
		record.throughSequence = std::max(record.throughSequence, onDisk.throughSequence);
		if (!retry) {
			record.known = record.known && onDisk.known;
			record.tracked = record.tracked && onDisk.tracked;
		}
	}
	bool written =
#ifdef ROCKSDB_JS_NATIVE_TESTS
		!(this->failPurgeRecordWriteForTests && this->failPurgeRecordWriteForTests()) &&
#endif
		writeTransactionLogPurgeRecord(this->path, record);
	this->failedPurgeRecordGeneration = written ? 0 : record.generation;
	return written;
}

bool TransactionLogStore::persistPurgeRecord(TransactionLogPurgeRecord& record) {
	bool written = this->writePurgeRecord(record);
	if (written) {
		this->purgeRecordWarningEmitted.store(false, std::memory_order_relaxed);
		return true;
	}
	if (!this->purgeRecordWarningEmitted.exchange(true, std::memory_order_relaxed)) {
		try {
			std::ostringstream msg;
			msg << "Transaction log purge watermark " << (this->displayPath / TRANSACTION_LOG_PURGE_RECORD_NAME).string()
				<< " could not be written; retention keeps the log's files until it can.";
			DEBUG_LOG("%p TransactionLogStore::persistPurgeRecord WARNING: %s\n", this, msg.str().c_str());
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		} catch (...) {
			this->purgeRecordWarningEmitted.store(false, std::memory_order_relaxed);
		}
	}
	return false;
}

void TransactionLogStore::loadPurgeRecord() {
	TransactionLogPurgeRecord record;
	bool otherSlotDamaged = false;
	auto state = readTransactionLogPurgeRecord(this->path, record, &otherSlotDamaged);
	uint32_t currentSequence = this->currentSequenceNumber.load(std::memory_order_relaxed);
	// A store an older release created: its record begins at the oldest surviving segment, and only
	// a caller can vouch for what was deleted before that (setPurgeBaseline()). A read-only open
	// writes no record, so it waits for a writer's before vouching for anything.
	bool legacy = !this->readOnly && state == TransactionLogPurgeRecordState::Absent && !this->discoveryIncomplete;
	if (legacy) {
		auto oldest = this->sequenceFiles.begin();
		record.tracked = true;
		record.throughSequence = (oldest != this->sequenceFiles.end() && oldest->first < currentSequence
										 ? oldest->first
										 : currentSequence) -
			1;
	}
	bool recordTracked = (state == TransactionLogPurgeRecordState::Valid || legacy) && record.tracked &&
		!this->discoveryIncomplete;
	// A purge that chose the current segment recorded it at T and may have stopped before the unlink.
	// Move the writer past it, as for a segment txn.state names, so no key lands in a sequence the
	// record already covers.
	if (recordTracked && currentSequence == record.throughSequence &&
		this->sequenceFiles.contains(currentSequence) && this->nextSequenceNumber == currentSequence + 1) {
		if (!this->readOnly) {
			this->retireCurrentSequenceLocked();
		}
		currentSequence++;
	}
	// Every sequence after the record's and before the writer's next one must still be on disk;
	// one that is missing was deleted without being recorded (an older release's retention). A
	// writer sequence at or below the record's means the sequence space was reused.
	bool accounted = recordTracked && record.throughSequence < currentSequence;
	if (accounted) {
		uint64_t expected = static_cast<uint64_t>(record.throughSequence) + 1;
		for (auto it = this->sequenceFiles.upper_bound(record.throughSequence);
			it != this->sequenceFiles.end() && it->first < currentSequence; ++it) {
			if (it->first != expected) {
				break;
			}
			++expected;
		}
		accounted = expected == currentSequence;
	}

	TransactionLogPurgeRecord loaded = state == TransactionLogPurgeRecordState::Valid || legacy ? record : TransactionLogPurgeRecord{};
	loaded.known = record.known && accounted;
	loaded.tracked = accounted;
	this->purgeRecord = loaded;
	if (this->readOnly) {
		this->purgeHistoryAccountedAtLoad = accounted;
		this->purgeRecordGenerationSeen.store(loaded.generation, std::memory_order_relaxed);
		return;
	}
	// Neither a partial listing nor an unreadable record proves anything, so this open reports unknown
	// without persisting it; a purge it runs still records unknown, since it cannot tell what it missed.
	bool conclusive = !this->discoveryIncomplete && state != TransactionLogPurgeRecordState::Unreadable;
	// A damaged slot is a write that stopped before its sync, so no purge followed it; rewriting it
	// keeps read-only opens, which distrust a damaged slot, from reporting unknown until the next purge.
	if (conclusive && (state != TransactionLogPurgeRecordState::Valid || record.known != loaded.known || record.tracked != loaded.tracked || otherSlotDamaged)) {
		// Recording the verdict lets a read-only open, which cannot see what this open saw, report it.
		loaded.generation++;
		if (this->writePurgeRecord(loaded)) {
			this->purgeRecord = loaded;
		}
	}
}

void TransactionLogStore::initializeNewPurgeRecord() {
	TransactionLogPurgeRecord record;
	record.known = true;
	record.tracked = true;
	record.generation = 1;
	// Best effort: a record that was never written makes a later open report unknown, never too low.
	if (!this->writePurgeRecord(record)) {
		DEBUG_LOG("%p TransactionLogStore::initializeNewPurgeRecord Failed to write %s\n", this, this->path.string().c_str());
	}
	std::lock_guard<std::mutex> lock(this->purgeRecordMutex);
	this->purgeRecord = record;
}

bool TransactionLogStore::invalidatePurgeRecord() {
	// A purge reads the disk generation, writes and publishes under these, so the two cannot interleave.
	std::lock_guard<std::mutex> lock(this->writeMutex);
	std::lock_guard<std::mutex> dataSetsLock(this->dataSetsMutex);
	std::error_code existsError;
	if (!std::filesystem::exists(this->path, existsError) && !existsError) {
		return true;
	}
	TransactionLogPurgeRecord onDisk;
	auto state = readTransactionLogPurgeRecord(this->path, onDisk);
	if (state == TransactionLogPurgeRecordState::Unreadable) {
		return false;
	}
	TransactionLogPurgeRecord record = this->purgeRecordSnapshot();
	record.loseCoverage();
	// A corrupt record already reads as unknown, but an absent one reads as a store that predates the
	// record and can be given a baseline, so it is written too. A valid one is rewritten even when it
	// reads unknown: after a failed sync, a read proves nothing about what is durable.
	if (state != TransactionLogPurgeRecordState::Corrupt) {
		record.generation++;
		if (!this->writePurgeRecord(record)) {
			return false;
		}
	}
	std::lock_guard<std::mutex> recordLock(this->purgeRecordMutex);
	this->purgeRecord = record;
	return true;
}

TransactionLogPurgeRecord TransactionLogStore::purgeRecordSnapshot() {
	if (this->readOnly) {
		TransactionLogPurgeRecord record;
		bool otherSlotDamaged = false;
		if (readTransactionLogPurgeRecord(this->path, record, &otherSlotDamaged) != TransactionLogPurgeRecordState::Valid) {
			return TransactionLogPurgeRecord{};
		}
		uint64_t seen = this->purgeRecordGenerationSeen.load(std::memory_order_relaxed);
		while (record.generation > seen &&
			!this->purgeRecordGenerationSeen.compare_exchange_weak(seen, record.generation, std::memory_order_relaxed)) {
		}
		// A damaged other slot may have held a newer record whose purge already ran, and a writer
		// mid-write looks the same, so both read as unknown.
		bool trusted = this->purgeHistoryAccountedAtLoad && record.generation >= seen && !otherSlotDamaged;
		record.known = record.known && trusted;
		record.tracked = record.tracked && trusted;
		return record;
	}
	std::lock_guard<std::mutex> lock(this->purgeRecordMutex);
	return this->purgeRecord;
}

TransactionLogStore::PurgeWatermark TransactionLogStore::getPurgeWatermark() {
	auto record = this->purgeRecordSnapshot();
	PurgeWatermark watermark;
	watermark.known = record.known;
	watermark.purgedThrough = record.known ? record.watermark : 0;
	return watermark;
}

TransactionLogStore::PurgeWatermark TransactionLogStore::setPurgeBaseline(double baseline) {
	// The locks a purge publishes under, so no deletion lands between the read and the write.
	std::lock_guard<std::mutex> lock(this->writeMutex);
	std::lock_guard<std::mutex> dataSetsLock(this->dataSetsMutex);
	// A close sets this before taking writeMutex, so a store that passed here closes after the write.
	if (this->isClosing.load(std::memory_order_relaxed)) {
		throw rocksdb_js::DBException("Transaction log store is closed");
	}
	TransactionLogPurgeRecord record = this->purgeRecordSnapshot();
	if (!record.known && record.tracked) {
		record.known = true;
		record.watermark = std::max(record.watermark, baseline);
		// Above the disk's generation, so writePurgeRecord() does not AND `known` with the disk's.
		record.generation++;
		// One slot holds the flag and the value, so a torn write leaves the previous, unknown record.
		if (!this->writePurgeRecord(record)) {
			throw rocksdb_js::DBException("Transaction log purge watermark " +
				(this->displayPath / TRANSACTION_LOG_PURGE_RECORD_NAME).string() + " could not be written");
		}
		std::lock_guard<std::mutex> recordLock(this->purgeRecordMutex);
		this->purgeRecord = record;
	}
	PurgeWatermark watermark;
	watermark.known = record.known;
	watermark.purgedThrough = record.known ? record.watermark : 0;
	return watermark;
}

void TransactionLogStore::retireCurrentSequenceLocked() {
	auto it = this->sequenceFiles.find(this->currentSequenceNumber.load(std::memory_order_relaxed));
	if (it != this->sequenceFiles.end()) {
		it->second->downgradeMapToFrozen();
	}
	// Erases only the sentinel; an uncommitted position (possible only when the
	// current file vanished from disk) stays and bounds the watermark below.
	this->positionErase(this->nextLogPosition);
	DEBUG_LOG("%p TransactionLogStore::retireCurrentSequenceLocked Advancing sequence number from %u to %u\n",
		this, this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber);
	this->advanceSequence();
	this->nextLogPosition = { 0, this->currentSequenceNumber.load(std::memory_order_relaxed) };
	this->positionInsert(this->nextLogPosition);
	this->setCommittedHeadLocked(this->fullyCommittedPosition());
}

bool TransactionLogStore::syncFlushedStateForPurge() {
	auto stateFilePath = this->path / "txn.state";
	// Not under flushedStateMutex, which would hold RocksDB's flush callback for
	// both fsyncs. txn.state only moves forward, so whatever this persists is at
	// or past the position the purge decided on.
	if (rocksdb_js::syncFile(stateFilePath) &&
		rocksdb_js::syncDirectory(this->path, /*allowUnsupported=*/false)) {
		this->purgeSyncWarningEmitted.store(false, std::memory_order_relaxed);
		return true;
	}
	// A mount that never supports a directory sync would otherwise warn on every run.
	if (this->purgeSyncWarningEmitted.exchange(true, std::memory_order_relaxed)) {
		return false;
	}
	try {
		std::ostringstream msg;
		msg << "Transaction log flushed-state file " << stateFilePath.string()
			<< " could not be synced; retention keeps the store's last segment until it can.";
		DEBUG_LOG("%p TransactionLogStore::purge WARNING: %s\n", this, msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
	} catch (...) {
		this->purgeSyncWarningEmitted.store(false, std::memory_order_relaxed);
	}
	return false;
}

std::shared_ptr<void> TransactionLogStore::pinRetention(const std::shared_ptr<TransactionLogStore>& store) {
	{
		std::lock_guard<std::mutex> lock(store->dataSetsMutex);
		store->retentionPins.fetch_add(1, std::memory_order_relaxed);
	}
	return std::shared_ptr<void>(nullptr, [store](void*) {
		store->retentionPins.fetch_sub(1, std::memory_order_relaxed);
	});
}

void TransactionLogStore::doPurge(
	std::function<void(const std::filesystem::path&, uint32_t entryCount)> visitor,
	const bool all,
	const uint64_t before,
	const bool countEntries,
	std::optional<std::chrono::steady_clock::time_point> scanDeadline,
	const bool suppressAge
) {
	if (this->sequenceFiles.empty()) {
		return;
	}
	const bool byAge = this->ageRetentionEnabled(suppressAge);
	if (!all && this->retentionPins.load(std::memory_order_relaxed) > 0) {
		return;
	}

	// record that a purge scan ran and when (observability only)
	this->purgeRuns.fetch_add(1, std::memory_order_relaxed);
	auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	)
					 .count();
	this->lastPurgeMs.store(static_cast<double>(nowMs), std::memory_order_relaxed);

	// collect sequence numbers to remove to avoid modifying map during iteration
	std::vector<uint32_t> sequenceNumbersToRemove;
	std::vector<std::pair<uint32_t, std::shared_ptr<TransactionLogFile>>> candidates;
	// Per run, not per process: a directory that stays unwritable stalls retention,
	// and one line ever would leave every later purge silent about it.
	bool removeWarned = false;
	auto lastFlushedPosition = this->getLastFlushedPosition();
	uint32_t planCurrentSequence = this->currentSequenceNumber.load(std::memory_order_relaxed);
	TransactionLogPurgeRecord nextRecord;
	{
		std::lock_guard<std::mutex> recordLock(this->purgeRecordMutex);
		nextRecord = this->purgeRecord;
	}
	auto raiseWatermark = [&nextRecord](double maxKey) {
		if (maxKey > nextRecord.watermark) {
			nextRecord.watermark = maxKey;
		}
	};

	// Choose every file to delete and fold its largest key in before anything is unlinked: the
	// record must cover a file before the file can disappear (DESIGN.md, "Purge watermark").
	for (const auto& entry : this->sequenceFiles) {
		auto& sequenceNumber = entry.first;
		auto& logFile = entry.second;
		bool shouldPurge = all;

		if (!shouldPurge && (before > 0 || byAge)) {
			try {
				shouldPurge = this->isPastRetention(*logFile, before, byAge);
			} catch (const std::filesystem::filesystem_error& e) {
				if (e.code() == std::errc::no_such_file_or_directory) {
					DEBUG_LOG("%p TransactionLogStore::purge Forgetting missing file: %s\n", this, logFile->path.string().c_str());
					double maxKey;
					if (logFile->knownMaxEntryKey(maxKey)) {
						raiseWatermark(maxKey);
					} else {
						nextRecord.loseCoverage();
					}
					sequenceNumbersToRemove.push_back(sequenceNumber);
					continue;
				}
				DEBUG_LOG("%p TransactionLogStore::purge Failed to get last write time for file %s: %s\n", this, logFile->path.string().c_str(), e.what());
				break;
			} catch (const std::exception& e) {
				DEBUG_LOG("%p TransactionLogStore::purge Failed to get last write time for file %s: %s\n", this, logFile->path.string().c_str(), e.what());
				break;
			} catch (...) {
				auto eptr = std::current_exception();
				std::string errorMsg = getExceptionMessage(eptr);
				DEBUG_LOG("%p TransactionLogStore::purge Unknown error getting last write time for file %s: %s\n",
					this, logFile->path.string().c_str(), errorMsg.c_str());
				break;
			}
		}

		if (!shouldPurge) {
			break;
		}

		// only purge files that are entirely before the last flushed position,
		// guaranteeing all their transactions have been committed to RocksDB
		if (sequenceNumber > lastFlushedPosition.logSequenceNumber) {
			if (all) {
				continue;
			}
			break;
		}
		if (sequenceNumber == lastFlushedPosition.logSequenceNumber) {
			// The only comparison here that reads `size`, and the only file whose
			// extent therefore has to be resolved: a lazily-registered segment
			// reads 0, so `0 > positionInLogFile` is false and a file whose tail
			// never reached RocksDB would be deleted as if fully flushed.
			try {
				this->ensureExtent(logFile);
			} catch (const std::exception& e) {
				// Unresolvable extent — refuse to purge rather than delete a
				// segment we cannot prove is flushed.
				DEBUG_LOG("%p TransactionLogStore::purge Failed to resolve extent for file %s: %s\n", this, logFile->path.string().c_str(), e.what());
				if (all) {
					continue;
				}
				break;
			} catch (...) {
				DEBUG_LOG("%p TransactionLogStore::purge Failed to resolve extent for file %s\n", this, logFile->path.string().c_str());
				if (all) {
					continue;
				}
				break;
			}
			if (logFile->size > lastFlushedPosition.positionInLogFile) {
				if (all) {
					continue;
				}
				break;
			}
		}

		if (!all && sequenceNumber == this->sequenceFiles.rbegin()->first &&
			!this->syncFlushedStateForPurge()) {
			break;
		}

		if (!all && sequenceNumber == planCurrentSequence && this->nextSequenceNumber <= sequenceNumber) {
			// the sequence space is exhausted; retiring would wrap below it
			break;
		}

		double maxKey = 0;
		// Destroy ends the history, so once it is unknown there is nothing to read the files for.
		auto resolution = all && !nextRecord.known ? MaxKeyResolution::Unknowable
												   : this->resolveMaxKey(logFile, scanDeadline, maxKey);
		bool deferred = resolution == MaxKeyResolution::OutOfTime || resolution == MaxKeyResolution::ReadFailed;
		if (resolution == MaxKeyResolution::Resolved) {
			raiseWatermark(maxKey);
		} else if (deferred && !all) {
			// Per run, like the unlink warning: a segment that keeps failing stalls retention.
			try {
				std::ostringstream msg;
				msg << "Transaction log segment " << (this->displayPath / logFile->path.filename()).string()
					<< (resolution == MaxKeyResolution::OutOfTime
							   ? " could not be read within ROCKSDB_JS_PURGE_SCAN_MS"
							   : " could not be read")
					<< " to record its largest key before purging it; retention keeps it and the segments after it"
					<< " until a later purge can.";
				DEBUG_LOG("%p TransactionLogStore::purge WARNING: %s\n", this, msg.str().c_str());
				emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
			} catch (...) {
				// reporting is best-effort
			}
			break;
		} else {
			// A segment whose keys cannot be proven still goes, so corruption does not stall
			// retention, but nothing can bound what it held.
			nextRecord.loseCoverage();
		}
		candidates.emplace_back(sequenceNumber, logFile);
	}
	if (candidates.empty() && sequenceNumbersToRemove.empty()) {
		return;
	}

	// The lowest sequence left if every chosen file goes. Survivors at or below it (a failed unlink, or
	// a crash before one) are already covered, so the record never has to be corrected afterwards.
	auto chosen = [&](uint32_t sequenceNumber) {
		return std::binary_search(sequenceNumbersToRemove.begin(), sequenceNumbersToRemove.end(), sequenceNumber) ||
			std::binary_search(candidates.begin(), candidates.end(), std::make_pair(sequenceNumber, std::shared_ptr<TransactionLogFile>()),
				[](const auto& a, const auto& b) { return a.first < b.first; });
	};
	uint32_t lowestRetained = chosen(planCurrentSequence) ? this->nextSequenceNumber : planCurrentSequence;
	for (const auto& entry : this->sequenceFiles) {
		if (!chosen(entry.first)) {
			lowestRetained = std::min(lowestRetained, entry.first);
			break;
		}
	}
	nextRecord.throughSequence = std::max(nextRecord.throughSequence, lowestRetained - 1);
	nextRecord.generation++;
	if (!this->persistPurgeRecord(nextRecord)) {
		return;
	}
	{
		std::lock_guard<std::mutex> recordLock(this->purgeRecordMutex);
		this->purgeRecord = nextRecord;
	}
	// Before any unlink can stop the loop: a current segment the record covers, left writable, would
	// take keys above a watermark that already claims its sequence. The record's sequence, not this
	// run's plan, decides: a retry inherits a failed attempt's.
	if (nextRecord.throughSequence >= this->currentSequenceNumber.load(std::memory_order_relaxed)) {
		this->retireCurrentSequenceLocked();
	}
#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->afterPurgeRecordPersistedForTests) {
		this->afterPurgeRecordPersistedForTests();
	}
#endif

	for (const auto& [sequenceNumber, logFile] : candidates) {
		// count the entries before removing the file (counting is opt-in extra
		// work; the file is gone by the time the visitor runs)
		uint32_t entryCount = (visitor && countEntries) ? logFile->countEntries() : 0;

		if (sequenceNumber == this->currentSequenceNumber.load(std::memory_order_relaxed)) {
			this->retireCurrentSequenceLocked();
		}

		// delete the log file
		uint32_t removedSize = logFile->size.load(std::memory_order_relaxed);
		bool removed =
#ifdef ROCKSDB_JS_NATIVE_TESTS
			!(this->failUnlinkForTests && this->failUnlinkForTests(sequenceNumber)) &&
#endif
			logFile->removeFile();
		if (!removed) {
			// Gone underneath us (another process unlinked it after the scan above):
			// forget it like the scan does, rather than leaving a segment registered
			// that retention would keep tripping over.
			std::error_code existsError;
			if (!std::filesystem::exists(logFile->path, existsError) && !existsError) {
				DEBUG_LOG("%p TransactionLogStore::purge Forgetting file removed underneath us: %s\n", this, logFile->path.string().c_str());
				sequenceNumbersToRemove.push_back(sequenceNumber);
				continue;
			}
			if (!removeWarned) {
				removeWarned = true;
				try {
					std::ostringstream msg;
					msg << "Transaction log segment " << logFile->path.string() << " could not be deleted ("
						<< logFile->getLastRemoveError().message() << "); retention cannot advance past it.";
					DEBUG_LOG("%p TransactionLogStore::purge WARNING: %s\n", this, msg.str().c_str());
					emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
				} catch (...) {
					// reporting is best-effort
				}
			}
			if (all) {
				continue;
			}
			break;
		}
		this->filesPurged.fetch_add(1, std::memory_order_relaxed);
		this->bytesPurged.fetch_add(removedSize, std::memory_order_relaxed);
		if (visitor) {
			visitor(this->displayPath / logFile->path.filename(), entryCount);
		}

		// collect sequence number for removal
		sequenceNumbersToRemove.push_back(sequenceNumber);
	}

	// remove sequence files from the map
	for (uint32_t sequenceNumber : sequenceNumbersToRemove) {
		if (sequenceNumber == this->currentSequenceNumber.load(std::memory_order_relaxed)) {
			// a current segment that was already missing from disk
			this->retireCurrentSequenceLocked();
		}
		this->sequenceFiles.erase(sequenceNumber);
		segmentRemovals.fetch_add(1, std::memory_order_relaxed);
	}

	// A watermark seeded from txn.state at load can sit in a segment just purged.
	// Nothing lies between that segment's end and the next sequence, so move it
	// there; an uncommitted read starts its walk at the watermark's sequence.
	uint32_t watermarkSequence = this->lastCommittedPosition->logSequenceNumber;
	uint32_t currentSequence = this->currentSequenceNumber.load(std::memory_order_relaxed);
	if (!sequenceNumbersToRemove.empty() && watermarkSequence < currentSequence &&
		this->sequenceFiles.find(watermarkSequence) == this->sequenceFiles.end()) {
		auto next = this->sequenceFiles.upper_bound(watermarkSequence);
		*this->lastCommittedPosition = { 0, next != this->sequenceFiles.end() ? next->first : currentSequence };
	}
	// Also when the head stays: the segment the last committed transaction starts in may be gone.
	this->publishLastCommittedLocked();

	// If all log files have been removed, clean up what is left but the record (only after removing
	// at least one file). The store can survive this destroy while a transaction is still bound, and
	// an absent record would read as a store that predates it. The registry removes the directory
	// when this destroy also closes the store; a store that survives keeps its unknown record until
	// a later destroy.
	if (all && this->sequenceFiles.empty() && !sequenceNumbersToRemove.empty()) {
		// The live store can survive this destroy when a transaction is still
		// bound. Invalidate both the correlation ring and callbacks that already
		// selected a position from it, or an unrelated later RocksDB flush can
		// recreate txn.state with a stale high sequence and make restarted
		// retention delete an unflushed replacement segment.
		this->flushedStateGeneration.fetch_add(1, std::memory_order_relaxed);
		for (auto& sequencePosition : this->recentlyCommittedSequencePositions) {
			sequencePosition.position = { 0, 0 };
			sequencePosition.rocksSequenceNumber = 0x7FFFFFFFFFFFFFFF;
		}
		this->nextSequencePositionsCount = 0;
		{
			std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);
			if (this->flushedStateFile.is_open()) {
				this->flushedStateFile.close();
			}
			this->flushedStateFile.clear();
			this->lastWrittenFlushedPosition = { 0, 0 };
			this->flushedStateWarningEmitted.store(false, std::memory_order_relaxed);
		}
		try {
			if (std::filesystem::exists(this->path)) {
				DEBUG_LOG("%p TransactionLogStore::purge Removing log store directory: %s\n", this, this->path.string().c_str());
				removeTransactionLogStoreDirectory(this->path, /*keepRecord=*/true);
				DEBUG_LOG("%p TransactionLogStore::purge Removed log store directory: %s\n", this, this->path.string().c_str());
			}
		} catch (const std::filesystem::filesystem_error& e) {
			DEBUG_LOG("%p TransactionLogStore::purge Failed to remove log store directory %s: %s\n", this, this->path.string().c_str(), e.what());
		} catch (...) {
			auto eptr = std::current_exception();
			std::string errorMsg = getExceptionMessage(eptr);
			DEBUG_LOG("%p TransactionLogStore::purge Unknown error removing log store directory %s: %s\n",
				this, this->path.string().c_str(), errorMsg.c_str());
		}
	}
}

bool TransactionLogStore::registerLogFile(const std::filesystem::path& path, const uint32_t sequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);

	// Before any marker read or file construction: a duplicate carrying a corrupt
	// marker would otherwise throw the fatal boundary exception instead of being
	// reported as a segment discovery could not place.
	if (this->sequenceFiles.count(sequenceNumber)) {
		DEBUG_LOG("%p TransactionLogStore::registerLogFile Sequence %u already registered, ignoring %s\n",
			this, sequenceNumber, path.string().c_str());
		return false;
	}

	uint32_t retiredBoundary = readTransactionLogAppendBoundaryMarker(path);
	auto logFile = std::make_shared<TransactionLogFile>(
		path, sequenceNumber, retiredBoundary > 0
	);
	logFile->readOnly = this->readOnly;
	if (retiredBoundary > 0) {
		logFile->retiredAppendBoundary.store(retiredBoundary, std::memory_order_relaxed);
		logFile->appendBoundaryLost.store(true, std::memory_order_relaxed);
		// Validate the header and seed the authoritative logical extent now. This
		// file must remain frozen even when it is the highest discovered sequence.
		try {
			logFile->open(this->latestTimestamp);
		} catch (const std::exception& e) {
			throw TransactionLogAppendBoundaryException(
				"Failed to open retired transaction log segment " + path.string() + ": " + e.what()
			);
		}
		logFile->close();
	}
	this->sequenceFiles[sequenceNumber] = logFile;

	// Seed the in-memory last-write time from the on-disk mtime so the
	// retention gauges in collectStats() are correct for files that are
	// registered at startup discovery but never opened this session. This is
	// a one-time stat() at registration; collectStats() itself is syscall-free.
	try {
		logFile->fileLastWriteTime.store(
			convertFileTimeToSystemTime(std::filesystem::last_write_time(path)),
			std::memory_order_relaxed
		);
	} catch (...) {
		// file missing or racing a concurrent remove; keep the constructor's
		// "now" seed
	}

	if (retiredBoundary == 0 &&
		sequenceNumber >= this->currentSequenceNumber.load(std::memory_order_relaxed)) {
		// Record the candidate only; load() opens and marker-enables whichever file
		// is still current once the whole directory has been scanned.
		this->currentSequenceNumber.store(sequenceNumber, std::memory_order_relaxed);
		this->nextLogPosition = { 0, sequenceNumber };
	} else if (retiredBoundary > 0 &&
		sequenceNumber >= this->currentSequenceNumber.load(std::memory_order_relaxed)) {
		uint32_t nextWritableSequence = sequenceNumber + 1;
		this->currentSequenceNumber.store(nextWritableSequence, std::memory_order_relaxed);
		this->nextLogPosition = { 0, nextWritableSequence };
	}

	// update next sequence number to be one higher than the highest existing
	uint32_t sequenceAfterFile = sequenceNumber + (retiredBoundary > 0 ? 2 : 1);
	if (sequenceAfterFile > this->nextSequenceNumber) {
		this->nextSequenceNumber = sequenceAfterFile;
	}

	DEBUG_LOG("%p TransactionLogStore::registerLogFile Added log file: %s (seq=%u)\n",
		this, path.string().c_str(), sequenceNumber);
	return true;
}

void TransactionLogStore::writeBatch(
	TransactionLogEntryBatch& batch, LogPosition& logPosition, LogPosition* firstEntry, bool cancellable
) {
	if (firstEntry) {
		*firstEntry = LogPosition(0, 0);
	}
	std::lock_guard<std::mutex> lock(this->writeMutex);

	if (this->isClosing.load(std::memory_order_relaxed)) {
		throw rocksdb_js::DBException("Transaction log store is closed");
	}

	if (this->cancellationUnresolved.load(std::memory_order_acquire) && !this->retryFailedCancellations()) {
		throw rocksdb_js::DBException("Transaction log store \"" + this->name +
			"\" refuses appends until an aborted batch it could not mark is resolved");
	}

	DEBUG_LOG("%p TransactionLogStore::writeBatch Adding batch with %zu entries to store \"%s\" (current=%u, next=%u, timestamp=%llu)\n",
		this, batch.entries.size(), this->name.c_str(), this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, batch.timestamp);

	{
		std::lock_guard<std::mutex> logPositionLock(this->dataSetsMutex);
		if (cancellable && this->cancellablePositions.size() == this->cancellablePositions.capacity()) {
			// reserved before anything is written, so recording the position below cannot fail
			this->cancellablePositions.reserve(std::max<size_t>(8, this->cancellablePositions.capacity() * 2));
		}
		// Inserted before the caller is given it: a key the caller holds but the set lacks would be
		// handed to the next append too.
		const LogPosition key = this->nextLogPosition;
		this->positionInsert(key);
		logPosition = key;
	}

	if (batch.timestamp > this->latestTimestamp) {
		DEBUG_LOG("%p TransactionLogStore::writeBatch Setting latest timestamp to batch timestamp: %f > %f\n", this, batch.timestamp, this->latestTimestamp);
		this->latestTimestamp = batch.timestamp;
	}

	bool rotatedAfterOpenFailure = false;
	LogPosition batchStart = { 0, 0 };
	try {
		// write entries across multiple log files until all are written
		while (!batch.isComplete()) {
			std::shared_ptr<TransactionLogFile> logFile = nullptr;

			// get the current log file and rotate if needed
			while (logFile == nullptr) {
				logFile = this->getLogFile(this->currentSequenceNumber.load(std::memory_order_relaxed));

				// we found a log file, check if it's already at max size
				if (logFile->size < this->maxFileSize) {
					break;
				}

				DEBUG_LOG("%p TransactionLogStore::writeBatch Advancing sequence number from %u to %u for store \"%s\" (logFile=%p, maxIndexSize=%u)\n",
					this, this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, this->name.c_str(), static_cast<void*>(logFile.get()), this->maxFileSize);
				this->rotateToNextSequence(logFile);
				logFile = nullptr;
			}

			if (!logPosition.fullPosition) {
				std::lock_guard<std::mutex> lock(this->dataSetsMutex);
				this->positionErase(logPosition);
				logPosition = this->nextLogPosition;
				this->positionInsert(logPosition);
			}

			// if the file is older than the retention threshold, rotate to the next file
			if (this->maxAgeThreshold > 0) {
				auto thresholdDuration = transactionLogRotationInterval(this->retentionMs, this->maxAgeThreshold);
				auto now = std::chrono::system_clock::now();
				auto fileAgeMs = std::chrono::duration_cast<std::chrono::milliseconds>(now - logFile->fileLastWriteTime.load(std::memory_order_relaxed));
				DEBUG_LOG("%p TransactionLogStore::writeBatch Max age threshold:  %f\n", this, this->maxAgeThreshold);
				DEBUG_LOG("%p TransactionLogStore::writeBatch File age:           %lld ms (threshold %lld ms)\n",
					this, fileAgeMs.count(), thresholdDuration.count());
				// An interval of zero (retention off, a threshold of 1, a retention of a few
				// milliseconds) is one a fresh segment already meets: rotating by it never writes.
				if (thresholdDuration.count() > 0 && fileAgeMs >= thresholdDuration) {
					DEBUG_LOG("%p TransactionLogStore::writeBatch Log file is older than threshold (%lld ms >= %lld ms), advancing from %u to %u for store \"%s\"\n",
						this, fileAgeMs.count(), thresholdDuration.count(), this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, this->name.c_str());
					this->rotateToNextSequence(logFile);
					continue;
				}
			}

			uint32_t sizeBefore = logFile->size;

			DEBUG_LOG("%p TransactionLogStore::writeBatch Writing to log file for store \"%s\" (seq=%u, size=%u, maxIndexSize=%u)\n",
				this, this->name.c_str(), logFile->sequenceNumber, logFile->size.load(std::memory_order_relaxed), this->maxFileSize);

			// write as much as possible to this file
			try {
				uint32_t appendedAt = logFile->writeEntries(batch, this->maxFileSize, this->latestTimestamp);
				if (appendedAt > 0 && batchStart.logSequenceNumber == 0) {
					batchStart = LogPosition(appendedAt, logFile->sequenceNumber);
					if (firstEntry) {
						*firstEntry = batchStart;
					}
				}
			} catch (const TransactionLogOpenException& e) {
				DEBUG_LOG("%p TransactionLogStore::writeBatch Failed to open transaction log file: %s\n", this, e.what());
				this->writeFailures.fetch_add(1, std::memory_order_relaxed);
				if (rotatedAfterOpenFailure) {
					throw DBException(e.what());
				}
				rotatedAfterOpenFailure = true;
				this->rotateToNextSequence(logFile);
				continue;
			} catch (...) {
				this->writeFailures.fetch_add(1, std::memory_order_relaxed);
				this->unsyncedAppends.store(true, std::memory_order_release);
				if (logFile->appendBoundaryLost.load(std::memory_order_relaxed)) {
					// Persist the logical boundary before the sequence becomes visible as
					// rotated. A restart can then ignore every orphaned physical byte.
					logFile->persistAppendBoundaryRetirement();
					this->rotateToNextSequence(logFile);
				}
				throw;
			}
			logFile->fileLastWriteTime.store(std::chrono::system_clock::now(), std::memory_order_relaxed);
			if (!this->unsyncedAppends.load(std::memory_order_acquire)) {
				this->unsyncedAppends.store(true, std::memory_order_release);
			}

			DEBUG_LOG("%p TransactionLogStore::writeBatch Wrote to log file for store \"%s\" (seq=%u, new size=%u)\n",
				this, this->name.c_str(), logFile->sequenceNumber, logFile->size.load(std::memory_order_relaxed));

			// if no progress was made, rotate to the next file to avoid infinite loop
			if (logFile->size == sizeBefore) {
				DEBUG_LOG("%p TransactionLogStore::writeBatch No progress made (size unchanged), advancing from %u to %u for store \"%s\"\n", this, this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, this->name.c_str());
				this->rotateToNextSequence(logFile);
			} else if (logFile->size >= this->maxFileSize) {
				// we've reached or exceeded the max size, rotate to the next file
				DEBUG_LOG("%p TransactionLogStore::writeBatch Log file reached max size, advancing from %u to %u for store \"%s\"\n", this, this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, this->name.c_str());
				this->rotateToNextSequence(logFile);
			} else if (!batch.isComplete()) {
				// we've written some entries, but the batch is not complete, rotate to the next file
				DEBUG_LOG("%p TransactionLogStore::writeBatch Batch is not complete, advancing from %u to %u for store \"%s\"\n", this, this->currentSequenceNumber.load(std::memory_order_relaxed), this->nextSequenceNumber, this->name.c_str());
				this->rotateToNextSequence(logFile);
			}

			{
				std::lock_guard<std::mutex> lock(this->dataSetsMutex);
				// rotateToNextSequence() already reset the next position to the new
				// segment. Preserve that boundary; only advance within this file when
				// it is still current.
				if (this->currentSequenceNumber.load(std::memory_order_relaxed) == logFile->sequenceNumber) {
					this->nextLogPosition = { logFile->size, logFile->sequenceNumber };
				}
			}
		}
	} catch (...) {
		if (batchStart.logSequenceNumber == 0) {
			// Nothing of this batch is in the log, and the next append can be handed the same tail
			// position as its key: give the key up, or this transaction's close would release that
			// append's batch. A head below the key stays where it is: nothing was added for it to
			// pass, and after a reopen it can be below a kept unclosed prefix that only a commit may
			// pass. A head at the key follows the tail, which a failed partial append rotated to the
			// next segment; nothing else would move it on an idle log.
			std::lock_guard<std::mutex> lock(this->dataSetsMutex);
			const bool headAtKey = this->lastCommittedPosition->logSequenceNumber != 0 &&
				!(*this->lastCommittedPosition < logPosition) && !(logPosition < *this->lastCommittedPosition);
			this->positionErase(logPosition, /*readable=*/false);
			this->positionInsert(this->nextLogPosition);
			if (headAtKey) {
				*this->lastCommittedPosition = this->fullyCommittedPosition();
			}
			this->publishLastCommittedLocked();
			if (this->positionReleaseWaiters.load(std::memory_order_relaxed) > 0) {
				this->positionReleased.notify_all();
			}
			logPosition = LogPosition(0, 0);
		}
		throw;
	}

	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		if (cancellable) {
			this->cancellablePositions.push_back(logPosition);
		}
		if (!this->uncommittedTransactionPositions.empty()) {
			auto& last = this->uncommittedTransactionPositions.back();
			if (!(last.position < logPosition) && !(logPosition < last.position)) {
				last.batch = { batchStart, batch.timestamp };
			}
		}
		this->positionInsert(this->nextLogPosition);
	}

	// Now that nextLogPosition has been advanced past logPosition, it is safe to
	// drop the pending count so that purgeTransactionLogs() can see this
	// transaction as tracked by uncommittedTransactionPositions instead.
	this->pendingTransactionCount--;

	// record lifetime write counters (observability only)
	uint64_t batchBytes = 0;
	for (const auto& entry : batch.entries) {
		batchBytes += entry->size;
	}
	this->transactionsWritten.fetch_add(1, std::memory_order_relaxed);
	this->entriesWritten.fetch_add(batch.entries.size(), std::memory_order_relaxed);
	this->bytesWritten.fetch_add(batchBytes, std::memory_order_relaxed);

	DEBUG_LOG("%p TransactionLogStore::writeBatch Completed writing all entries\n", this);
}

void TransactionLogStore::commitFinished(const LogPosition position, const std::function<rocksdb::SequenceNumber()>& latestSequenceNumber) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	// This written transaction entry is no longer uncommitted, so we can remove it
	this->positionErase(position);
	if (!this->cancellablePositions.empty()) {
		this->eraseCancellable(position);
	}
	if (this->positionReleaseWaiters.load(std::memory_order_relaxed) > 0) {
		this->positionReleased.notify_all();
	}
	// we now find the beginning of the earliest uncommitted transaction to mark the end of continuously fully committed transactions
	// If there are no uncommitted transactions, everything up to nextLogPosition is fully committed
	LogPosition fullyCommittedPosition = this->fullyCommittedPosition();
	// update the current position handle with latest fully committed position
	this->setCommittedHeadLocked(fullyCommittedPosition);
	// now setup a sequence position that matches a rocksdb sequence number to our log position
	SequencePosition sequencePosition = { latestSequenceNumber(), fullyCommittedPosition };
	// Now we record this in our array of sequence number + position combinations. However, we don't want to keep a huge
	// array so we keep an array where each n position represents an n^2 frequencies of correlations. We are not keeping
	// an exact map of every pairing, and we don't need to. We don't need to know the exact rocks sequence number, we just
	// need a sequence number that is not greater than the point of the flush. But we want to record enough that we
	// won't lose more than half of what has to be replayed since the last flush.
	unsigned int count = this->nextSequencePositionsCount++;
	int index = 0;
	// iterate through the array breaking once at the first set bit, but don't iterate past the end of the array (hence -1)
	for (; index < RECENTLY_COMMITTED_POSITIONS_SIZE - 1; index++) {
		if ((count >> index) & 1) break; // will break 50% of the time at each iteration
	}
	// record in the array
	this->recentlyCommittedSequencePositions[index] = sequencePosition;
}

void TransactionLogStore::commitAborted(const LogPosition position, bool marked) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	this->positionErase(position, !marked);
	if (!this->cancellablePositions.empty()) {
		this->eraseCancellable(position);
	}
	if (this->positionReleaseWaiters.load(std::memory_order_relaxed) > 0) {
		this->positionReleased.notify_all();
	}
	this->setCommittedHeadLocked(this->fullyCommittedPosition());
}

void TransactionLogStore::markAndSync(LogPosition firstEntry, double timestamp) {
	std::shared_ptr<TransactionLogFile> logFile;
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		auto it = this->sequenceFiles.find(firstEntry.logSequenceNumber);
		if (it != this->sequenceFiles.end()) {
			logFile = it->second;
		}
	}
	if (!logFile) {
		throw DBException("Transaction log segment " + std::to_string(firstEntry.logSequenceNumber) +
			" of an aborted batch is no longer registered");
	}
	uint64_t generation = logFile->markEntryAborted(firstEntry.positionInLogFile, timestamp);
	try {
		logFile->syncThrough(generation);
	} catch (const std::exception& e) {
		// The kernel reports a writeback error once: this sync may have taken the report for appended
		// pages too, so the flushed state must stop advancing as if databaseFlushBegin() had seen it.
		this->noteLogSyncFailure(logFile->sequenceNumber, e.what());
		throw;
	}
}

bool TransactionLogStore::cancelBatch(LogPosition firstEntry, double timestamp, LogPosition position) noexcept {
	std::string failure;
	try {
		this->markAndSync(firstEntry, timestamp);
		this->abortsMarked.fetch_add(1, std::memory_order_relaxed);
		this->commitAborted(position, /*marked=*/true);
		return true;
	} catch (const std::exception& e) {
		try {
			failure = e.what();
		} catch (...) {
		}
	} catch (...) {
	}
	this->abortMarkFailures.fetch_add(1, std::memory_order_relaxed);
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		try {
			this->failedCancellations.push_back({ firstEntry, timestamp, position });
		} catch (...) {
			// Without a record nothing can retry it, so the store refuses appends for good.
			this->cancellationRecordLost = true;
		}
		this->cancellationUnresolved.store(true, std::memory_order_release);
	}
	if (GlobalEvents::hasListeners()) {
		try {
			std::ostringstream msg;
			msg << "Transaction log store " << this->displayPath.string() << " could not mark an aborted batch at "
				<< firstEntry.logSequenceNumber << ":" << firstEntry.positionInLogFile << " ("
				<< (failure.empty() ? "unknown error" : failure) << "). It stays unresolved, and the store refuses"
				<< " appends, until a retry on the next append, database flush or close succeeds.";
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		} catch (...) {
		}
	}
	return false;
}

bool TransactionLogStore::retryFailedCancellations() noexcept {
	std::vector<FailedCancellation> pending;
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		try {
			pending = this->failedCancellations;
		} catch (...) {
			return false;
		}
	}
	for (const auto& cancellation : pending) {
		try {
			this->markAndSync(cancellation.firstEntry, cancellation.timestamp);
		} catch (...) {
			this->abortMarkFailures.fetch_add(1, std::memory_order_relaxed);
			continue;
		}
		bool claimed = false;
		{
			std::lock_guard<std::mutex> lock(this->dataSetsMutex);
			for (auto it = this->failedCancellations.begin(); it != this->failedCancellations.end(); ++it) {
				if (it->position.logSequenceNumber == cancellation.position.logSequenceNumber &&
					it->position.positionInLogFile == cancellation.position.positionInLogFile) {
					this->failedCancellations.erase(it);
					claimed = true;
					break;
				}
			}
		}
		if (claimed) {
			this->abortsMarked.fetch_add(1, std::memory_order_relaxed);
			this->commitAborted(cancellation.position, /*marked=*/true);
		}
	}
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	bool resolved = this->failedCancellations.empty() && !this->cancellationRecordLost;
	this->cancellationUnresolved.store(!resolved, std::memory_order_release);
	return resolved;
}

bool TransactionLogStore::isFailedCancellation(LogPosition position) {
	std::lock_guard<std::mutex> lock(this->dataSetsMutex);
	if (this->cancellationRecordLost) {
		return true;
	}
	for (const auto& cancellation : this->failedCancellations) {
		if (cancellation.position.logSequenceNumber == position.logSequenceNumber &&
			cancellation.position.positionInLogFile == position.positionInLogFile) {
			return true;
		}
	}
	return false;
}

void TransactionLogStore::eraseCancellable(LogPosition position) {
	for (auto it = this->cancellablePositions.begin(); it != this->cancellablePositions.end(); ++it) {
		if (it->positionInLogFile == position.positionInLogFile && it->logSequenceNumber == position.logSequenceNumber) {
			*it = this->cancellablePositions.back();
			this->cancellablePositions.pop_back();
			return;
		}
	}
}

void TransactionLogStore::waitForResolution(
	std::unique_lock<std::mutex>& lock, const std::vector<LogPosition>& unresolved, const std::function<bool()>& abandon
) {
	if (unresolved.empty()) {
		return;
	}
	auto stillUnresolved = [&]() {
		for (const auto& position : unresolved) {
			for (const auto& pending : this->cancellablePositions) {
				if (pending.positionInLogFile == position.positionInLogFile &&
					pending.logSequenceNumber == position.logSequenceNumber) {
					return true;
				}
			}
		}
		return false;
	};
	auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(backupUnresolvedWaitMs());
	this->positionReleaseWaiters.fetch_add(1, std::memory_order_relaxed);
	struct WaiterRelease {
		std::atomic<uint32_t>& waiters;
		~WaiterRelease() { this->waiters.fetch_sub(1, std::memory_order_relaxed); }
	} release{ this->positionReleaseWaiters };
	// Polled: a database closing under this backup must not wait out the bound, since closing the
	// transactions that would resolve these batches comes after the backup's operation drains.
	while (stillUnresolved()) {
		if (abandon && abandon()) {
			throw DBException("The database closed while a transaction-log backup waited for unresolved batches");
		}
		if (std::chrono::steady_clock::now() >= deadline) {
			throw DBException("Transaction log store \"" + this->name + "\" still has a batch that has neither committed nor "
																		"been aborted after " +
				std::to_string(backupUnresolvedWaitMs()) + " ms; the backup is refused rather than "
														   "capture a batch a restore could replay");
		}
		this->positionReleased.wait_for(lock, std::chrono::milliseconds(50));
	}
}

bool operator>(const LogPosition a, const LogPosition b) {
	// as noted in the header, 64-bit comparison on little-endian machines seems like it would be an optimization
	return a.logSequenceNumber == b.logSequenceNumber ? a.positionInLogFile > b.positionInLogFile : a.logSequenceNumber > b.logSequenceNumber;
};

/**
 * This method is called when a database flush begins, and it prepares the transaction log store for the flush.
 * It ensures that all log files are flushed to disk before the database flush operation continues.
 * This maintains the consistency that all entries in the database are guaranteed to have a corresponding entry in the
 * log file (until it expires), even after crash.
 */
void TransactionLogStore::databaseFlushBegin(rocksdb::SequenceNumber rocksSequenceNumber) {
	if (this->isClosing.load(std::memory_order_relaxed)) {
		return;
	}

	if (this->cancellationUnresolved.load(std::memory_order_acquire)) {
		this->retryFailedCancellations();
	}

	this->syncSegments(/*onlyIfAppended=*/false);
}

std::string TransactionLogStore::syncSegments(bool onlyIfAppended) {
	std::lock_guard<std::mutex> walkLock(this->syncWalkMutex);
	// Taken before the sync: an append that lands during it sets the flag again for the next walk.
	if (!this->unsyncedAppends.exchange(false, std::memory_order_acq_rel) && onlyIfAppended) {
		return {};
	}

	// A walk that throws anywhere below has not synced everything it took the flag for, so the
	// next one must not find the flag clear.
	struct RestoreOnThrow final {
		std::atomic<bool>& unsyncedAppends;
		int exceptions = std::uncaught_exceptions();
		~RestoreOnThrow() {
			if (std::uncaught_exceptions() > this->exceptions) {
				this->unsyncedAppends.store(true, std::memory_order_release);
			}
		}
	} restoreOnThrow{ this->unsyncedAppends };

	std::vector<std::shared_ptr<TransactionLogFile>> logFilesToFlush;
#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->beforeSyncWalkSnapshotForTests) {
		this->beforeSyncWalkSnapshotForTests();
	}
#endif
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		// Copy the sequence files to a vector so we can release the lock
		logFilesToFlush.reserve(this->sequenceFiles.size());
		for (const auto& [sequenceNumber, logFile] : this->sequenceFiles) {
			logFilesToFlush.push_back(logFile);
		}
	}
#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->afterSyncWalkSnapshotForTests) {
		this->afterSyncWalkSnapshotForTests();
	}
#endif

	// A purge unlinks a segment and forgets it under this mutex. One it removed since the snapshot
	// has nothing left to sync, and its failed reopen is not a failed sync.
	auto stillRegistered = [this](const std::shared_ptr<TransactionLogFile>& logFile) {
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		auto registered = this->sequenceFiles.find(logFile->sequenceNumber);
		return registered != this->sequenceFiles.end() && registered->second == logFile;
	};
	auto syncFailed = [&](const std::shared_ptr<TransactionLogFile>& logFile, const char* detail) {
		if (stillRegistered(logFile)) {
			this->unsyncedAppends.store(true, std::memory_order_release);
			this->noteLogSyncFailure(logFile->sequenceNumber, detail);
		}
	};
	// No sync ran for what could not be opened, so no error report was consumed and the next walk
	// can still prove it durable. Latching would stop retention until reopen over a passing EMFILE.
	std::string unopened;
	// Flush all log files to ensure data is synced to disk (without holding the lock)
	for (const auto& logFile : logFilesToFlush) {
		try {
			logFile->flush();
		} catch (const TransactionLogSyncNotAttempted& e) {
			if (stillRegistered(logFile)) {
				this->unsyncedAppends.store(true, std::memory_order_release);
				unopened = e.what();
			}
		} catch (const std::exception& e) {
			DEBUG_LOG("%p TransactionLogStore::syncSegments ERROR: Failed to flush log file %u: %s\n",
				this, logFile->sequenceNumber, e.what());
			syncFailed(logFile, e.what());
		} catch (...) {
			syncFailed(logFile, "unknown error");
		}
	}

	if (this->readOnly || logFilesToFlush.empty() || logFilesToFlush.back()->sequenceNumber <= this->directorySyncedThrough) {
		return unopened;
	}
	// A segment is registered before its first write creates the file, and a directory synced in
	// between does not hold the name yet.
	uint32_t named = 0;
	bool probed = true;
	for (auto logFile = logFilesToFlush.rbegin(); logFile != logFilesToFlush.rend(); ++logFile) {
		std::error_code probeError;
		auto type = std::filesystem::status((*logFile)->path, probeError).type();
		if (type == std::filesystem::file_type::not_found) {
			continue;
		}
		named = (*logFile)->sequenceNumber;
		// A file that cannot be told present from absent may be one whose name is not durable.
		probed = type != std::filesystem::file_type::none && type != std::filesystem::file_type::unknown;
		break;
	}
	if (named <= this->directorySyncedThrough) {
		return unopened;
	}
	int openErrno = 0;
	bool synced = probed && rocksdb_js::syncDirectory(this->path, /*allowUnsupported=*/true, &openErrno);
	if (synced && !this->parentDirectorySynced) {
		// A directory created by a release that did not sync its name, or by a process killed
		// before it did. The same for the log root's own name, except that a root this process
		// did not create may sit in a directory it may not open, which is not a failed sync.
		const auto root = this->path.parent_path();
		synced = rocksdb_js::syncDirectory(root, /*allowUnsupported=*/true, &openErrno);
		if (synced && !root.parent_path().empty() && root.parent_path() != root) {
			synced = rocksdb_js::syncDirectory(root.parent_path(), /*allowUnsupported=*/true, &openErrno) ||
				openErrno == EACCES || openErrno == EPERM;
		}
		this->parentDirectorySynced = synced;
	}
	if (synced) {
		this->directorySyncedThrough = named;
#ifdef ROCKSDB_JS_NATIVE_TESTS
		this->directorySyncsForTests++;
#endif
		return unopened;
	}
	// A directory a destroy removed meanwhile has no entries left to make durable.
	std::error_code statusError;
	if (std::filesystem::status(this->path, statusError).type() == std::filesystem::file_type::not_found) {
		return unopened;
	}
	this->unsyncedAppends.store(true, std::memory_order_release);
	if (openErrno != 0) {
		return "a log directory could not be opened to sync it: " + std::generic_category().message(openErrno);
	}
	// Anything else, a status that cannot be read included, is a failed sync.
	this->noteLogSyncFailure(named, "its directory could not be synced");
	return unopened;
}

void TransactionLogStore::noteLogSyncFailure(uint32_t sequenceNumber, const char* detail) noexcept {
	if (this->logSyncFailed.exchange(true, std::memory_order_acq_rel) || !GlobalEvents::hasListeners()) {
		return;
	}
	try {
		std::ostringstream msg;
		msg << "Transaction log segment " << (this->displayPath / (std::to_string(sequenceNumber) + ".txnlog")).string()
			<< " could not be synced before a database flush (" << detail << "). Its flushed state ("
			<< (this->displayPath / "txn.state").string() << ") stops advancing while this log store stays open,"
			<< " so a restart replays from the last position known to be durable and retention cannot purge"
			<< " past it meanwhile.";
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
	} catch (...) {
	}
}

/**
 * Called when a database OnFlushComplete event takes place and this will record the last position in the log file that
 * has transactions that are fully flushed to disk in the RocksDB database and consequently do not need to be replayed
 * after restart or crash
 */
void TransactionLogStore::databaseFlushed(rocksdb::SequenceNumber rocksSequenceNumber) {
	// Runs on RocksDB's flush thread, where an escaping exception ends the process.
	try {
		this->recordFlushedPosition(rocksSequenceNumber, /*quietWhenCurrent=*/false);
	} catch (const std::exception& e) {
		this->warnFlushedStateFailure("could not be updated", e.what());
	} catch (...) {
		this->warnFlushedStateFailure("could not be updated", "unknown error");
	}
}

void TransactionLogStore::explicitFlushCompleted(rocksdb::SequenceNumber rocksSequenceNumber) {
	try {
		this->recordFlushedPosition(rocksSequenceNumber, /*quietWhenCurrent=*/true);
	} catch (const std::exception& e) {
		this->warnFlushedStateFailure("could not be updated", e.what());
	} catch (...) {
		this->warnFlushedStateFailure("could not be updated", "unknown error");
	}
}

void TransactionLogStore::recordFlushedPosition(rocksdb::SequenceNumber rocksSequenceNumber, bool quietWhenCurrent) {
	if (this->isClosing.load(std::memory_order_relaxed)) {
		return;
	}
	if (this->logSyncFailed.load(std::memory_order_acquire)) {
		// The position stays frozen, but entries appended since are still worth syncing.
		this->syncSegments(/*onlyIfAppended=*/true);
		return;
	}

	LogPosition latestSequencePosition = { 0, 0 };
	uint64_t observedGeneration;
	{
		std::lock_guard<std::mutex> lock(this->dataSetsMutex);
		observedGeneration = this->flushedStateGeneration.load(std::memory_order_relaxed);
		// the latest sequence number that has been flushed according to this flush update
		for (int i = 0; i < RECENTLY_COMMITTED_POSITIONS_SIZE; i++) {
			SequencePosition sequencePosition = this->recentlyCommittedSequencePositions[i];
			if (sequencePosition.rocksSequenceNumber <= rocksSequenceNumber && sequencePosition.position > latestSequencePosition) {
				latestSequencePosition = sequencePosition.position;
			}
		}
	}

	bool current = false;
	if (quietWhenCurrent) {
		std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);
		current = !(this->lastWrittenFlushedPosition < latestSequencePosition);
	}

	// The position was chosen first, so every byte before it was appended before this sync. An entry
	// appended after an earlier sync can share the flush's sequence (a commit with no store write
	// takes none of its own) and would otherwise be recorded as flushed while a crash could lose it.
	// With nothing appended this only waits for a walk another thread has in progress, so a flush
	// never returns ahead of the sync that covers an entry committed before it.
	std::string unopened = this->syncSegments(/*onlyIfAppended=*/true);
	if (this->logSyncFailed.load(std::memory_order_acquire)) {
		return;
	}
	if (!unopened.empty()) {
		// Reported even when the position is current: a new segment's name may not be durable yet.
		this->warnFlushedStateFailure("could not be updated", unopened.c_str());
		return;
	}
	if (current) {
		return;
	}

	DEBUG_LOG("%p TransactionLogStore::databaseFlushed, flushed up to logId: %u position %u\n",
		this, latestSequencePosition.logSequenceNumber, latestSequencePosition.positionInLogFile);
	this->writeFlushedPosition(latestSequencePosition, observedGeneration);
}

void TransactionLogStore::writeFlushedPosition(LogPosition latestSequencePosition, uint64_t observedGeneration) {
	// All file I/O and lastWrittenFlushedPosition updates are protected by
	// flushedStateMutex (not dataSetsMutex) so that getLastFlushedPosition()
	// can safely read txn.state from doPurge() without risk of deadlock.
	std::lock_guard<std::mutex> flushedLock(this->flushedStateMutex);
	if (observedGeneration != this->flushedStateGeneration.load(std::memory_order_relaxed)) {
		// Purge invalidated the correlation selected by this callback.
		return;
	}
	if (latestSequencePosition < this->lastWrittenFlushedPosition) {
		// Flush jobs can complete out of order. Retention may already have purged
		// up to the recorded position, so txn.state can be the only record of the
		// highest sequence used and must never move back.
		return;
	}

	auto flushedStateFilePath = this->path / "txn.state";
	auto stateFileMatches = [&]() {
		std::ifstream input(flushedStateFilePath, std::ios::binary | std::ios::in);
		LogPosition recorded = { 0, 0 };
		input.read(reinterpret_cast<char*>(&recorded), sizeof(recorded));
		return input.gcount() == static_cast<std::streamsize>(sizeof(recorded)) &&
			recorded.fullPosition == latestSequencePosition.fullPosition;
	};

	bool positionChanged = latestSequencePosition.fullPosition != lastWrittenFlushedPosition.fullPosition;
	if (!positionChanged && lastWrittenFlushedPosition.fullPosition == 0) {
		return;
	}
	if (!positionChanged && stateFileMatches()) {
		this->flushedStateWarningEmitted.store(false, std::memory_order_relaxed);
		return;
	}

	// Never carry pathname identity across callbacks. Purge or another process
	// can unlink/replace txn.state while this stream remains valid, making a
	// successful write land in an orphaned inode while retention reads the stale
	// replacement. Reopen by pathname for every write and verify after closing.
	if (this->flushedStateFile.is_open()) {
		this->flushedStateFile.close();
	}
	this->flushedStateFile.clear();

	// A destroy's final directory removal happens after doClose() sets isClosing
	// and takes flushedStateMutex. A flush ordered before it may recreate the
	// directory, which destroy subsequently removes.
	if (this->isClosing.load(std::memory_order_relaxed)) {
		return;
	}
	try {
		rocksdb_js::tryCreateDirectory(this->path);
	} catch (const std::exception& e) {
		this->warnFlushedStateFailure("could not recreate its directory", e.what());
		return;
	}
	errno = 0;
	// In place, never truncating: the 8-byte record is overwritten whole, and a
	// truncating reopen after a failed write would erase the last durable
	// position before the retry that may fail again (ENOSPC).
	this->flushedStateFile.open(flushedStateFilePath, std::ios::binary | std::ios::in | std::ios::out);
	if (!this->flushedStateFile.is_open()) {
		// Create only when verifiably absent: the creating mode truncates, and an
		// existing file that merely refused read/write must keep its record.
		std::error_code absentError;
		if (!std::filesystem::exists(flushedStateFilePath, absentError) && !absentError) {
			this->flushedStateFile.clear();
			this->flushedStateFile.open(flushedStateFilePath, std::ios::binary | std::ios::out);
		}
	}
	if (!this->flushedStateFile.is_open()) {
		this->warnFlushedStateFailure("could not be opened", lastSystemError().c_str());
		return;
	}

	errno = 0;
	this->flushedStateFile.seekp(0);
	this->flushedStateFile.write(reinterpret_cast<const char*>(&latestSequencePosition), sizeof(latestSequencePosition));
	this->flushedStateFile.flush();
	bool writeSucceeded = this->flushedStateFile.good();
	this->flushedStateFile.close();
	if (!writeSucceeded || this->flushedStateFile.fail()) {
		// Leave lastWrittenFlushedPosition alone so the next flush retries the write.
		this->warnFlushedStateFailure("could not be written", lastSystemError().c_str());
		this->flushedStateFile.clear();
		return;
	}
	this->flushedStateFile.clear();
	if (!stateFileMatches()) {
		// The pathname was removed or replaced after open. The descriptor write is
		// not a persisted retention boundary unless the pathname reads it back.
		this->warnFlushedStateFailure("could not be verified", "pathname changed during write");
		return;
	}
	lastWrittenFlushedPosition = latestSequencePosition;
	this->flushedStateWarningEmitted.store(false, std::memory_order_relaxed);
	this->databaseFlushes.fetch_add(1, std::memory_order_relaxed);
}

void TransactionLogStore::warnFlushedStateFailure(const char* what, const char* detail) noexcept {
	if (this->flushedStateWarningEmitted.exchange(true, std::memory_order_relaxed)) {
		return;
	}
	try {
		std::ostringstream msg;
		msg << "Transaction log flushed-state file " << (this->path / "txn.state").string()
			<< " " << what << " (" << detail << "); retention cannot advance until a later flush succeeds.";
		DEBUG_LOG("%p TransactionLogStore::databaseFlushed WARNING: %s\n", this, msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
	} catch (...) {
		// reporting is best-effort on the flush thread
	}
}

void TransactionLogStore::applyPolicyResolution(const TransactionLogPolicyResolution& resolution) {
	this->maxFileSize = resolution.policy.maxFileSize > 0 ? resolution.policy.maxFileSize : DEFAULT_TRANSACTION_LOG_MAX_SIZE;
	this->retentionMs = std::chrono::milliseconds(resolution.policy.retentionMs);
	this->maxAgeThreshold = resolution.policy.maxAgeThreshold;
	this->policyRecorded.store(resolution.recorded, std::memory_order_relaxed);
	this->policyRecordSynced.store(resolution.action != TransactionLogPolicyResolution::Action::None, std::memory_order_relaxed);
	this->policyUnreadable = resolution.unreadable;
	this->retentionHold = resolution.hold;
}

bool TransactionLogStore::isDiscoverableName(const std::string& name) {
	return !name.empty() && name[0] != '.' && name.find('\0') == std::string::npos &&
		std::filesystem::path(name).filename() == name;
}

std::shared_ptr<TransactionLogStore> TransactionLogStore::load(
	const std::filesystem::path& path,
	const uint32_t maxFileSize,
	const std::chrono::milliseconds& retentionMs,
	const float maxAgeThreshold,
	const bool readOnly,
	const TransactionLogPolicyResolution* policy
) {
	auto dirName = path.filename().string();
	if (!isDiscoverableName(dirName)) {
		return nullptr;
	}

	std::shared_ptr<TransactionLogStore> store = std::make_shared<TransactionLogStore>(dirName, path, maxFileSize, retentionMs, maxAgeThreshold);
	store->readOnly = readOnly;
	if (policy) {
		store->applyPolicyResolution(*policy);
	}

	// find `.txnlog` files in the directory
	try {
		for (const auto& fileEntry : std::filesystem::directory_iterator(path)) {
			try {
				if (fileEntry.is_regular_file() && fileEntry.path().extension() == ".txnlog") {
					auto filePath = fileEntry.path();
					auto filename = filePath.filename().string();
					uint32_t sequenceNumber = 0;
					if (!parseTransactionLogSegmentName(filename, sequenceNumber)) {
						store->markDiscoverySkipped(filePath);
						DEBUG_LOG("%p TransactionLogStore::load Ignoring non-canonical segment name: %s\n",
							store.get(), filename.c_str());
						continue;
					}
					if (!store->registerLogFile(filePath, sequenceNumber)) {
						store->markDiscoverySkipped(filePath);
					}
				}
			} catch (const TransactionLogAppendBoundaryException&) {
				// The marker is the only authoritative record of a retired file's
				// logical end. Ignoring it could expose orphaned bytes after restart.
				throw;
			} catch (const std::filesystem::filesystem_error& e) {
				store->markDiscoverySkipped(fileEntry.path());
				DEBUG_LOG("%p TransactionLogStore::load Failed to process file (filesystem error): %s\n",
					store.get(), e.what());
			} catch (const std::exception& e) {
				store->markDiscoverySkipped(fileEntry.path());
				DEBUG_LOG("%p TransactionLogStore::load Failed to load file: %s\n",
					store.get(), e.what());
			} catch (...) {
				store->markDiscoverySkipped(fileEntry.path());
				auto eptr = std::current_exception();
				std::string errorMsg = getExceptionMessage(eptr);
				DEBUG_LOG("%p TransactionLogStore::load Unknown error processing file: %s\n",
					store.get(), errorMsg.c_str());
			}
		}
	} catch (const std::filesystem::filesystem_error& e) {
		store->discoveryIncomplete = true;
		DEBUG_LOG("%p TransactionLogStore::load Failed to iterate directory: %s\n",
			store.get(), e.what());
	}

	// A newer release only adds segments past the ones it found, and this release never appends
	// after a newer-format segment it can read (writeEntries rethrows the version error rather than
	// rotating), so such segments form the newest run: probe from the top down.
	for (auto it = store->sequenceFiles.rbegin(); it != store->sequenceFiles.rend(); ++it) {
		if (checkTransactionLogSegmentVersion(it->second->path)) {
			break;
		}
	}

	LogPosition flushedPosition = store->getLastFlushedPosition();
	store->lastWrittenFlushedPosition = flushedPosition;
	if (!readOnly && flushedPosition.fullPosition == 0 && store->sequenceFiles.empty()) {
		// With no segment left, txn.state is the only record of the highest
		// sequence used; one that exists but cannot be read must not restart at 1.
		std::error_code stateError;
		bool stateExists = std::filesystem::exists(path / "txn.state", stateError);
		if (stateExists || stateError) {
			throw rocksdb_js::DBException("Transaction log flushed-state file " +
				(path / "txn.state").string() + " could not be read, and no log segment remains to "
												"recover the store's sequence from. If the file is empty or damaged, remove it "
												"(and nothing else) to restart the store's sequence.");
		}
	}

	// txn.state may be all that remains of the highest sequence used (see
	// DESIGN.md, "Retention and the sequence witness"); appends must land past it.
	bool sequenceRaisedPastFlushed = false;
	if (flushedPosition.logSequenceNumber > 0 &&
		store->sequenceFiles.find(flushedPosition.logSequenceNumber) == store->sequenceFiles.end()) {
		if (flushedPosition.logSequenceNumber >= UINT32_MAX - 1) {
			throw rocksdb_js::DBException("Transaction log flushed-state file " +
				(path / "txn.state").string() + " names sequence " +
				std::to_string(flushedPosition.logSequenceNumber) +
				", leaving no sequence number to append past it");
		}
		uint32_t firstWritableSequence = flushedPosition.logSequenceNumber +
			(flushedPosition.positionInLogFile > 0 ? 1 : 0);
		if (store->currentSequenceNumber.load(std::memory_order_relaxed) < firstWritableSequence) {
			store->currentSequenceNumber.store(firstWritableSequence, std::memory_order_relaxed);
			store->nextLogPosition = { 0, firstWritableSequence };
			if (store->nextSequenceNumber <= firstWritableSequence) {
				store->nextSequenceNumber = firstWritableSequence + 1;
			}
			sequenceRaisedPastFlushed = true;
		}
	}

	// Only the active file can carry a torn append; recover it after discovery and
	// refresh the write position if recovery shortened it. A read-only load must
	// NOT recover: recovery truncates, the active file may belong to a live
	// writer in another process whose append-owned `size` would keep appending
	// past the new EOF (invariant 5), and this store will never append. Readers
	// handle the unrecovered tail through the CorruptFrameError/resync protocol.
	if (!readOnly && !store->sequenceFiles.empty()) {
		// What an earlier process appended and never synced, and the names of its segments, are
		// this process's to make durable before it publishes a position past them: its first sync
		// walk must not find nothing to do. Everything before the recorded position was synced
		// before that position was published, which bounds the files to sync.
		store->unsyncedAppends.store(true, std::memory_order_release);
		for (auto inherited = store->sequenceFiles.lower_bound(flushedPosition.logSequenceNumber);
			inherited != store->sequenceFiles.end(); ++inherited) {
			inherited->second->requireSync();
		}
	}
	uint32_t storeCurrentSeq = store->currentSequenceNumber.load(std::memory_order_relaxed);
	if (storeCurrentSeq > 0) {
		auto currentIt = store->sequenceFiles.find(storeCurrentSeq);
		if (currentIt != store->sequenceFiles.end()) {
			auto& currentFile = currentIt->second;
			currentFile->appendBoundaryMarkerEnabled = true;
			bool activated = true;
			try {
				// Non-creating: a file that vanished between directory discovery
				// and this call must stay absent, not come back as a header-only
				// ghost.
				if (!currentFile->isOpen() && !currentFile->openExisting(store->latestTimestamp)) {
					DEBUG_LOG("%p TransactionLogStore::load Current log file vanished before open: %s\n",
						store.get(), currentFile->path.string().c_str());
					currentFile->appendBoundaryMarkerEnabled = false;
					activated = false;
				}
			} catch (const TransactionLogAppendBoundaryException&) {
				// The marker is authoritative; a segment we cannot reconcile with it
				// must fail the load rather than expose orphaned bytes.
				throw;
			} catch (const TransactionLogVersionException&) {
				throw;
			} catch (const std::exception& e) {
				// A newest segment we cannot open is not fatal: leave it registered
				// (readers still see whatever a later ensureExtent() can resolve) and
				// start appending at a fresh sequence instead of failing the open.
				DEBUG_LOG("%p TransactionLogStore::load Failed to open current log file %s: %s\n",
					store.get(), currentFile->path.string().c_str(), e.what());
				currentFile->appendBoundaryMarkerEnabled = false;
				activated = false;
			}
			// Recovery and retirement both write into the primary's log tree, so
			// they belong to a writable load only (invariant 19). A read-only
			// load keeps the segment as opened: `open()` already clamped `size`
			// to any marker it found, which is the reader's view of it.
			if (activated && !readOnly) {
				uint32_t protectedPosition = flushedPosition.logSequenceNumber == storeCurrentSeq
					? flushedPosition.positionInLogFile
					: 0;
				currentFile->recoverTail(protectedPosition);
				if (currentFile->appendBoundaryLost.load(std::memory_order_relaxed)) {
					// Recovery could not make this segment appendable. Persist
					// its boundary and retire it here rather than on the first
					// write, which can rotate before the write path's
					// persist-then-rotate runs and lose the boundary.
					currentFile->persistAppendBoundaryRetirement();
					activated = false;
				}
			}
			if (activated) {
				store->nextLogPosition = { currentFile->size, storeCurrentSeq };
			} else {
				uint32_t nextWritableSequence = storeCurrentSeq + 1;
				store->currentSequenceNumber.store(nextWritableSequence, std::memory_order_relaxed);
				store->nextLogPosition = { 0, nextWritableSequence };
				if (store->nextSequenceNumber <= nextWritableSequence) {
					store->nextSequenceNumber = nextWritableSequence + 1;
				}
				storeCurrentSeq = nextWritableSequence;
			}
		}
	}

	store->positionInsert(store->nextLogPosition);

	// Seed from the last closed transaction, but never behind txn.state: flushed
	// log entries are already durable in RocksDB and are therefore a safe floor.
	// Legacy batches can span any number of rotations, so walk back through their
	// unflagged files until a boundary is found. Once the flushed file has been
	// scanned, older files cannot improve the floor and need not be read.
	LogPosition recoveredPosition = { 0, 0 };
	// The bytes the flushed segment holds. A release that wrote txn.state without syncing first could
	// name a log-only commit appended after databaseFlushBegin()'s sync (it has no RocksDB sequence of
	// its own), which a power loss can take while txn.state survives. The next batch is appended at this size, so a watermark seeded past it
	// would show that batch to committed readers before it commits.
	uint32_t flushedSegmentEnd = UINT32_MAX;
	for (auto it = store->sequenceFiles.rbegin(); it != store->sequenceFiles.rend(); ++it) {
		if (it->first > storeCurrentSeq) {
			continue;
		}
		const bool isCurrent = it->first == storeCurrentSeq;
		if (flushedPosition.logSequenceNumber > 0 && it->first < flushedPosition.logSequenceNumber) {
			break;
		}

		auto& logFile = it->second;
		const bool openedForScan = !logFile->isOpen();
		try {
			// Non-creating: a segment that vanished before this scan must be
			// skipped, not recreated as a header-only ghost.
			bool vanished = openedForScan && !logFile->openExisting(store->latestTimestamp);
			if (it->first == flushedPosition.logSequenceNumber) {
				flushedSegmentEnd = vanished ? 0 : logFile->size.load(std::memory_order_relaxed);
			}
			if (!vanished) {
				// The current file's cached boundary is a product of recoverTail's
				// scan; a read-only load skipped recovery, so scan here instead.
				uint32_t completeEnd = isCurrent && !readOnly
					? logFile->lastCompleteTransactionEnd.load(std::memory_order_relaxed)
					: logFile->scanForLastCompleteTransactionEnd();
				if (openedForScan) {
					logFile->close();
				}
				if (completeEnd > 0) {
					recoveredPosition = { completeEnd, it->first };
					break;
				}
			}
		} catch (const TransactionLogVersionException&) {
			if (openedForScan && logFile->isOpen()) {
				logFile->close();
			}
			throw;
		} catch (const std::exception& e) {
			if (openedForScan && logFile->isOpen()) {
				logFile->close();
			}
			DEBUG_LOG("%p TransactionLogStore::load Failed to scan transaction boundary in %s: %s\n",
				store.get(), logFile->path.string().c_str(), e.what());
		} catch (...) {
			if (openedForScan && logFile->isOpen()) {
				logFile->close();
			}
			DEBUG_LOG("%p TransactionLogStore::load Failed to scan transaction boundary in %s\n",
				store.get(), logFile->path.string().c_str());
		}
		if (flushedPosition.logSequenceNumber > 0 && it->first == flushedPosition.logSequenceNumber) {
			break;
		}
	}
	LogPosition flushedBound = flushedPosition;
	if (flushedBound.positionInLogFile > flushedSegmentEnd) {
		flushedBound.positionInLogFile = flushedSegmentEnd;
	}
	store->setCommittedHeadLocked(recoveredPosition < flushedBound ? flushedBound : recoveredPosition);
	if (sequenceRaisedPastFlushed) {
		// No segment at or after txn.state's survives, so nothing is committed past
		// the new sequence's start. Seeding there, as an in-process retirement does,
		// lets an uncommitted read find the first append instead of stopping at
		// the purged sequence.
		store->setCommittedHeadLocked(store->nextLogPosition);
	}
	// After the writer's next sequence is final: the baseline rule compares against it.
	store->loadPurgeRecord();
	if (store->ageRetentionEnabled(false) && !readOnly) {
		try {
			store->purge(nullptr, false, 0, false);
		} catch (const std::exception& e) {
			DEBUG_LOG("%p TransactionLogStore::load Failed to purge expired files: %s\n", store.get(), e.what());
		} catch (...) {
			DEBUG_LOG("%p TransactionLogStore::load Failed to purge expired files\n", store.get());
		}
	}

	return store;
}

} // namespace rocksdb_js
