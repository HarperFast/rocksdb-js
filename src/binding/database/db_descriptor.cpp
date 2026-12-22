#include "core/assert.h"
#include "core/background_error.h"
#include "core/file_lock.h"
#include "core/open_status.h"
#include "core/platform.h"
#include "core/test_seam.h"
#include "database/db_descriptor.h"
#include "database/db_registry.h"
#include "database/db_settings.h"
#include "napi/global_events.h"
#include "napi/helpers.h"
#include "transaction/transaction_handle.h"
#include "transaction_log/transaction_log_store_registry.h"
#include "rocksdb/compaction_filter.h"
#include "rocksdb/convenience.h"
#include "rocksdb/env.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/listener.h"
#include "rocksdb/write_buffer_manager.h"
#include "rocksdb/utilities/options_util.h"
#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <optional>
#include <sstream>
#include <system_error>
#include <thread>
#include <unordered_map>

namespace rocksdb_js {

// forward declarations
static void lockCallbackCallJs(napi_env env, napi_value jsCallback, void* context, void* data);

// Process-global monotonic source for DBDescriptor::vtEpoch. Starts at 1 so a
// valid epoch is never 0. 64-bit: never wraps in practice, so every descriptor
// open across the process lifetime gets a distinct VerificationTable identity.
static std::atomic<uint64_t> vtEpochCounter{ 1 };

static uint64_t nextVtEpoch() {
	return vtEpochCounter.fetch_add(1, std::memory_order_relaxed);
}

// A column family's persisted compression and blob settings, recovered from the
// on-disk OPTIONS file so a cold open of one CF does not clobber the others
// (both are per-CF).
struct PersistedColumnFamilyOptions {
	rocksdb::CompressionType compression;
	rocksdb::CompressionType blobCompression;
	rocksdb::CompressionOptions compressionOpts;
	bool enableBlobFiles;
	uint64_t minBlobSize;
	double blobGcAgeCutoff;
};

// RocksDB words lock contention differently per platform, so callers get a
// stable code instead of having to match its message.
static void throwIfDatabaseLocked(const rocksdb::Status& status) {
	if (rocksdb_js::isDatabaseLockedStatus(status)) {
		throw rocksdb_js::DBException(
			"ERR_DATABASE_LOCKED",
			"Database is already open by another process (" + status.ToString() + ")"
		);
	}
}

// Applies a compression algorithm (and optional level) to both the SST block
// compression and the blob-file compression of the given column family options.
static void applyCompression(
	rocksdb::ColumnFamilyOptions& cfOptions,
	rocksdb::CompressionType compression,
	const std::optional<int>& level
) {
	cfOptions.compression = compression;
	// Blob files (written when minBlobSize is set) have their own compression,
	// which defaults to none; apply the same algorithm so blob values are
	// compressed too.
	cfOptions.blob_compression_type = compression;
	// An explicit request is "algorithm + optional level"; omitting the level
	// means the algorithm's default. When applied over a CF that inherited a
	// persisted level (e.g. cold-reopening a zstd-level-19 CF as zlib), that
	// inherited level must NOT carry over — reset it to the default sentinel so
	// the effective request matches what the API documents (and what the registry
	// warm-reopen check compares against).
	cfOptions.compression_opts.level =
		level ? *level : rocksdb::CompressionOptions::kDefaultCompressionLevel;
}

/**
 * The smallest retained-history target a transaction database can actually be given; see
 * `resolveMaxWriteBufferSizeToMaintain` for why the safeguard cannot be 0.
 */
constexpr int64_t kMinRetainedHistoryTarget = 1;

/**
 * Resolves `max_write_buffer_size_to_maintain` for a column family. AGENTS.md invariant 10 is the
 * full account; the three facts the code cannot state are:
 *
 * 1. It cannot be 0. Both transaction wrappers rewrite a 0 target to -1 before `DB::Open` sees it
 *    (`OptimisticTransactionDB::Open`, `TransactionDB::PrepareWrap`), and `SanitizeOptions` expands
 *    -1 to `max_write_buffer_number * write_buffer_size` — so 0 asks for the largest history there
 *    is, not none. An explicit caller 0 is normalized for that reason (rocksdb-js#821).
 * 2. `kMinRetainedHistoryTarget` is not "no history". `TrimHistory` measures
 *    `MemoryAllocatedBytesExcludingLast()`, which excludes the entry it would drop, so the newest
 *    flushed memtable survives until that family's next write schedules a trim. One memtable per
 *    family is the floor, and no positive target beats it.
 * 3. `writeBufferManagerAttached` is the manager this database holds, never `DBSettings`. Both the
 *    global size and `allowStall` are mutable at runtime while this target is fixed once the family
 *    exists, so reading them would leave families created on either side of a change unprotected.
 */
static int64_t resolveMaxWriteBufferSizeToMaintain(
	const DBOptions& options,
	bool writeBufferManagerAttached
) {
	if (options.maxWriteBufferSizeToMaintain > 0) {
		return options.maxWriteBufferSizeToMaintain;
	}
	if (options.maxWriteBufferSizeToMaintain == 0) {
		return kMinRetainedHistoryTarget;
	}
	if (writeBufferManagerAttached) {
		return kMinRetainedHistoryTarget;
	}
	return options.maxWriteBufferSizeToMaintain;
}

/**
 * Reports a database whose retained-history floors already reach its WriteBufferManager's budget,
 * which is memory the manager can never reclaim — and, under `allowStall`, a permanent write stall
 * rather than backpressure (see `resolveMaxWriteBufferSizeToMaintain`).
 *
 * This is a report, never a guarantee, and it must not be read as one: only the families known at
 * this open are counted, and families created later add to the same budget. Read-only opens are
 * excluded because they create no memtables and so cannot contribute to it.
 */
static void warnIfHistoryExceedsWriteBufferBudget(
	const std::string& path,
	int64_t historyTarget,
	size_t familyCount,
	bool readOnly,
	const std::shared_ptr<rocksdb::WriteBufferManager>& writeBufferManager
) {
	if (readOnly || historyTarget <= 0 || familyCount == 0 || !writeBufferManager) {
		return;
	}
	// The budget comes from the manager this database holds, not `DBSettings`: a runtime
	// `writeBufferManagerSize: 0` does not resize the live manager, so the global would read 0 while
	// this database is still charged against the real budget. `allowStall` does come from the
	// settings, because RocksDB exposes no getter for it. They match the manager except while
	// `DBSettings::Config` drains idle pooled iterators before `SetAllowStall(true)`, or after that
	// drain throws, when the setting stays enabled and the manager does not stall.
	const uint64_t budget = static_cast<uint64_t>(writeBufferManager->buffer_size());
	if (budget == 0) {
		return;
	}
	const bool stalls = DBSettings::getInstance().getWriteBufferManagerAllowStall();

	// `familyCount * historyTarget >= budget`, by division: the caller's target is an unvalidated
	// int64 (see database.cpp), so the product can overflow. RocksDB stalls at
	// `memory_usage() >= buffer_size()`, so equality already wedges.
	const uint64_t target = static_cast<uint64_t>(historyTarget);
	const uint64_t affordableFamilies = budget / target;
	if (familyCount < affordableFamilies ||
		(familyCount == affordableFamilies && budget % target != 0)) {
		return;
	}

	std::ostringstream msg;
	msg << "Database \"" << path << "\" was opened with " << familyCount
		<< " column families retaining at least " << target
		<< " bytes of memtable history each, which already reaches the " << budget
		<< "-byte WriteBufferManager budget. Retained history is only trimmed down to that target, "
		<< "so that memory is never returned to the manager"
		<< (stalls
				   ? ", and because the manager is configured to stall writers, writes to this database "
					 "can stall permanently. "
				   : ". ")
		<< "Only the column families known at this open are counted; families created later add to "
		<< "the same budget, so a database that does not warn is not proven safe.";
	const std::string text = msg.str();
	DEBUG_LOG("DBDescriptor::open WARNING: %s\n", text.c_str());
	if (GlobalEvents::hasListeners()) {
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ text }));
	}
}

constexpr uint64_t kArenaBudgetDivisor = 2048;
constexpr uint64_t kMinArenaBlockSize = 64 * 1024;
constexpr uint64_t kMaxArenaBlockSize = 1024 * 1024;
constexpr uint64_t kArenaBlockAlignment = 4 * 1024;

/**
 * Resolves `arena_block_size` for a column family; 0 leaves RocksDB's own derivation
 * (`min(1 MiB, write_buffer_size / 8)`) in place. Every written column family holds one block
 * charged to the WriteBufferManager, so the automatic size scales with the budget of the manager
 * this database holds, read when the family opens (src/binding/database/DESIGN.md, "WriteBufferManager
 * flush policy and arena size").
 */
static size_t resolveArenaBlockSize(const DBOptions& options, size_t writeBufferManagerBudget) {
	if (options.arenaBlockSize > 0) {
		return static_cast<size_t>(options.arenaBlockSize);
	}
	if (writeBufferManagerBudget == 0) {
		return 0;
	}
	const uint64_t scaled = writeBufferManagerBudget / kArenaBudgetDivisor;
	const uint64_t aligned =
		(std::max(scaled, kMinArenaBlockSize) + kArenaBlockAlignment - 1) / kArenaBlockAlignment * kArenaBlockAlignment;
	return static_cast<size_t>(std::min({ aligned, kMaxArenaBlockSize, options.writeBufferSize / 8 }));
}

namespace {

// Test seam (ROCKSDB_JS_COMPACTION_KEY_DELAY_MS): makes every compaction slow
// while leaving it abortable, since RocksDB checks for shutdown between keys.
class KeyDelayCompactionFilter final : public rocksdb::CompactionFilter {
public:
	bool Filter(int, const rocksdb::Slice&, const rocksdb::Slice&, std::string*, bool*) const override {
		std::this_thread::sleep_for(std::chrono::milliseconds(compactionKeyDelayMsFlag().load(std::memory_order_relaxed)));
		return false;
	}
	const char* Name() const override { return "rocksdb-js.KeyDelayCompactionFilter"; }
};

void applyBlobOptions(
	rocksdb::ColumnFamilyOptions& cfOptions,
	const std::optional<uint64_t>& minBlobSize
) {
	cfOptions.enable_blob_files = minBlobSize.has_value();
	cfOptions.min_blob_size = minBlobSize.value_or(0);
	// GC stays on with blob files off so compaction moves older blob values
	// inline, and a cutoff of 1.0 lets it move them from every blob file. Set
	// in both branches so creating or resetting a family overwrites whatever
	// base options it started from.
	cfOptions.enable_blob_garbage_collection = true;
	cfOptions.blob_garbage_collection_age_cutoff =
		minBlobSize ? rocksdb::ColumnFamilyOptions().blob_garbage_collection_age_cutoff : 1.0;
}

} // namespace

rocksdb::ColumnFamilyOptions buildColumnFamilyOptions(
	const DBOptions& options,
	const rocksdb::WriteBufferManager* attachedWriteBufferManager,
	size_t writeBufferManagerBudget,
	std::shared_ptr<rocksdb::Cache> blockCache,
	rocksdb::ColumnFamilyOptions cfOptions
) {
	rocksdb::BlockBasedTableOptions tableOptions;
	if (options.noBlockCache) {
		tableOptions.no_block_cache = true;
	} else {
		tableOptions.block_cache = std::move(blockCache);
	}
	if (options.bloomFilterBitsPerKey > 0) {
		tableOptions.filter_policy.reset(rocksdb::NewBloomFilterPolicy(options.bloomFilterBitsPerKey));
	}

	applyBlobOptions(cfOptions, options.minBlobSize);
	cfOptions.write_buffer_size = static_cast<size_t>(options.writeBufferSize);
	cfOptions.arena_block_size = resolveArenaBlockSize(options, writeBufferManagerBudget);
	cfOptions.max_write_buffer_number = options.maxWriteBufferNumber;
	cfOptions.max_write_buffer_size_to_maintain =
		resolveMaxWriteBufferSizeToMaintain(options, attachedWriteBufferManager != nullptr);
	cfOptions.table_factory.reset(rocksdb::NewBlockBasedTableFactory(tableOptions));
	if (compactionKeyDelayMsFlag().load(std::memory_order_relaxed) > 0) {
		static const KeyDelayCompactionFilter keyDelayFilter;
		cfOptions.compaction_filter = &keyDelayFilter;
	}
	return cfOptions;
}

// Reads each existing column family's persisted compression and blob settings
// from the database's latest OPTIONS file into `result`, returning the RocksDB
// status. The OPTIONS file is the ONLY authoritative source for them (RocksDB
// does not restore per-CF options on open), so callers must treat a non-OK
// status as fatal for an existing DB rather than falling back to defaults —
// doing so would open the non-target CFs with the base default and silently
// restamp their settings on the next OPTIONS write.
static rocksdb::Status loadPersistedColumnFamilyOptions(
	const std::string& path,
	std::unordered_map<std::string, PersistedColumnFamilyOptions>& result
) {
	rocksdb::ConfigOptions configOptions;
	// Be permissive: we only read a few fields, so unknown/unsupported
	// options in the persisted file must not fail the load.
	configOptions.ignore_unknown_options = true;
	configOptions.ignore_unsupported_options = true;
	rocksdb::DBOptions loadedDbOptions;
	std::vector<rocksdb::ColumnFamilyDescriptor> loadedCfDescriptors;
	rocksdb::Status status =
		rocksdb::LoadLatestOptions(configOptions, path, &loadedDbOptions, &loadedCfDescriptors);
	if (status.ok()) {
		for (const auto& descriptor : loadedCfDescriptors) {
			result[descriptor.name] = PersistedColumnFamilyOptions{
				descriptor.options.compression,
				descriptor.options.blob_compression_type,
				descriptor.options.compression_opts,
				descriptor.options.enable_blob_files,
				descriptor.options.min_blob_size,
				descriptor.options.blob_garbage_collection_age_cutoff,
			};
		}
	}
	return status;
}

struct JobTracker final {
	int columnFamilyCount = 0;
	rocksdb::SequenceNumber flushedSequence = 0;
};

/**
 * Shared state between the RocksDB `EventListener` and the `DBDescriptor`,
 * created BEFORE `DB::Open` so background callbacks fired during open have a
 * valid, race-free target even though the descriptor does not exist yet
 * (HarperFast/rocksdb-js#754). The descriptor is published under `mutex_` once
 * construction succeeds and detached under it as the first step of
 * `~DBDescriptor`, and every callback uses it only while holding that lock.
 *
 * Callbacks must not take a `shared_ptr<DBDescriptor>`: a last-handle close
 * that observes the extra reference skips its purge (`use_count() > 1`), and a
 * RocksDB background thread cannot retry it, because `finishClose()` waits for
 * that thread. The skipped purge left the database open with no handles until
 * `shutdown()` or process exit.
 *
 * A background error that latches before the descriptor is attached is stashed
 * as `pendingError_` (the same JSON form `setLastError` stores) and transferred
 * to the descriptor on publish, so an error during open still reaches
 * `getLastError()` / the `'error'` event instead of being silently dropped.
 */
struct DBEventListenerState final {
	// Flush callbacks: copy the identity path out rather than hold the lock
	// across transaction-log store I/O. False before attach / after detach.
	bool attachedIdentityPath(std::string& identityPath) {
		std::lock_guard<std::mutex> lock(this->mutex_);
		if (!this->descriptor_) {
			return false;
		}
		identityPath = this->descriptor_->identityPath;
		return true;
	}

	// emitWriteStall only enqueues to JS, so it runs under the lock.
	void emitWriteStall(
		const std::string& columnFamily,
		rocksdb::WriteStallCondition previous,
		rocksdb::WriteStallCondition current
	) {
		std::lock_guard<std::mutex> lock(this->mutex_);
		if (this->descriptor_) {
			this->descriptor_->emitWriteStall(columnFamily, previous, current);
		}
	}

	// OnBackgroundError: route the serialized error to the descriptor when it is
	// attached, else stash it for transfer on publish. Touches no N-API and never
	// blocks, so it is safe on a RocksDB background thread.
	void recordBackgroundError(std::string json) {
		std::lock_guard<std::mutex> lock(this->mutex_);
		if (!this->descriptor_) {
			this->pendingError_ = std::move(json);
			return;
		}
		this->descriptor_->setLastError(std::move(json));
	}

	// Publish the descriptor once open succeeds and flush any error captured
	// during open. A concurrent recordBackgroundError therefore either stashes
	// (observed before publish, drained here) or routes straight to the
	// descriptor (after) — never lost.
	void publishDescriptor(DBDescriptor* descriptor) {
		std::lock_guard<std::mutex> lock(this->mutex_);
		this->descriptor_ = descriptor;
		if (!this->pendingError_.empty()) {
			std::string pending;
			pending.swap(this->pendingError_);
			descriptor->setLastError(std::move(pending));
		}
	}

	// Waits out any callback using the descriptor.
	void detach() {
		std::lock_guard<std::mutex> lock(this->mutex_);
		this->descriptor_ = nullptr;
	}

private:
	std::mutex mutex_;
	DBDescriptor* descriptor_ = nullptr;
	std::string pendingError_;
};

/**
 * Custom event listener that handles flush completion events and notifies
 * transaction log stores to track what has been flushed to the database.
 */
class TransactionLogEventListener : public rocksdb::EventListener {
public:
	TransactionLogEventListener(
		std::shared_ptr<DBEventListenerState> state,
		std::shared_ptr<RecordCompactionFilterFactory> compactionFilterFactory
	) : state(std::move(state)), compactionFilterFactory(std::move(compactionFilterFactory)) {}

	void OnSubcompactionBegin(const rocksdb::SubcompactionJobInfo&) override {
		if (this->compactionFilterFactory) {
			RecordCompactionFilterFactory::subcompactionBegan();
		}
	}

	void OnSubcompactionCompleted(const rocksdb::SubcompactionJobInfo& info) override {
		if (this->compactionFilterFactory) {
			this->compactionFilterFactory->subcompactionEnded(info.job_id);
		}
	}

	// Runs after the job's output is visible to readers. A record the filter
	// removed was deleted with no write intent, so its verification-table slot
	// still answers for its version; sweep the table as clear() and drop do.
	// A failed job installed nothing.
	void OnCompactionCompleted(rocksdb::DB*, const rocksdb::CompactionJobInfo& info) override {
		if (this->compactionFilterFactory && this->compactionFilterFactory->compactionEnded(info.job_id) &&
			info.status.ok()) {
			VerificationTable* vt = DBSettings::getInstance().getVerificationTableRaw();
			if (vt) {
				vt->settleAllSlots();
			}
		}
	}

	void OnFlushBegin(rocksdb::DB* db, const rocksdb::FlushJobInfo& flush_info) override {
		std::string identityPath;
		if (!this->state->attachedIdentityPath(identityPath)) {
			return;
		}
		// RocksDB can run flushes concurrently across background threads, so guard
		// the shared jobTrackers map — concurrent std::unordered_map access is a
		// data race.
		std::lock_guard<std::mutex> jobLock(this->jobTrackersMutex);
		// Track flush job by job_id, so we can determine when all the flushes have completed for
		// With atomic flushes, there will be multiple flush events for each column family in the database
		// We we want to flush at the beginning of the flush job (for first time job_id appears)
		// And then we want to track the job so that we can determine when all the flushes have completed for
		// the database job.
		auto it = this->jobTrackers.find(flush_info.job_id);
		if (it == this->jobTrackers.end()) {
			// Create new entry
			JobTracker tracker;
			tracker.columnFamilyCount = 1;
			rocksdb::SequenceNumber flushedSequence = flush_info.largest_seqno;
			tracker.flushedSequence = flushedSequence;
			this->jobTrackers[flush_info.job_id] = tracker;
			DEBUG_LOG("%p TransactionLogEventListener::OnFlushBegin flushedSequence=%llu\n",
				this, (unsigned long long)flushedSequence);

			// Get stores from the registry
			auto stores = TransactionLogStoreRegistry::GetStores(identityPath);
			for (auto& store : stores) {
				store->databaseFlushBegin(flushedSequence);
			}
		} else {
			// Increment existing entry so we know how many column families are being flushed
			it->second.columnFamilyCount++;
		}
	}

	void OnFlushCompleted(rocksdb::DB* db, const rocksdb::FlushJobInfo& flush_info) override {
		std::string identityPath;
		if (!this->state->attachedIdentityPath(identityPath)) {
			return;
		}
		// After the lookup, so a close can land where a held descriptor reference would have been.
		if (const int delayMs = flushCompletedDelayMsFlag().load(std::memory_order_relaxed); delayMs > 0) {
			flushCompletedDelayActive().fetch_add(1, std::memory_order_release);
			std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
			flushCompletedDelayActive().fetch_sub(1, std::memory_order_release);
		}

		rocksdb::SequenceNumber flushedSequence = flush_info.largest_seqno;
		DEBUG_LOG("%p TransactionLogEventListener::OnFlushCompleted cf name=%s job id=%u flushedSequence=%llu\n",
			this, flush_info.cf_name.c_str(), flush_info.job_id, (unsigned long long)flushedSequence);

		// Guard the shared jobTrackers map — see OnFlushBegin.
		std::lock_guard<std::mutex> jobLock(this->jobTrackersMutex);
		// Track flush job by job_id
		auto it = this->jobTrackers.find(flush_info.job_id);
		if (it == this->jobTrackers.end()) {
			DEBUG_LOG("%p TransactionLogEventListener::OnFlushCompleted unable to find job id=%d\n",
				this, flush_info.job_id);
		} else {
			// we find the highest sequence number; this represents the overall sequence
			// number for the flush job
			if (flushedSequence > it->second.flushedSequence) {
				it->second.flushedSequence = flushedSequence;
			}
			// Decrement existing entry until we have completed all the flush actions for the job
			if (--it->second.columnFamilyCount == 0) {
				// The last CF flush has completed for the job, now signal that the database flush is done
				DEBUG_LOG("%p TransactionLogEventListener::OnFlushCompleted job completed name=%s job id=%d flushedSequence=%llu\n",
					this, flush_info.cf_name.c_str(), flush_info.job_id, (unsigned long long)it->second.flushedSequence);

				// Get stores from the registry
				auto stores = TransactionLogStoreRegistry::GetStores(identityPath);
				for (auto& store : stores) {
					store->databaseFlushed(it->second.flushedSequence);
				}
				this->jobTrackers.erase(it); // cleanup
			}
		}
	}

	// Surfaces a RocksDB background error to JS (HarperFast/rocksdb-js#730).
	// Serializes it to a JSON string and hands it to `setLastError`, which stores
	// it (readable on demand via `db.getLastError()`) and emits the `'error'`
	// event — both reconstruct the same `BackgroundError` from this string on the
	// JS thread, so nothing N-API/env-bound is touched here. We do NOT suppress
	// the error (leaving *bgError untouched) — the point is to surface it, not
	// hide it. Runs on flush/compaction/write threads; storing a string and the
	// thread-safe, asynchronous emit keep this cheap and non-blocking.
	void OnBackgroundError(rocksdb::BackgroundErrorReason reason, rocksdb::Status* bgError) override {
		if (bgError == nullptr) {
			return;
		}
		// Route through the shared state (NOT the descriptor directly): an error
		// latched during DB::Open, before the descriptor is attached, is stashed
		// and transferred on publish rather than dropped (#754).
		int severity = static_cast<int>(bgError->severity());
		int reasonInt = static_cast<int>(reason);
		this->state->recordBackgroundError(backgroundErrorToJson(
			bgError->ToString(),
			severity,
			backgroundErrorSeverityName(severity),
			backgroundErrorDisablesWrites(severity),
			reasonInt,
			backgroundErrorReasonName(reasonInt)
		));
	}

	// Surface RocksDB write-stall transitions to JS. Fires when a column family
	// crosses between kNormal/kDelayed/kStopped — the earliest push signal that
	// writes are being throttled (kDelayed) or blocked (kStopped), e.g. the
	// dbWriteBufferSize-oversubscription thrash. Runs on a RocksDB background
	// thread; emitWriteStall touches no napi (async emit) and debounces, so this
	// is cheap and non-blocking, same discipline as OnBackgroundError.
	void OnStallConditionsChanged(const rocksdb::WriteStallInfo& info) override {
		// Runs on a RocksDB background thread; an exception unwinding into RocksDB
		// is undefined behavior. A dropped stall notification is acceptable, so
		// contain anything the emit path throws (e.g. a bad_alloc from the payload
		// allocation) rather than let it escape.
		try {
			this->state->emitWriteStall(info.cf_name, info.condition.prev, info.condition.cur);
		} catch (...) {
		}
	}

private:
	std::shared_ptr<DBEventListenerState> state;
	std::shared_ptr<RecordCompactionFilterFactory> compactionFilterFactory;
	std::mutex jobTrackersMutex;
	std::unordered_map<int, JobTracker> jobTrackers;
};

// Defined below; forward-declared so the constructor can resolve the debounce
// window on the JS thread (see writeStallDebounceWindowMs).
static uint64_t writeStallDebounceMs();

/**
 * Creates a new database descriptor. This constructor is private. To create a
 * new DBDescriptor, use `DBDescriptor::open()`.
 */
DBDescriptor::DBDescriptor(
	const std::string& path,
	const std::string& identityPath,
	const DBOptions& options,
	const rocksdb::ColumnFamilyOptions& cfOptions,
	std::shared_ptr<rocksdb::DB> db,
	rocksdb::WriteBufferManager* attachedWriteBufferManager,
	std::unordered_map<std::string, std::shared_ptr<ColumnFamilyDescriptor>>&& columns,
	std::shared_ptr<rocksdb::Statistics> statistics,
	uint32_t commitThreads
) :
	path(path),
	identityPath(identityPath),
	vtEpoch(nextVtEpoch()),
	mode(options.mode),
	readOnly(options.readOnly),
	secondaryPath(options.secondaryPath),
	registryKey(std::make_shared<const DBKey>(DBKey{ identityPath, options.readOnly, options.secondaryPath })),
	cfOptions(cfOptions),
	db(db),
	attachedWriteBufferManager(attachedWriteBufferManager),
	columns(std::move(columns)),
	retiringCondition(std::make_shared<std::condition_variable>()),
	statistics(statistics),
	commitWorker("rocksdb-commit", commitThreads) {
	// Resolve the debounce window here (JS thread, open path) so the emit path on
	// a RocksDB background thread reads a plain field instead of calling ::getenv.
	this->writeStallDebounceWindowMs = writeStallDebounceMs();
}

/**
 * Destroy the database descriptor and any resources associated to it
 * (transactions, iterators, etc).
 */
DBDescriptor::~DBDescriptor() {
	DEBUG_LOG("%p DBDescriptor::~DBDescriptor Closing \"%s\"\n", this, this->path.c_str());
	// First, so no listener callback reaches this descriptor once it is being destroyed.
	if (this->eventListenerState) {
		this->eventListenerState->detach();
	}
	this->transactionRegistryLink->detach();
	try {
		this->close();
	} catch (const std::exception& error) {
		DEBUG_LOG("%p DBDescriptor::~DBDescriptor Close failed for \"%s\": %s\n", this, this->path.c_str(), error.what());
	} catch (...) {
		DEBUG_LOG("%p DBDescriptor::~DBDescriptor Close failed for \"%s\"\n", this, this->path.c_str());
	}
	this->finalFlush();
	this->parkTimeouts->shutdown();
}

/**
 * A quarantined descriptor (its close-time flush failed, and so did every
 * retry) is released with its memtables unflushed. RocksDB will not flush them
 * on close (avoid_flush_during_shutdown), so this is their last chance.
 */
bool DBDescriptor::finalFlush() noexcept {
	if (!this->db || this->closeFlushed) {
		return true;
	}
	try {
		const rocksdb::SequenceNumber flushedSequence = this->db->GetLatestSequenceNumber();
		// Exit-time: nothing else can be admitted, so do not wait out a stall.
		rocksdb::Status status = this->flush(true);
		if (status.ok()) {
			if (!this->readOnly) {
				this->recordFlushedLogPosition(flushedSequence);
			}
			this->closeFlushed = true;
			return true;
		}
		::fprintf(stderr, "rocksdb-js final flush of \"%s\" failed: %s\n", this->path.c_str(), status.ToString().c_str());
	} catch (...) {
		DEBUG_LOG("%p DBDescriptor::finalFlush Final flush threw for \"%s\"\n", this, this->path.c_str());
	}
	return false;
}

/**
 * Close the database descriptor and any resources associated with it
 * (transactions, iterators, etc).
 */
void DBDescriptor::close() {
	// check if already closing
	if (!this->beginClose()) {
		DEBUG_LOG("%p DBDescriptor::close Already closing \"%s\"\n", this, this->path.c_str());
		return;
	}

	this->finishClose();
}

void DBDescriptor::closeClosables(std::unique_lock<std::mutex>& txnsLock) {
	// Every transaction before the database handles it reads through: a synchronous call admitted on a
	// transaction makes only that transaction's close() wait (transaction/DESIGN.md, "Synchronous
	// admission"). Transaction::Constructor's operation keeps new ones out once closing.
	{
		// Cancelled together first, so parked async reads abort and no call is admitted while the drain
		// below waits for an idle one.
		std::vector<std::shared_ptr<TransactionHandle>> cancelling;
		cancelling.reserve(this->transactions.size());
		for (auto& [_id, txnHandle] : this->transactions) {
			cancelling.push_back(txnHandle);
		}
		txnsLock.unlock();
		for (auto& txnHandle : cancelling) {
			txnHandle->cancelAllAsyncWork();
		}
		cancelling.clear();
		txnsLock.lock();
	}
	if (!this->transactions.empty()) {
		const AsyncWorkHandle::CancelledIdleWaiter idleWaiter;
		while (!this->transactions.empty()) {
			const uint32_t idleGeneration = AsyncWorkHandle::cancelledIdleGeneration.load();
			// Idle ones first, and none while all are busy: a pessimistic write blocked on a row lock waits
			// for its holder's close, and closing a busy one waits for its call anyway.
			auto it = std::find_if(this->transactions.begin(), this->transactions.end(), [](const auto& entry) {
				return entry.second->activeAsyncWorkCount.load() == 0;
			});
			if (it == this->transactions.end()) {
				// Only a cancelled handle bumps the generation, so an uncancelled busy one would never wake
				// this wait. None can be registered after the cancel above; cancel one that is, outside
				// txnsMutex (its waitMutex orders before it), and rescan.
				std::shared_ptr<TransactionHandle> uncancelled;
				for (auto& [_id, txnHandle] : this->transactions) {
					if (!txnHandle->isCancelled()) {
						uncancelled = txnHandle;
						break;
					}
				}
				txnsLock.unlock();
				if (uncancelled) {
					uncancelled->cancelAllAsyncWork();
					uncancelled.reset();
					ROCKSDB_JS_ASSERT(false, "Transaction registered uncancelled during the close drain");
					txnsLock.lock();
					continue;
				}
				transactionDrainWaits().fetch_add(1, std::memory_order_relaxed);
				AsyncWorkHandle::cancelledIdleGeneration.wait(idleGeneration);
				txnsLock.lock();
				continue;
			}
			std::shared_ptr<TransactionHandle> txnHandle = std::move(it->second);
			this->transactions.erase(it);
			this->closables.erase(txnHandle.get());
			txnsLock.unlock();
			txnHandle->close();
			txnHandle.reset();
			txnsLock.lock();
		}
	}

	// Close all handles that still exist and reset their descriptor references
	for (auto it = this->closables.begin(); it != this->closables.end();) {
		if (auto closable = it->second.lock()) {
			// Remove from map before closing to avoid re-entrant detach() calls. A
			// transaction already closing on another thread makes this close() wait.
			it = this->closables.erase(it);

			// Release mutex during close to avoid deadlocks
			txnsLock.unlock();
			closable->close();
			txnsLock.lock();
			// close() can detach other closables (a transaction detaches its
			// pooled iterators), invalidating `it`. Every entry before it was
			// erased, so the first one is the next to process.
			it = this->closables.begin();
		} else {
			// Handle was already GC'd, just remove the expired weak_ptr
			it = this->closables.erase(it);
		}
	}
}

void DBDescriptor::waitForHandleOperations() {
	std::vector<std::pair<std::shared_ptr<Closable>, std::atomic<uint32_t>*>> counted;
	{
		std::lock_guard<std::mutex> closablesLock(this->txnsMutex);
		for (auto& [key, weakClosable] : this->closables) {
			if (auto closable = weakClosable.lock()) {
				if (std::atomic<uint32_t>* count = closable->getOperationCounter()) {
					counted.emplace_back(std::move(closable), count);
				}
			}
		}
	}
	// Unlocked: an admitted call may take txnsMutex (a transaction lookup).
	for (auto& [closable, count] : counted) {
		uint32_t current;
		while ((current = count->load()) != 0) {
			count->wait(current);
		}
	}
}

bool DBDescriptor::hasOperationOnThisThread(std::vector<std::shared_ptr<Closable>>& pinned) {
	std::lock_guard<std::mutex> closablesLock(this->txnsMutex);
	// Reserved first, so nothing locked below is released here by a failed push.
	pinned.reserve(pinned.size() + this->closables.size());
	for (auto& [key, weakClosable] : this->closables) {
		if (auto closable = weakClosable.lock()) {
			const bool found = closable->hasOperationOnThisThread();
			pinned.push_back(std::move(closable));
			if (found) {
				return true;
			}
		}
	}
	return false;
}

void DBDescriptor::closeRemainingClosables() {
	std::unique_lock<std::mutex> txnsLock(this->txnsMutex);
	this->closeClosables(txnsLock);
}

void DBDescriptor::finishClose(bool destroying) {
	DEBUG_LOG("%p DBDescriptor::close Closing \"%s\" (mode=%s read-only=%s closables=%zu columns=%zu transactions=%zu)\n",
		this, this->path.c_str(), this->mode == DBMode::Optimistic ? "optimistic" : "pessimistic", this->readOnly ? "true" : "false", this->closables.size(), this->columns.size(), this->transactions.size());

	// Publish cancellation for work that later steps here will block on but
	// that cannot poll `closing` from where it runs. A manual compaction
	// admitted through one of these handles blocks the optional close-time
	// compaction (compactMutex), then the closables sweep's own async drain --
	// and RocksDB abandons it only through the token that handle gave it.
	// Arming at the sweep would be two blocking steps too late, which is why
	// this runs first. Safe to do to handles this thread does
	// not own: the per-handle token is cleared by DBHandle::open(), unlike the
	// descriptor-wide one.
	{
		std::lock_guard<std::mutex> closablesLock(this->txnsMutex);
		for (auto& [key, weakClosable] : this->closables) {
			if (auto closable = weakClosable.lock()) {
				closable->cancelBlockingWork();
			}
		}
	}

	const bool retryingClose = this->closeWorkersStopped;
	if (!this->closeWorkersStopped) {
		// Wait for all in-flight operations to complete before cleanup.
		// The closing flag is already set, so new operations will fail with "Database is closing".
		// Existing operations will decrement operationsInFlight and notify us when done.
		// Unbounded in-flight operations must abort once `closing` is published
		// rather than block this untimed wait for their full duration. A count
		// scan polls isClosing() itself; a synchronous manual compactRange()
		// uses the cancel token armed by beginClose(). An async one is not
		// counted here at all -- it is awaited by the closables sweep below,
		// and by then the per-handle token armed above has already cancelled it.
		// Handles first: a guarded call can register descriptor work before it
		// returns, and the descriptor drain below then waits for that too.
		this->waitForHandleOperations();
		DEBUG_LOG("%p DBDescriptor::close Waiting for %u in-flight operations \"%s\"\n", this, this->operationsInFlight.load(), this->path.c_str());
		if (this->operationsInFlight.load() > 0) {
			auto& closeLatch = txnCloseDrainLatch();
			closeLatch.release(closeLatch.descriptor, this, TransactionCloseDrainLatch::GuardedAtDrain);
		}
		uint32_t current;
		while ((current = this->operationsInFlight.load()) != 0) {
			this->operationsInFlight.wait(current);
		}
		DEBUG_LOG("%p DBDescriptor::close All operations complete \"%s\"\n", this, this->path.c_str());

		// Drain the commit pipeline before flushing so its data is included in
		// the flush. The log lane feeds the commit lane, so it must drain first;
		// its final tasks enqueue onto the still-running commit lane (or run
		// inline once that lane stops).
		this->logWorker.shutdown();
		this->commitWorker.shutdown();

		// Release any remaining per-env commit-completion tsfns. The native
		// operation drain and lane shutdown above prevent further commit dispatch,
		// but JS completions already handed to a tsfn can still be queued. They
		// are still delivered (napi_tsfn_release, not abort); finish() observes the
		// completion's closed flag and leaves the released tsfn alone.
		{
			std::lock_guard<std::mutex> lock(this->commitMutex);
			// Block later cold registrations from re-creating a tsfn that would
			// never be released. release() also closes each cached completion so
			// a warm registration racing this close rejects before dispatch.
			this->commitCompletionsClosed = true;
			for (auto& [env, completion] : this->commitCompletions) {
				completion->release();
			}
			this->commitCompletions.clear();
		}
		this->closeWorkersStopped = true;
	}
	if (retryingClose) {
		const int retryDelayMs = closeRetryDelayMsFlag().load(std::memory_order_relaxed);
		if (retryDelayMs > 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(retryDelayMs));
		}
	}

	if (testConsumeCloseFailure()) {
		throw rocksdb_js::DBException("Injected database close failure");
	}
	if (!this->db) {
		return;
	}

	// Phases also go to the database's own RocksDB LOG, so a release build still
	// names the step a slow close is in. Nothing is written there after Close(),
	// which closes this logger.
	const std::shared_ptr<rocksdb::Logger> infoLog = this->db->GetDBOptions().info_log;
	const auto logPhase = [&](const std::string& phase) {
		DEBUG_LOG("%p DBDescriptor::close %s \"%s\"\n", this, phase.c_str(), this->path.c_str());
		rocksdb::Log(rocksdb::InfoLogLevel::INFO_LEVEL, infoLog, "rocksdb-js close: %s", phase.c_str());
	};

	// RocksDB does not flush on Close() (avoid_flush_during_shutdown), so this is
	// the only flush, destroy included: its files can outlive the call. A destroy
	// holds the path gate, so it does not wait out a stall, and a failed destroy
	// flush is reported after teardown rather than blocking deletion. See
	// DESIGN.md "Close does not wait for compaction".
	std::string closeError;
	rocksdb::Status status;
	bool flushedNow = false;
	if (!this->closeFlushed) {
		// Writes are drained, so every committed transaction is at or below this.
		const rocksdb::SequenceNumber flushedSequence = this->db->GetLatestSequenceNumber();
		logPhase(destroying ? "flushing (destroying)" : "flushing");
		status = testConsumeCloseFlushFailure()
			? rocksdb::Status::IOError("Injected database close flush failure")
			: this->flush(/*allowWriteStall=*/destroying);
		if (!status.ok()) {
			closeError = std::string("Failed to flush database during ") + (destroying ? "destroy: " : "close: ") + status.ToString();
			if (!destroying) {
				throw rocksdb_js::DBException(closeError);
			}
			logPhase(closeError);
		} else {
			logPhase("flushed");
			if (!this->readOnly) {
				this->recordFlushedLogPosition(flushedSequence);
			}
			this->closeFlushed = true;
			flushedNow = true;
		}
	}

	// Trigger manual compaction on all column families to reclaim space from
	// tombstones before closing -- not when destroying, which deletes them.
	// CompactRange() returns only once its manual compaction is done, so the
	// cancellation below cannot cut it short. Only the attempt that flushed runs
	// it: after the cancellation below it would fail, so a retry skips it.
	if (flushedNow && !destroying) {
		if (!this->readOnly && DBSettings::getInstance().getCompactOnClose()) {
			// Snapshot under the columns mutex; a concurrent drop can erase from
			// the map while we compact.
			std::vector<std::shared_ptr<ColumnFamilyDescriptor>> pinnedColumns;
			{
				std::lock_guard<std::mutex> columnsLock(this->columnsMutex);
				pinnedColumns.reserve(this->columns.size());
				for (const auto& [name, columnDesc] : this->columns) {
					pinnedColumns.push_back(columnDesc);
				}
			}
			logPhase("compacting (compactOnClose)");
			for (const auto& columnDesc : pinnedColumns) {
				if (columnDesc && columnDesc->column) {
					// Best-effort: a skipped compaction loses no data, so its status
					// deliberately does not become a close failure (which would
					// quarantine the path) -- see README "db.close()".
					this->compactRange(columnDesc->column.get(), nullptr, nullptr, false, nullptr);
				}
			}
		}
	}

	// Closing would leave families a failed create committed with only the base
	// options, so the save fails the close as a failed flush does, and a retry
	// tries again. A destroy only tries: it must delete the database, but it can
	// fail before the deletion and leave the files to reopen.
	{
		std::lock_guard<std::mutex> columnsLock(this->columnsMutex);
		if (this->optionsFileStale) {
			logPhase("saving the OPTIONS file");
			rocksdb::Status saveStatus = rocksdb_js::saveOptionsFile(this->db);
			if (saveStatus.ok()) {
				this->optionsFileStale = false;
			} else if (!destroying) {
				throw rocksdb_js::DBException(
					"Failed to save the OPTIONS file during close after a failed column family create: " +
					saveStatus.ToString()
				);
			}
		}
	}

	// Compaction is not needed for durability, so abort it rather than wait for
	// the backlog: running compactions observe this per key and Close() drops
	// queued ones. avoid_flush_during_shutdown (set at open) keeps this from
	// running RocksDB's own shutdown flush, which waits out any write stall.
	logPhase("cancelling background work");
	rocksdb::CancelAllBackgroundWork(this->db.get(), false);
	if (testConsumeCloseFailureAfterCancel()) {
		throw rocksdb_js::DBException("Injected database close failure after cancel");
	}

	std::unique_lock<std::mutex> txnsLock(this->txnsMutex);
	logPhase("closing " + std::to_string(this->closables.size()) + " handles");
	this->closeClosables(txnsLock);
	{
		auto& closeLatch = txnCloseDrainLatch();
		if (closeLatch.descriptor.load(std::memory_order_acquire) == this && !closeLatch.finished.load(std::memory_order_acquire)) {
			// The sweep returned with the latched close parked or still running. Keep the regression
			// from using freed RocksDB memory; it asserts the outcome instead.
			if (!closeLatch.release(closeLatch.descriptor, this, TransactionCloseDrainLatch::Missed)) {
				closeLatch.outcome.store(TransactionCloseDrainLatch::Missed, std::memory_order_release);
			}
			txnsLock.unlock();
			closeLatch.finished.wait(false, std::memory_order_acquire);
			txnsLock.lock();
		}
	}

	// Safety-net: cancel any VT locks still held by this DB after all
	// TransactionHandles have been closed. Under normal operation the
	// closable->close() calls above already call releaseIntent() + wake()
	// for every transaction; this is a defensive final pass.
	{
		auto* vt = DBSettings::getInstance().getVerificationTableRaw();
		if (vt) {
			vt->cancelForDB(this->vtEpoch);
		}
	}

	// A park can be registered on a foreign-dbId tracker (colliding VT slot;
	// see the ParkTimeout header comment), so cancelForDB() above cannot be
	// relied on to have woken everything this descriptor is waiting on.
	// ParkTimeoutRegistry::shutdown() resolves whatever is left regardless.
	this->parkTimeouts->shutdown();

	// Unregister from transaction log store registry - this will clean up stores
	// when the last descriptor for this path is closed
	if (!this->transactionLogsUnregistered) {
		logPhase("unregistering transaction logs");
		TransactionLogStoreRegistry::Unregister(this->identityPath);
		this->transactionLogsUnregistered = true;
	}

	this->transactions.clear();

	// Drop every retiring generation while the RocksDB instance exists; what
	// still fails stays on disk under its name. Their handles are destroyed
	// here, ahead of the database, because a claim can outlive the closables
	// sweep's drain timeout on the legacy libuv path.
	this->retryPendingReclaims(true);
	{
		std::lock_guard<std::mutex> columnsLock(this->columnsMutex);
		this->columns.clear();
		// The registry entry outlives this, so drop both or the inventory keeps
		// reporting families of a closed database.
		this->droppedColumns.clear();
		for (const auto& entry : this->retiring) {
			if (entry) {
				entry->column.reset();
			}
		}
		this->retiring.clear();
	}
	this->retiringCondition->notify_all();

	this->events.releaseAll();

	logPhase("closing RocksDB");
	status = this->db->Close();
	DEBUG_LOG("%p DBDescriptor::close RocksDB closed (%s) \"%s\"\n", this, status.ToString().c_str(), this->path.c_str());
	if (!status.ok() && closeError.empty()) {
		closeError = "Failed to close database: " + status.ToString();
	}
	this->db.reset();

	// The workspace lock outlives the RocksDB instance (released just above) so
	// no moment exists where a second secondary can open the workspace while
	// this instance still touches it.
	if (this->secondaryLockToken) {
		rocksdb_js::releaseFileLock(this->secondaryLockToken);
		this->secondaryLockToken = 0;
	}
	if (!closeError.empty()) {
		throw rocksdb_js::DBException(closeError);
	}
}

napi_status DBDescriptor::registerCommitCompletion(
	napi_env env,
	napi_threadsafe_function_call_js callJs,
	bool& closed,
	std::shared_ptr<CommitCompletion>& completion
) {
	if (!completion) {
		std::lock_guard<std::mutex> lock(this->commitMutex);
		closed = this->commitCompletionsClosed;
		if (closed) {
			return napi_ok;
		}
		auto& entry = this->commitCompletions[env];
		if (!entry) {
			entry = std::make_shared<CommitCompletion>();
		}
		completion = entry;
	}
	return completion->registerCommit(env, callJs, closed);
}

napi_status DBDescriptor::CommitCompletion::registerCommit(
	napi_env env,
	napi_threadsafe_function_call_js callJs,
	bool& closed
) {
	std::lock_guard<std::mutex> lock(this->completionStateMutex);
	closed = this->closed;
	if (closed) {
		return napi_ok;
	}
	if (this->tsfn == nullptr) {
		napi_value resourceName;
		napi_status status = ::napi_create_string_utf8(env, "rocksdb.commit", NAPI_AUTO_LENGTH, &resourceName);
		if (status != napi_ok) {
			return status;
		}
		// Created ref'd: this first pending commit must keep the event loop
		// alive until its completion runs.
		status = ::napi_create_threadsafe_function(
			env,
			nullptr,   // func: callJs does all the work
			nullptr,   // async_resource
			resourceName,
			0,         // unlimited queue
			1,         // initial thread count: the commit lane
			nullptr,   // finalize data
			nullptr,   // finalize cb
			nullptr,   // context
			callJs,
			&this->tsfn
		);
		if (status != napi_ok) {
			return status;
		}
	} else if (this->pending == 0) {
		// Waking from idle: keep the event loop alive until completion.
		napi_status status = ::napi_ref_threadsafe_function(env, this->tsfn);
		if (status != napi_ok) {
			return status;
		}
	}
	this->pending++;
	return napi_ok;
}

bool DBDescriptor::CommitCompletion::dispatch(void* state) {
	if (testConsumeCommitDispatchFailure()) {
		return false;
	}
	napi_status status;
	{
		std::lock_guard<std::mutex> lock(this->completionStateMutex);
		if (this->closed || this->tsfn == nullptr) {
			// Env was torn down / released; the caller drops the state.
			return false;
		}
		status = ::napi_call_threadsafe_function(this->tsfn, state, napi_tsfn_nonblocking);
		if (status == napi_ok) {
			return true;
		}
		if (status == napi_closing || status == napi_invalid_arg) {
			// Only env teardown closes the tsfn under us (we never abort it, and release()
			// sets closed first), and the failed call consumed our thread reference, so
			// release() must not release it again.
			this->closed = true;
			this->tsfn = nullptr;
			return false;
		}
	}
	// No supported runtime returns another status for an unlimited-queue tsfn (Node's Push,
	// Bun's enqueue). Treat it as env-gone so non-fatal builds stay safe.
	ROCKSDB_JS_ASSERT(false, "unexpected napi_call_threadsafe_function status for a commit completion");
	return false;
}

void DBDescriptor::CommitCompletion::finish(napi_env env) {
	std::lock_guard<std::mutex> lock(this->completionStateMutex);
	if (!this->closed && --this->pending == 0 && this->tsfn != nullptr) {
		// Idle: allow the event loop to exit.
		::napi_unref_threadsafe_function(env, this->tsfn);
	}
}

void DBDescriptor::CommitCompletion::release() {
	std::lock_guard<std::mutex> lock(this->completionStateMutex);
	this->closed = true;
	if (this->tsfn != nullptr) {
		// Queued completions are still delivered before the tsfn finalizes
		// (release, not abort); finish() then observes closed.
		::napi_release_threadsafe_function(this->tsfn, napi_tsfn_release);
		this->tsfn = nullptr;
	}
}

void DBDescriptor::releaseCommitCompletionsByEnv(napi_env env) {
	std::lock_guard<std::mutex> lock(this->commitMutex);
	auto it = this->commitCompletions.find(env);
	if (it != this->commitCompletions.end()) {
		it->second->release();
		this->commitCompletions.erase(it);
	}
}

uint64_t ParkTimeoutRegistry::schedule(
	napi_env env,
	unsigned timeoutMs,
	napi_threadsafe_function tsfn,
	std::shared_ptr<std::atomic<bool>> fired
) {
	std::lock_guard<std::mutex> lock(this->mutex);
	if (this->stopped) {
		// Descriptor already closing: the caller must resolve inline without
		// registering with the LockTracker at all (see the header comment).
		return 0;
	}
	if (!this->threadStarted) {
		try {
			this->thread = std::thread([this]() { this->runLoop(); });
		} catch (...) {
			// Thread creation failed (e.g. thread/resource exhaustion): leave
			// the flag false so the next park retries, and tell the caller to
			// resolve inline now rather than register a park nothing will
			// ever time out.
			return 0;
		}
		this->threadStarted = true;
	}
	auto entry = std::make_unique<ParkTimeout>();
	entry->id = this->nextId++;
	entry->env = env;
	entry->tsfn = tsfn;
	entry->fired = std::move(fired);
	uint64_t id = entry->id;
	auto deadlineIt = this->deadlines.emplace(
		std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs),
		id
	);
	entry->deadlineIt = deadlineIt;
	try {
		this->parks.emplace(id, std::move(entry));
	} catch (...) {
		this->deadlines.erase(deadlineIt);
		throw;
	}
	if (deadlineIt == this->deadlines.begin()) {
		// Only the new earliest deadline needs the loop re-armed (this also
		// covers waking it out of the indefinite wait when `deadlines` was
		// empty); any later one already fires within a wait it will take.
		this->cv.notify_all();
	}
	return id;
}

std::unique_ptr<ParkTimeoutRegistry::ParkTimeout> ParkTimeoutRegistry::take(uint64_t id) {
	auto it = this->parks.find(id);
	if (it == this->parks.end()) {
		return nullptr;
	}
	std::unique_ptr<ParkTimeout> owned = std::move(it->second);
	this->deadlines.erase(owned->deadlineIt);
	this->parks.erase(it);
	return owned;
}

void ParkTimeoutRegistry::resolve(ParkTimeout& park) {
	// Before the call: JS that observes this resolution must not find the park
	// still registered.
	park.wakeRegistration.cancel();
	bool expected = false;
	if (park.fired->compare_exchange_strong(expected, true)) {
		// A closing tsfn (env teardown racing this resolve) must not be
		// touched again -- napi_closing means Node may already be freeing it.
		napi_status status = ::napi_call_threadsafe_function(park.tsfn, nullptr, napi_tsfn_nonblocking);
		if (status == napi_ok) {
			::napi_release_threadsafe_function(park.tsfn, napi_tsfn_release);
		}
	}
}

void ParkTimeoutRegistry::runLoop() {
	setThreadName("rocksdb-park-timeout");
	std::unique_lock<std::mutex> lock(this->mutex);
	for (;;) {
		if (this->stopped) {
			return;
		}
		if (this->deadlines.empty()) {
			this->cv.wait(lock);
			continue;
		}
		auto now = std::chrono::steady_clock::now();
		// Copy the deadline: wait_until releases the lock while parked, during
		// which this entry can be erased (a real wake racing the timeout) and
		// the map node freed -- a bound reference into it would be a read of
		// freed memory once the wait re-checks time.
		std::chrono::steady_clock::time_point earliest = this->deadlines.begin()->first;
		if (earliest > now) {
			this->cv.wait_until(lock, earliest);
			continue;
		}
		// Fire while still holding the mutex, like CommitCompletion::dispatch,
		// to exclude env cleanup while calling each due TSFN.
		while (!this->deadlines.empty() && this->deadlines.begin()->first <= now) {
			auto deadlineIt = this->deadlines.begin();
			auto parkIt = this->parks.find(deadlineIt->second);
			this->deadlines.erase(deadlineIt);
			if (parkIt == this->parks.end()) {
				continue;
			}
			std::unique_ptr<ParkTimeout> due = std::move(parkIt->second);
			this->parks.erase(parkIt);
			ParkTimeoutRegistry::resolve(*due);
		}
	}
}

void ParkTimeoutRegistry::fire(uint64_t id) {
	std::lock_guard<std::mutex> lock(this->mutex);
	std::unique_ptr<ParkTimeout> owned = this->take(id);
	if (!owned) {
		// Already claimed by the timeout thread, releaseByEnv, or shutdown.
		return;
	}
	ParkTimeoutRegistry::resolve(*owned);
}

void ParkTimeoutRegistry::attachWakeRegistration(uint64_t id, LockTracker::WakeRegistration registration) {
	std::lock_guard<std::mutex> lock(this->mutex);
	auto it = this->parks.find(id);
	if (it != this->parks.end()) {
		it->second->wakeRegistration = std::move(registration);
	}
}

void ParkTimeoutRegistry::releaseByEnv(napi_env env) {
	std::lock_guard<std::mutex> lock(this->mutex);
	for (auto it = this->parks.begin(); it != this->parks.end();) {
		if (it->second->env != env) {
			++it;
			continue;
		}
		// Mark fired first so neither the timeout thread nor a later real
		// wake ever calls into the tsfn we're about to release -- the
		// promise's env is gone, nothing is listening for the resolve.
		bool expected = false;
		it->second->fired->compare_exchange_strong(expected, true);
		if (!expected) {
			::napi_release_threadsafe_function(it->second->tsfn, napi_tsfn_release);
		}
		this->deadlines.erase(it->second->deadlineIt);
		it = this->parks.erase(it);
	}
}

void ParkTimeoutRegistry::shutdown() {
	std::thread toJoin;
	{
		std::lock_guard<std::mutex> lock(this->mutex);
		if (this->stopped && !this->threadStarted) {
			// Already fully shut down (e.g. finishClose() already ran; this is
			// the destructor's belt-and-suspenders call) -- nothing left to do.
			return;
		}
		this->stopped = true;
		if (this->threadStarted) {
			toJoin = std::move(this->thread);
			this->threadStarted = false;
		}
		// Resolve every park still pending, under the same mutex the other
		// three methods serialize their tsfn calls on -- draining outside the
		// lock would let a concurrent releaseByEnv for a dying env observe
		// "nothing to cancel" while this is mid-call on that same env's tsfn,
		// racing Node freeing it.
		for (auto& entry : this->parks) {
			ParkTimeoutRegistry::resolve(*entry.second);
		}
		this->parks.clear();
		this->deadlines.clear();
	}
	// Notify + join outside the lock: the loop's cv.wait_until needs to
	// re-acquire the mutex to observe `stopped` and return, so joining while
	// still holding it would deadlock.
	this->cv.notify_all();
	if (toJoin.joinable()) {
		toJoin.join();
	}
}

ParkTimeoutRegistry::~ParkTimeoutRegistry() {
	this->shutdown();
}

/**
 * Registers a database resource to be closed when the descriptor is closed.
 *
 * Important: The closable must be same smart_ptr that is napi-wrapped and
 * bound to the JavaScript class counterpart.
 */
void DBDescriptor::attach(std::shared_ptr<Closable> closable) {
	std::lock_guard<std::mutex> lock(this->txnsMutex);
	this->closables[closable.get()] = std::weak_ptr<Closable>(closable);
}

/**
 * Unregisters a database resource from being closed when the descriptor is
 * closed.
 */
void DBDescriptor::detach(std::shared_ptr<Closable> closable) {
	this->detach(closable.get());
}

void DBDescriptor::detach(Closable* closable) {
	std::lock_guard<std::mutex> lock(this->txnsMutex);
	this->closables.erase(closable);
}

#define SET_DOUBLE_PROP(obj, name, value) \
	do { \
		napi_value jsValue; \
		NAPI_STATUS_THROWS(::napi_create_double(env, value, &jsValue)); \
		NAPI_STATUS_THROWS(::napi_set_named_property(env, obj, name, jsValue)); \
	} while (0)

#define SET_INT64_PROP(obj, name, value) \
	do { \
		napi_value jsValue; \
		NAPI_STATUS_THROWS(::napi_create_int64(env, value, &jsValue)); \
		NAPI_STATUS_THROWS(::napi_set_named_property(env, obj, name, jsValue)); \
	} while (0)

#define SET_HISTOGRAM_DATA_PROP(obj, name, histogram) \
	do { \
		rocksdb::HistogramData hist; \
		this->statistics->histogramData(histogram, &hist); \
		napi_value jsValue = buildHistogramDataObject(env, hist); \
		NAPI_STATUS_THROWS(::napi_set_named_property(env, obj, name, jsValue)); \
	} while (0)

napi_value buildHistogramDataObject(napi_env env, const rocksdb::HistogramData& hist) {
	napi_value obj;
	NAPI_STATUS_THROWS(::napi_create_object(env, &obj));

	SET_DOUBLE_PROP(obj, "average", hist.average);
	SET_INT64_PROP(obj, "count", hist.count);
	SET_DOUBLE_PROP(obj, "max", hist.max);
	SET_DOUBLE_PROP(obj, "median", hist.median);
	SET_DOUBLE_PROP(obj, "min", hist.min);
	SET_DOUBLE_PROP(obj, "percentile95", hist.percentile95);
	SET_DOUBLE_PROP(obj, "percentile99", hist.percentile99);
	SET_DOUBLE_PROP(obj, "standardDeviation", hist.standard_deviation);
	SET_INT64_PROP(obj, "sum", hist.sum);

	return obj;
}

napi_value DBDescriptor::getStat(napi_env env, const std::string& statName) {
	if (!this->statistics) {
		::napi_throw_error(env, nullptr, "Statistics are not enabled");
		NAPI_RETURN_UNDEFINED();
	}

	for (const auto& [ticker, name] : rocksdb::TickersNameMap) {
		if (name == statName) {
			uint64_t value = this->statistics->getTickerCount(ticker);
			napi_value result;
			NAPI_STATUS_THROWS(::napi_create_int64(env, value, &result));
			return result;
		}
	}

	for (const auto& [histogram, name] : rocksdb::HistogramsNameMap) {
		if (name == statName) {
			rocksdb::HistogramData hist;
			this->statistics->histogramData(histogram, &hist);
			return buildHistogramDataObject(env, hist);
		}
	}

	NAPI_RETURN_UNDEFINED();
}

bool DBDescriptor::getStats(napi_env env, bool all, napi_value* result) {
	if (!this->statistics) {
		return false;
	}

#undef NAPI_STATUS_THROWS
#define NAPI_STATUS_THROWS(call) NAPI_STATUS_THROWS_RVAL(call, false)

	NAPI_STATUS_THROWS(::napi_create_object(env, result));

	if (all) {
		// get all stats
		for (const auto& [ticker, name] : rocksdb::TickersNameMap) {
			napi_value value;
			NAPI_STATUS_THROWS(::napi_create_int64(env, this->statistics->getTickerCount(ticker), &value));
			napi_value key;
			NAPI_STATUS_THROWS(::napi_create_string_utf8(env, name.c_str(), name.size(), &key));
			NAPI_STATUS_THROWS(::napi_set_property(env, *result, key, value));
		}

		for (const auto& [histogram, name] : rocksdb::HistogramsNameMap) {
			rocksdb::HistogramData hist;
			this->statistics->histogramData(histogram, &hist);
			napi_value key;
			NAPI_STATUS_THROWS(::napi_create_string_utf8(env, name.c_str(), name.size(), &key));
			napi_value value = buildHistogramDataObject(env, hist);
			NAPI_STATUS_THROWS(::napi_set_property(env, *result, key, value));
		}
	} else {
		// get essential stats

		// block cache
		SET_INT64_PROP(*result, "rocksdb.block.cache.hit", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_HIT));
		SET_INT64_PROP(*result, "rocksdb.block.cache.miss", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_MISS));
		SET_INT64_PROP(*result, "rocksdb.block.cache.data.hit", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_DATA_HIT));
		SET_INT64_PROP(*result, "rocksdb.block.cache.data.miss", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_DATA_MISS));
		SET_INT64_PROP(*result, "rocksdb.block.cache.index.hit", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_INDEX_HIT));
		SET_INT64_PROP(*result, "rocksdb.block.cache.index.miss", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_INDEX_MISS));
		SET_INT64_PROP(*result, "rocksdb.block.cache.filter.hit", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_FILTER_HIT));
		SET_INT64_PROP(*result, "rocksdb.block.cache.filter.miss", this->statistics->getTickerCount(rocksdb::Tickers::BLOCK_CACHE_FILTER_MISS));

		// bloom filter
		SET_INT64_PROP(*result, "rocksdb.bloom.filter.useful", this->statistics->getTickerCount(rocksdb::Tickers::BLOOM_FILTER_USEFUL));
		SET_INT64_PROP(*result, "rocksdb.bloom.filter.full.positive", this->statistics->getTickerCount(rocksdb::Tickers::BLOOM_FILTER_FULL_POSITIVE));
		SET_INT64_PROP(*result, "rocksdb.bloom.filter.full.true.positive", this->statistics->getTickerCount(rocksdb::Tickers::BLOOM_FILTER_FULL_TRUE_POSITIVE));

		// iterators
		SET_INT64_PROP(*result, "rocksdb.db.iter.bytes.read", this->statistics->getTickerCount(rocksdb::Tickers::ITER_BYTES_READ));
		SET_INT64_PROP(*result, "rocksdb.number.reseeks.iteration", this->statistics->getTickerCount(rocksdb::Tickers::NUMBER_OF_RESEEKS_IN_ITERATION));

		// keys
		SET_INT64_PROP(*result, "rocksdb.number.keys.read", this->statistics->getTickerCount(rocksdb::Tickers::NUMBER_KEYS_READ));
		SET_INT64_PROP(*result, "rocksdb.number.keys.written", this->statistics->getTickerCount(rocksdb::Tickers::NUMBER_KEYS_WRITTEN));

		// values
		SET_INT64_PROP(*result, "rocksdb.bytes.read", this->statistics->getTickerCount(rocksdb::Tickers::BYTES_READ));
		SET_INT64_PROP(*result, "rocksdb.bytes.written", this->statistics->getTickerCount(rocksdb::Tickers::BYTES_WRITTEN));

		// memtable
		SET_INT64_PROP(*result, "rocksdb.memtable.hit", this->statistics->getTickerCount(rocksdb::Tickers::MEMTABLE_HIT));
		SET_INT64_PROP(*result, "rocksdb.memtable.miss", this->statistics->getTickerCount(rocksdb::Tickers::MEMTABLE_MISS));

		// transactions
		SET_INT64_PROP(*result, "rocksdb.txn.overhead.mutex.prepare", this->statistics->getTickerCount(rocksdb::Tickers::TXN_PREPARE_MUTEX_OVERHEAD));
		SET_INT64_PROP(*result, "rocksdb.txn.overhead.mutex.old.commit.map", this->statistics->getTickerCount(rocksdb::Tickers::TXN_OLD_COMMIT_MAP_MUTEX_OVERHEAD));
		SET_INT64_PROP(*result, "rocksdb.txn.overhead.mutex.snapshot", this->statistics->getTickerCount(rocksdb::Tickers::TXN_SNAPSHOT_MUTEX_OVERHEAD));

		// compaction
		SET_INT64_PROP(*result, "rocksdb.compact.read.bytes", this->statistics->getTickerCount(rocksdb::Tickers::COMPACT_READ_BYTES));
		SET_INT64_PROP(*result, "rocksdb.compact.write.bytes", this->statistics->getTickerCount(rocksdb::Tickers::COMPACT_WRITE_BYTES));
		SET_INT64_PROP(*result, "rocksdb.compaction.cancelled", this->statistics->getTickerCount(rocksdb::Tickers::COMPACTION_CANCELLED));
		SET_INT64_PROP(*result, "rocksdb.stall.micros", this->statistics->getTickerCount(rocksdb::Tickers::STALL_MICROS));

		// errors & i/o
		SET_INT64_PROP(*result, "rocksdb.no.file.errors", this->statistics->getTickerCount(rocksdb::Tickers::NO_FILE_ERRORS));
		SET_INT64_PROP(*result, "rocksdb.read.amp.estimate.useful.bytes", this->statistics->getTickerCount(rocksdb::Tickers::READ_AMP_ESTIMATE_USEFUL_BYTES));
		SET_INT64_PROP(*result, "rocksdb.read.amp.total.read.bytes", this->statistics->getTickerCount(rocksdb::Tickers::READ_AMP_TOTAL_READ_BYTES));

		// histogram data
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.db.get.micros", rocksdb::Histograms::DB_GET);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.db.write.micros", rocksdb::Histograms::DB_WRITE);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.db.seek.micros", rocksdb::Histograms::DB_SEEK);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.db.flush.micros", rocksdb::Histograms::FLUSH_TIME);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.db.write.stall", rocksdb::Histograms::WRITE_STALL);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.blobdb.value.size", rocksdb::Histograms::BLOB_DB_VALUE_SIZE);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.sst.read.micros", rocksdb::Histograms::SST_READ_MICROS);
		SET_HISTOGRAM_DATA_PROP(*result, "rocksdb.compaction.times.micros", rocksdb::Histograms::COMPACTION_TIME);
	}

#undef NAPI_STATUS_THROWS
#define NAPI_STATUS_THROWS(call) NAPI_STATUS_THROWS_RVAL(call, nullptr)

	return true;
}

/**
 * Adds the callback to a queue to be executed mutually exclusive and if the
 * lock is available, executes it immediately followed by any newly queued
 * callbacks. Called by `db.withLock()`.
 */
void DBDescriptor::lockCall(
	napi_env env,
	std::string& key,
	napi_value callback,
	napi_deferred deferred,
	std::shared_ptr<DBHandle> owner
) {
	bool isNewLock = false;
	std::shared_ptr<LockHandle> lockHandle;
	this->lockEnqueueCallback(
		env,        // env
		key,        // key
		callback,   // callback
		owner,      // owner
		false,      // skipEnqueueIfNewLock
		deferred,   // deferred
		&isNewLock, // [out] isNewLock
		&lockHandle // [out] lockHandle
	);

	if (!isNewLock) {
		DEBUG_LOG("%p DBDescriptor::lockCall callback queued for key:", this);
		DEBUG_LOG_KEY_LN(key);
		return;
	}

	std::lock_guard<std::mutex> lock(this->locksMutex);
	this->dispatchNextLockCallback(key, lockHandle);
}

/**
 * Enqueues a callback to be called when a lock is acquired. Called by
 * `db.tryLock()` and `DBDescriptor::lockCall()`.
 */
void DBDescriptor::lockEnqueueCallback(
	napi_env env,
	std::string& key,
	napi_value callback,
	std::shared_ptr<DBHandle> owner,
	bool skipEnqueueIfNewLock,
	napi_deferred deferred,
	bool* isNewLock,
	std::shared_ptr<LockHandle>* lockHandleOut
) {
	std::lock_guard<std::mutex> lock(this->locksMutex);
	std::shared_ptr<LockHandle> lockHandle;
	auto lockHandleIterator = this->locks.find(key);
	const bool newLock = lockHandleIterator == this->locks.end();

	if (newLock) {
		// no lock found
		DEBUG_LOG("%p DBDescriptor::lockEnqueueCallback no lock found for key:", this);
		DEBUG_LOG_KEY_LN(key);
		lockHandle = std::make_shared<LockHandle>(owner, env);
		if (isNewLock != nullptr) {
			*isNewLock = true;
		}
		if (lockHandleOut != nullptr) {
			*lockHandleOut = lockHandle;
		}
		if (skipEnqueueIfNewLock) {
			this->locks.emplace(key, lockHandle);
			DEBUG_LOG("%p DBDescriptor::lockEnqueueCallback skipping enqueue because lock already exists\n", this);
			return;
		}
	} else {
		DEBUG_LOG("%p DBDescriptor::lockEnqueueCallback lock found for key %s\n", this, key.c_str());
		lockHandle = lockHandleIterator->second;
	}

	// lock found
	napi_valuetype type;
	NAPI_STATUS_THROWS_VOID(::napi_typeof(env, callback, &type));
	if (type == napi_function) {
		napi_value resourceName;
		NAPI_STATUS_THROWS_VOID(::napi_create_string_latin1(
			env,
			"rocksdb-js.lock",
			NAPI_AUTO_LENGTH,
			&resourceName
		));

		auto callbackData = std::make_unique<std::shared_ptr<LockCallbackCompletionData>>(
			std::make_shared<LockCallbackCompletionData>(key, weak_from_this(), lockHandle, deferred, env)
		);
		napi_threadsafe_function threadsafeCallback;
		NAPI_STATUS_THROWS_VOID(::napi_create_threadsafe_function(
			env,                // env
			callback,           // func
			nullptr,            // async_resource
			resourceName,       // async_resource_name
			0,                  // max_queue_size
			1,                  // initial_thread_count
			callbackData.get(), // thread_finalize_data
			[](napi_env, void* data, void*) {
				delete static_cast<std::shared_ptr<LockCallbackCompletionData>*>(data);
			},
			callbackData.get(), // context
			lockCallbackCallJs, // call_js_cb
			&threadsafeCallback // [out] callback
		));

		// Must stay ref'd: see "Pending-wake threadsafe functions" in DESIGN.md.
		DEBUG_LOG("%p DBDescriptor::lockEnqueueCallback enqueuing callback %p\n", this, threadsafeCallback);

		auto completion = *callbackData.release(); // owned by the TSFN finalizer now
		try {
			lockHandle->threadsafeCallbacks.push(LockCallback(threadsafeCallback, env, std::move(completion)));
		} catch (...) {
			::napi_release_threadsafe_function(threadsafeCallback, napi_tsfn_release);
			throw;
		}
	}
	if (newLock) {
		this->locks.emplace(key, lockHandle);
	}
}

/**
 * Checks if a lock exists for the given key. Called by `db.hasLock()`.
 */
bool DBDescriptor::lockExistsByKey(std::string& key) {
	std::lock_guard<std::mutex> lock(this->locksMutex);
	auto lockHandle = this->locks.find(key);
	bool exists = lockHandle != this->locks.end();
	DEBUG_LOG("%p DBDescriptor::hasLock %s lock for key \"%s\"\n", this, exists ? "found" : "not found", key.c_str());
	return exists;
}

/**
 * Releases a lock by key. Called by `db.unlock()`.
 */
bool DBDescriptor::lockReleaseByKey(std::string& key) {
	// The callbacks are called while `locksMutex` is held: a worker env whose
	// callback is queued here can be torn down concurrently, and its cleanup hook
	// (`releaseLockCallbacksByEnv`) takes the same mutex, so it either removes the
	// callback before this call or waits until the call has returned -- Node
	// cannot free the tsfn out from under `napi_call_threadsafe_function`.
	// Calling a tsfn only enqueues onto its env's loop, so nothing re-enters here.
	std::lock_guard<std::mutex> lock(this->locksMutex);
	auto lockHandle = this->locks.find(key);

	if (lockHandle == this->locks.end()) {
		// no lock found
		DEBUG_LOG("%p DBDescriptor::lockReleaseByKey no lock found\n", this);
		return false;
	}

	// lock found, remove it
	std::queue<LockCallback> threadsafeCallbacks = std::move(lockHandle->second->threadsafeCallbacks);
	DEBUG_LOG("%p DBDescriptor::lockReleaseByKey removing lock\n", this);
	this->locks.erase(key);

	DEBUG_LOG("%p DBDescriptor::lockReleaseByKey calling %zu unlock callbacks\n", this, threadsafeCallbacks.size());

	// call the callbacks in order, but stop if any callback fails
	while (!threadsafeCallbacks.empty()) {
		auto lockCallback = threadsafeCallbacks.front();
		threadsafeCallbacks.pop();
		DEBUG_LOG("%p DBDescriptor::lockReleaseByKey calling callback %p\n", this, lockCallback.callback);
		napi_status status = ::napi_call_threadsafe_function(lockCallback.callback, nullptr, napi_tsfn_blocking);
		if (status == napi_closing) {
			continue;
		}
		::napi_release_threadsafe_function(lockCallback.callback, napi_tsfn_release);
	}

	return true;
}

/**
 * Env-cleanup hook (see `Binding::Init`): a worker that is terminated never
 * closes its handles in order, so an unlock callback it queued on a lock held
 * by another env would still be called by that env's `unlock()` after Node has
 * freed the tsfn -- on Node 22 that aborts the process (rocksdb-js#848). Drop
 * such callbacks under `locksMutex`, the same mutex the release paths hold
 * while calling, so a call that already started completes before the tsfn goes.
 */
void DBDescriptor::releaseLockCallbacksByEnv(napi_env env) {
	std::lock_guard<std::mutex> lock(this->locksMutex);
	for (auto it = this->locks.begin(); it != this->locks.end();) {
		auto entry = it++;
		auto lockHandle = entry->second;
		std::queue<LockCallback> kept;
		while (!lockHandle->threadsafeCallbacks.empty()) {
			LockCallback lockCallback = lockHandle->threadsafeCallbacks.front();
			lockHandle->threadsafeCallbacks.pop();
			if (lockCallback.env == env) {
				DEBUG_LOG("%p DBDescriptor::releaseLockCallbacksByEnv dropping callback %p of dying env\n", this, lockCallback.callback);
				::napi_release_threadsafe_function(lockCallback.callback, napi_tsfn_release);
			} else {
				kept.push(lockCallback);
			}
		}
		lockHandle->threadsafeCallbacks = std::move(kept);
		if (lockHandle->activeCall && lockHandle->activeCall->env == env) {
			lockHandle->activeCall->completed.store(true);
			lockHandle->activeCall.reset();
			lockHandle->isRunning.store(false);
			this->dispatchNextLockCallback(entry->first, lockHandle);
		}
	}
}

/**
 * Releases all locks owned by the given handle. Called by `db.close()`.
 */
void DBDescriptor::lockReleaseByOwner(DBHandle* owner) {
	std::set<napi_threadsafe_function> threadsafeCallbacks;

	// Held across the calls for the same reason as lockReleaseByKey.
	std::lock_guard<std::mutex> lock(this->locksMutex);
	DEBUG_LOG("%p DBDescriptor::lockReleaseByOwner checking %zu locks if they are owned handle %p\n", this, this->locks.size(), owner);
	for (auto it = this->locks.begin(); it != this->locks.end();) {
		auto lockOwner = it->second->owner.lock();
		if (!lockOwner || lockOwner.get() == owner) {
			DEBUG_LOG("%p DBDescriptor::lockReleaseByOwner found lock %p with %zu callbacks\n", this, it->second.get(), it->second->threadsafeCallbacks.size());
			// move all callbacks from the queue
			while (!it->second->threadsafeCallbacks.empty()) {
				threadsafeCallbacks.insert(it->second->threadsafeCallbacks.front().callback);
				it->second->threadsafeCallbacks.pop();
			}
			it = this->locks.erase(it);
		} else {
			++it;
		}
	}

	DEBUG_LOG("%p DBDescriptor::lockReleaseByOwner calling %zu unlock callbacks\n", this, threadsafeCallbacks.size());

	// call the callbacks in order, but stop if any callback fails
	for (auto& callback : threadsafeCallbacks) {
		DEBUG_LOG("%p DBDescriptor::lockReleaseByOwner calling callback %p\n", this, callback);
		napi_status status = ::napi_call_threadsafe_function(callback, nullptr, napi_tsfn_blocking);
		if (status == napi_closing) {
			continue;
		}
		::napi_release_threadsafe_function(callback, napi_tsfn_release);
	}
}

/**
 * Creates a new DBDescriptor.
 */
std::shared_ptr<DBDescriptor> DBDescriptor::open(
	const std::string& path, const std::string& identityPath, const DBOptions& options
) {
	bool parallelValidation = false;
	uint32_t occLockBuckets = 0;
	std::string name = options.name.empty() ? "default" : options.name;
	DEBUG_LOG("DBDescriptor::open Opening \"%s\" (column family: \"%s\", read-only: %s)\n", path.c_str(), name.c_str(), options.readOnly ? "true" : "false");

	// Before any real work: a writable open must not adopt transaction log
	// stores a read-only open loaded without tail recovery (see the method's
	// header comment for why this cannot live inside Register).
	TransactionLogStoreRegistry::EnsureWritableRegistrationSafe(identityPath, options.readOnly);

	const OpenSettings settings = DBSettings::getInstance().snapshotForOpen(!options.noBlockCache);

	// set the database options
	rocksdb::Options dbOptions;
	// we could also consider some testing around using atomic_flush
	dbOptions.atomic_flush = true; // this is necessary in order to ensure that we can track full flush jobs back to the corresponding sequence numbers
	// finishClose() and ~DBDescriptor() own the close-time flush; RocksDB's would
	// wait out a write stall even with empty memtables (see DESIGN.md).
	dbOptions.avoid_flush_during_shutdown = true;
	dbOptions.comparator = rocksdb::BytewiseComparator();
	dbOptions.create_if_missing = !options.readOnly;
	dbOptions.create_missing_column_families = !options.readOnly;
	dbOptions.db_write_buffer_size = options.dbWriteBufferSize;
	// Attach the process-wide WriteBufferManager (if configured) so memtable
	// memory is bounded across all DBs in this process. With cost_to_cache,
	// active memtables share the block cache pool — the cache shrinks during
	// write bursts and reclaims room as memtables flush.
	rocksdb::WriteBufferManager* attachedWriteBufferManager = settings.writeBufferManager.get();
	if (attachedWriteBufferManager) {
		dbOptions.write_buffer_manager = settings.writeBufferManager;
	}
	dbOptions.IncreaseParallelism(options.parallelismThreads);
	// Bound how many table files RocksDB holds open: with the RocksDB default
	// (-1, every SST open forever) compaction lag under sustained ingest can
	// run the process out of fds (HarperFast/harper#1785 environment).
	dbOptions.max_open_files = options.maxOpenFiles == 0
		? deriveMaxOpenFiles(getEffectiveOpenFileLimit())
		: options.maxOpenFiles;
	dbOptions.keep_log_file_num = 5; // these are informational log files that clutter up the database directory
	// Explicit narrowing: RocksDB's field is size_t; the value is validated
	// <= MAX_SAFE_INTEGER at parse time, and a >4GB info-log cap (only reachable
	// on a 32-bit build) is nonsensical, so the cast is safe and silences
	// -Wshorten-64-to-32. Bounds each retained log file's size (see db_options.h).
	dbOptions.max_log_file_size = static_cast<size_t>(options.maxLogFileSize);
	if (options.infoLogLevel.has_value()) {
		dbOptions.info_log_level = static_cast<rocksdb::InfoLogLevel>(*options.infoLogLevel);
	}
	dbOptions.persist_user_defined_timestamps = true;
	if (options.adviseRandomOnOpen.has_value()) {
		dbOptions.advise_random_on_open = *options.adviseRandomOnOpen;
	}
	if (options.enableStats) {
		dbOptions.statistics = rocksdb::CreateDBStatistics();
		dbOptions.statistics->set_stats_level(static_cast<rocksdb::StatsLevel>(options.statsLevel));
	} else {
		dbOptions.statistics = nullptr;
	}

	// Base options shared by every column family. Compression is applied per CF
	// below so opening one family cannot restamp another's algorithm.
	auto cfOptions = buildColumnFamilyOptions(
		options, attachedWriteBufferManager, settings.writeBufferManagerBudget, settings.blockCache
	);

	// One factory for every column family, because RocksDB opens all existing
	// families below and a family's factory cannot be set afterwards. A
	// read-only or secondary instance never compacts.
	std::shared_ptr<RecordCompactionFilterFactory> compactionFilterFactory;
	if (options.compactionFilter && !options.readOnly && options.secondaryPath.empty()) {
		compactionFilterFactory = std::make_shared<RecordCompactionFilterFactory>();
		cfOptions.compaction_filter_factory = compactionFilterFactory;
		// With a filter installed RocksDB changes this option's default from off
		// to 30 days, which would rewrite every file of every family, including
		// the ones with no rules.
		cfOptions.periodic_compaction_seconds = 0;
	}

	// Shared listener state, created BEFORE DB::Open so a background error fired
	// during open has a valid, race-free target (the descriptor does not exist
	// yet). The descriptor is published into it once constructed, transferring any
	// error captured mid-open (HarperFast/rocksdb-js#754).
	auto listenerState = std::make_shared<DBEventListenerState>();
	auto eventListener = std::make_shared<TransactionLogEventListener>(listenerState, compactionFilterFactory);
	dbOptions.listeners.push_back(eventListener);

	// prepare the column family stuff - first check if database exists
	std::vector<rocksdb::ColumnFamilyDescriptor> cfDescriptors;
	std::vector<std::string> columnFamilyNames;

	// try to list existing column families
	DEBUG_LOG("DBDescriptor::open Listing column families for \"%s\"\n", path.c_str());
	rocksdb::Status listStatus = rocksdb::DB::ListColumnFamilies(rocksdb::DBOptions(), identityPath, &columnFamilyNames);
	if (listStatus.ok() && !columnFamilyNames.empty()) {
		// Database exists. Compression is per-CF: opening one column family must
		// not change another's algorithm, and RocksDB requires opening every CF
		// at once with the options we supply (it does not restore persisted
		// per-CF options on its own). So preserve each CF's persisted compression,
		// and apply the caller's request ONLY to the target CF (options.name), and
		// only when it was explicitly requested — the LZ4 default must never
		// override an existing CF's stored algorithm (a plain reopen inherits it).
		//
		// `compressionForAllColumnFamilies` opts out of that per-CF preservation:
		// the explicit request is applied to every family instead, which is how a
		// caller expresses "this database uses one codec" for families it never
		// names (see db_options.h).
		std::unordered_map<std::string, PersistedColumnFamilyOptions> persisted;
		rocksdb::Status persistedStatus = loadPersistedColumnFamilyOptions(identityPath, persisted);
		if (!persistedStatus.ok()) {
			// The DB exists (we just listed its column families), so a missing or
			// unparseable OPTIONS file is NOT the fresh-DB case — we cannot recover
			// each CF's persisted settings, and opening them with the base
			// defaults would silently restamp the non-target CFs. Fail loudly.
			throw rocksdb_js::DBException(
				"Failed to load persisted column family options for \"" + path +
				"\": " + persistedStatus.ToString()
			);
		}
		for (const auto& cfName : columnFamilyNames) {
			DEBUG_LOG("DBDescriptor::open Opening column family \"%s\"\n", cfName.c_str());
			rocksdb::ColumnFamilyOptions cfo = cfOptions;
			auto it = persisted.find(cfName);
			if (it != persisted.end()) {
				cfo.compression = it->second.compression;
				cfo.blob_compression_type = it->second.blobCompression;
				cfo.compression_opts = it->second.compressionOpts;
			}
			const bool isTarget = cfName == name;
			if (!isTarget || options.readOnly) {
				applyBlobOptions(cfo, std::nullopt);
				// WAL recovery and compaction can write to a family before its own open
				// applies its minBlobSize. A reader writes nothing, and blob files on
				// there would make OpenDB compare a blob codec that reader never uses.
				if (it != persisted.end() && !options.readOnly) {
					cfo.enable_blob_files = it->second.enableBlobFiles;
					cfo.min_blob_size = it->second.minBlobSize;
					cfo.blob_garbage_collection_age_cutoff = it->second.blobGcAgeCutoff;
				}
			}
			if ((isTarget || options.compressionForAllColumnFamilies) && options.compression &&
				options.compressionExplicit) {
				applyCompression(cfo, *options.compression, options.compressionLevel);
			}
			cfDescriptors.emplace_back(cfName, cfo);
		}
	} else {
		// An implicitly created `default` must not inherit the compression or
		// minBlobSize requested for another column family.
		DEBUG_LOG("DBDescriptor::open Database doesn't exist or no column families found, using default\n");
		rocksdb::ColumnFamilyOptions cfo = cfOptions;
		if (name == rocksdb::kDefaultColumnFamilyName) {
			if (options.compression) {
				applyCompression(cfo, *options.compression, options.compressionLevel);
			}
		} else {
			applyBlobOptions(cfo, std::nullopt);
		}
		cfDescriptors = { rocksdb::ColumnFamilyDescriptor(rocksdb::kDefaultColumnFamilyName, cfo) };
	}

	// Releases the secondary workspace lock on any throw between acquisition
	// and its ownership transfer to the descriptor below. Declared BEFORE the
	// db shared_ptr so reverse destruction destroys the RocksDB instance first
	// — the lock must never be released while the secondary still touches its
	// workspace.
	struct SecondaryLockGuard {
		uint32_t token = 0;
		~SecondaryLockGuard() {
			if (token) {
				rocksdb_js::releaseFileLock(token);
			}
		}
	} secondaryLock;

	std::vector<rocksdb::ColumnFamilyHandle*> cfHandles;
	std::shared_ptr<rocksdb::DB> db;
	std::unordered_map<std::string, std::shared_ptr<ColumnFamilyDescriptor>> columns;

	if (!options.secondaryPath.empty()) {
		// RocksDB requires every table (and blob) file opened and held for the
		// life of each version — the held fds are what make the primary's file
		// deletions safe — so the bounded default is overridden unconditionally
		// (Database::Open already rejected an explicit conflicting request).
		dbOptions.max_open_files = -1;

		// The workspace must be neither the primary's data directory nor nested
		// inside it: the lock file and the secondary's info-LOG rotation would
		// land among the primary's files, and destroy()'s remove_all(path)
		// would delete a live secondary's workspace under it. Both sides are
		// already resolved by Database::Open, so differently-spelled aliases and
		// symlinked parents are caught.
		if (rocksdb_js::isPathWithin(identityPath, options.secondaryPath)) {
			throw rocksdb_js::DBException(
				"secondaryPath must be a separate directory outside the database path \"" + path + "\""
			);
		}

		// The secondary's workspace is created here (missing parents included);
		// RocksDB itself creates its files inside it but a clearer error belongs
		// to the path the caller actually passed.
		std::error_code createError;
		std::filesystem::create_directories(options.secondaryPath, createError);
		if (createError) {
			throw rocksdb_js::DBException(
				"Failed to create secondary path \"" + options.secondaryPath + "\": " + createError.message()
			);
		}

		// A workspace is exclusive to ONE secondary instance, and RocksDB does
		// not enforce that itself (a second OpenAsSecondary on the same
		// workspace succeeds — see test/native/secondary_blob_test.cc), so a
		// kernel advisory lock does, across processes and containers sharing a
		// volume. The registry key already covers in-process sharing: the same
		// primary + workspace reuses this descriptor and never re-acquires.
		secondaryLock.token = rocksdb_js::tryAcquireFileLock(
			(std::filesystem::path(options.secondaryPath) / ".secondary.lock").string()
		);
		if (secondaryLock.token == 0) {
			throw rocksdb_js::DBException(
				"secondaryPath \"" + options.secondaryPath + "\" is locked by another secondary "
															 "instance; each secondary requires its own workspace directory"
			);
		}

		std::unique_ptr<rocksdb::DB> rdb;
		DEBUG_LOG("DBDescriptor::open Opening secondary db for \"%s\" (secondary path \"%s\")\n", path.c_str(), options.secondaryPath.c_str());
		rocksdb::Status status = rocksdb::DB::OpenAsSecondary(dbOptions, identityPath, options.secondaryPath, cfDescriptors, &cfHandles, &rdb);
		if (!status.ok()) {
			DEBUG_LOG("DBDescriptor::open Failed to open secondary db for \"%s\": %s\n", path.c_str(), status.ToString().c_str());
			// The initial replay is point-in-time tolerant (a missing file makes
			// it fall back to the last fully-present version rather than fail —
			// covered in test/secondary.test.ts), so this classification is a
			// safety net for shapes that still error, not the expected path.
			if (rocksdb_js::isMissingSstOpenRace(status, identityPath)) {
				throw rocksdb_js::DBException(
					"ERR_CONCURRENT_COMPACTION",
					"Secondary open failed: a file this open needed was already gone when it tried to "
					"read it. If the primary is live, it removed the file (compaction, blob GC, or "
					"flush) mid-open and the database is not corrupt — retry the open. If the primary "
					"is not running, the file is genuinely missing. (" +
						status.ToString() + ")"
				);
			}
			throw rocksdb_js::DBException(
				"Failed to open database \"" + path + "\" as secondary (secondary path \"" +
				options.secondaryPath + "\"): " + status.ToString()
			);
		}
		DEBUG_LOG("DBDescriptor::open Opened secondary db for \"%s\"\n", path.c_str());
		db = std::shared_ptr<rocksdb::DB>(rdb.release(), DBDeleter{});
	} else if (options.readOnly) {
		std::unique_ptr<rocksdb::DB> rdb;
		DEBUG_LOG("DBDescriptor::open Opening readonly db for \"%s\"\n", path.c_str());
		rocksdb::Status status = rocksdb::DB::OpenForReadOnly(dbOptions, identityPath, cfDescriptors, &cfHandles, &rdb);
		if (!status.ok()) {
			DEBUG_LOG("DBDescriptor::open Failed to open readonly db for \"%s\": %s\n", path.c_str(), status.ToString().c_str());
			// A missing SST is NOT the corruption RocksDB's wording claims: a
			// read-only open replays the MANIFEST and then opens each file it
			// names holding no reference on any of them, so a compaction in a
			// process actively writing this database can unlink an input file
			// between those steps. Report the race as itself — never as MANIFEST
			// corruption, and never as the database not existing.
			if (rocksdb_js::isMissingSstOpenRace(status, identityPath)) {
				throw rocksdb_js::DBException(
					"ERR_CONCURRENT_COMPACTION",
					"Read-only open failed: a file this open needed was already gone when it tried to "
					"read it. If another process is actively writing this database, a concurrent "
					"compaction, blob GC, or flush removed the file and the database is not corrupt — "
					"retry the open, or open as a secondary (secondaryPath) to follow a live database. "
					"If nothing is writing this database, the file is genuinely missing. (" +
						status.ToString() + ")"
				);
			}
			if (status.IsIOError()) {
				DEBUG_LOG("DBDescriptor::open IOError: %s\n", status.ToString().c_str());
				throw rocksdb_js::DBException("Database does not exist");
			}
			throw rocksdb_js::DBException(status.ToString());
		}
		DEBUG_LOG("DBDescriptor::open Opened readonly db for \"%s\"\n", path.c_str());
		db = std::shared_ptr<rocksdb::DB>(rdb.release(), DBDeleter{});
	} else if (options.mode == DBMode::Pessimistic) {
		rocksdb::TransactionDBOptions txndbOptions;
		txndbOptions.default_lock_timeout = 10000;
		txndbOptions.transaction_lock_timeout = 10000;

		rocksdb::TransactionDB* rdb;
		DEBUG_LOG("DBDescriptor::open Opening pessimistic transaction db for \"%s\"\n", path.c_str());
		rocksdb::Status status = rocksdb::TransactionDB::Open(dbOptions, txndbOptions, identityPath, cfDescriptors, &cfHandles, &rdb);
		if (!status.ok()) {
			DEBUG_LOG("DBDescriptor::open Failed to open pessimistic transaction db for \"%s\": %s\n", path.c_str(), status.ToString().c_str());
			throwIfDatabaseLocked(status);
			throw rocksdb_js::DBException(status.ToString());
		}
		DEBUG_LOG("DBDescriptor::open Opened pessimistic transaction db for \"%s\"\n", path.c_str());
		db = std::shared_ptr<rocksdb::DB>(rdb, DBDeleter{});
	} else {
		rocksdb::OptimisticTransactionDBOptions occOptions;
		occOptions.occ_lock_buckets = settings.occLockBucketCount;
		occOptions.validate_policy = settings.occValidateSerial ? rocksdb::OccValidationPolicy::kValidateSerial
																: rocksdb::OccValidationPolicy::kValidateParallel;
		occLockBuckets = settings.occLockBucketCount;
		parallelValidation = occOptions.validate_policy == rocksdb::OccValidationPolicy::kValidateParallel;
		rocksdb::OptimisticTransactionDB* rdb;
		DEBUG_LOG("DBDescriptor::open Opening optimistic transaction db for \"%s\"\n", path.c_str());
		rocksdb::Status status = rocksdb::OptimisticTransactionDB::Open(dbOptions, occOptions, identityPath, cfDescriptors, &cfHandles, &rdb);
		if (!status.ok()) {
			DEBUG_LOG("DBDescriptor::open Failed to open optimistic transaction db for \"%s\": %s\n", path.c_str(), status.ToString().c_str());
			throwIfDatabaseLocked(status);
			throw rocksdb_js::DBException(status.ToString());
		}
		DEBUG_LOG("DBDescriptor::open Opened optimistic transaction db for \"%s\"\n", path.c_str());
		db = std::shared_ptr<rocksdb::DB>(rdb, DBDeleter{});
	}

	if (compactionFilterFactory) {
		compactionFilterFactory->attach(db->GetRootDB());
	}

	for (size_t n = 0; n < cfHandles.size(); ++n) {
		auto column = std::shared_ptr<rocksdb::ColumnFamilyHandle>(cfHandles[n]);
		auto columnDescriptor = std::make_shared<ColumnFamilyDescriptor>(
			column, cfDescriptors[n].name, db->GetOptions(column.get()).max_write_buffer_size_to_maintain
		);
		columns[cfDescriptors[n].name] = columnDescriptor;
	}
	const std::vector<std::string> names = rocksdb_js::columnFamiliesToCreate(
		name,
		options.createColumnFamilies,
		[&](const std::string& family) { return columns.find(family) == columns.end(); }
	);
	if (!names.empty()) {
		// Same message as DBRegistry::OpenDB's already-open path — a read-only
		// or secondary instance cannot create the missing family, and RocksDB's
		// own NotSupported wording would bury which family was asked for.
		if (options.readOnly) {
			throw rocksdb_js::DBException(
				"Column family \"" + names[0] + "\" not found: cannot create column family in read-only mode"
			);
		}
		auto cfo = cfOptions;
		if (options.compression) {
			applyCompression(cfo, *options.compression, options.compressionLevel);
		}
		std::vector<std::shared_ptr<rocksdb::ColumnFamilyHandle>> created;
		rocksdb::Status createStatus;
		std::exception_ptr createException;
		try {
			createStatus =
				rocksdb_js::createRocksDBColumnFamilies(db, names, cfo, options.mode == DBMode::Optimistic, created);
		} catch (...) {
			// A throw after a family's MANIFEST edit leaves it out of OPTIONS too.
			createException = std::current_exception();
		}
		if (createException || !createStatus.ok()) {
			rocksdb::Status saveStatus;
			try {
				saveStatus = rocksdb_js::saveOptionsFile(db);
			} catch (const std::exception& error) {
				saveStatus = rocksdb::Status::Aborted(error.what());
			} catch (...) {
				saveStatus = rocksdb::Status::Aborted();
			}
			if (createException && saveStatus.ok()) {
				std::rethrow_exception(createException);
			}
			std::string message = createStatus.ToString();
			if (createException) {
				try {
					std::rethrow_exception(createException);
				} catch (const std::exception& error) {
					message = error.what();
				} catch (...) {
					message = "Failed to create the column families";
				}
			}
			if (!saveStatus.ok()) {
				message += "; the OPTIONS file could not be saved (" + saveStatus.ToString() +
					"), so column families this open created that the last saved OPTIONS file does not list reopen with the " +
					"database's base options";
			}
			throw rocksdb_js::DBException(message);
		}
		for (const std::shared_ptr<rocksdb::ColumnFamilyHandle>& column : created) {
			auto columnDescriptor = std::make_shared<ColumnFamilyDescriptor>(
				column, column->GetName(), db->GetOptions(column.get()).max_write_buffer_size_to_maintain
			);
			columns[column->GetName()] = columnDescriptor;
		}
	}

	warnIfHistoryExceedsWriteBufferBudget(
		path,
		cfOptions.max_write_buffer_size_to_maintain,
		columns.size(),
		options.readOnly,
		dbOptions.write_buffer_manager
	);

	DEBUG_LOG("DBDescriptor::open Creating DBDescriptor for \"%s\"\n", path.c_str());
	auto descriptor = std::shared_ptr<DBDescriptor>(new DBDescriptor(path, identityPath, options, cfOptions, db, attachedWriteBufferManager, std::move(columns), dbOptions.statistics, settings.commitThreads));
	descriptor->parallelValidation = parallelValidation;
	descriptor->occLockBuckets = occLockBuckets;
	descriptor->compactionFilterFactory = std::move(compactionFilterFactory);
	descriptor->secondaryLockToken = secondaryLock.token;
	secondaryLock.token = 0;

	// Publish the descriptor into the shared listener state (guarded), so flush
	// callbacks can reach it and any background error captured during open is
	// transferred to it now.
	descriptor->eventListenerState = listenerState;
	listenerState->publishDescriptor(descriptor.get());

	// Register with the transaction log store registry
	TransactionLogStoreConfig logConfig;
	logConfig.transactionLogsPath = options.transactionLogsPath;
	logConfig.transactionLogsDisplayPath = options.transactionLogsDisplayPath;
	logConfig.transactionLogMaxAgeThreshold = options.transactionLogMaxAgeThreshold;
	logConfig.transactionLogMaxSize = options.transactionLogMaxSize;
	logConfig.transactionLogRetentionMs = std::chrono::milliseconds(options.transactionLogRetentionMs);
	TransactionLogStoreRegistry::Register(descriptor->identityPath, logConfig);
	// After RocksDB holds the database lock, so an open that loses it has not touched a live
	// writer's policies, and before discovery, which loads each store and runs its retention.
	TransactionLogPolicyUndo keptPolicies;
	if (!options.readOnly) {
		keptPolicies = TransactionLogStoreRegistry::AdmitPolicies(
			descriptor->identityPath, options.transactionLogPolicies, TransactionLogPolicyAdmission::KeepForDiscovery
		);
	}
	try {
		TransactionLogStoreRegistry::DiscoverStores(
			descriptor->identityPath, options.readOnly, options.transactionLogRetentionMs == 0
		);
		TransactionLogStoreRegistry::SeedTimestampFloor(
			descriptor->identityPath, options.timestampFloorLog, options.readOnly
		);
	} catch (...) {
		// A registry entry another handle keeps alive must not keep this refused open's entries.
		TransactionLogStoreRegistry::RetractPolicies(descriptor->identityPath, keptPolicies);
		throw;
	}

	return descriptor;
}

/**
 * Adds a transaction to the registry.
 */
void DBDescriptor::transactionAdd(std::shared_ptr<TransactionHandle> txnHandle) {
	auto id = txnHandle->id;
	std::lock_guard<std::mutex> lock(this->txnsMutex);
	this->transactions.emplace(id, txnHandle);
	this->closables[txnHandle.get()] = std::weak_ptr<Closable>(txnHandle);
}

/**
 * Retrieves a transaction from the registry. Reads none of the handle's fields:
 * the caller may not own it (see `lookupOwnedTransaction`).
 */
std::shared_ptr<TransactionHandle> DBDescriptor::transactionGet(uint64_t id) {
	std::lock_guard<std::mutex> lock(this->txnsMutex);
	auto it = this->transactions.find(id);
	return it != this->transactions.end() ? it->second : nullptr;
}

/**
 * Removes a transaction from the registry.
 */
void DBDescriptor::transactionRemoveLocked(const std::shared_ptr<TransactionHandle>& txnHandle) {
	this->closables.erase(txnHandle.get());

	auto it = this->transactions.find(txnHandle->id);
	if (it != this->transactions.end()) {
		if (it->second != txnHandle) {
			DEBUG_LOG("%p DBDescriptor::transactionRemoveLocked txnId %llu mismatch! expected %p, got %p\n", this, (unsigned long long)txnHandle->id, it->second.get(), txnHandle.get());
		}
		this->transactions.erase(it);
	}
}

void DBDescriptor::collectTransactions(std::vector<std::shared_ptr<TransactionHandle>>& transactions) {
	std::lock_guard<std::mutex> lock(this->txnsMutex);
	for (auto& [_id, txnHandle] : this->transactions) {
		if (txnHandle) {
			transactions.push_back(txnHandle);
		}
	}
}

/**
 * Closes every registered transaction created on `env`.
 * See the header for why this is env-scoped rather than part of
 * DBHandle::close().
 */
void DBDescriptor::closeTransactionsByEnv(napi_env env) {
	// Collect matches under the mutex, close outside it: close() leaves the
	// registry, which re-takes txnsMutex, and may block in
	// waitForAsyncWorkCompletion() draining an execute still running on the
	// commit thread.
	std::vector<std::shared_ptr<TransactionHandle>> toClose;
	{
		std::lock_guard<std::mutex> lock(this->txnsMutex);
		for (auto& [id, txnHandle] : this->transactions) {
			if (txnHandle && txnHandle->ownerEnv == env) {
				toClose.push_back(txnHandle);
			}
		}
	}

	for (auto& txnHandle : toClose) {
		DEBUG_LOG("%p DBDescriptor::closeTransactionsByEnv closing transaction %llu (env=%p)\n", this, (unsigned long long)txnHandle->id, env);
		txnHandle->close();
	}
}

void TransactionRegistryLink::remove(const std::shared_ptr<TransactionHandle>& txnHandle) {
	std::lock_guard<std::mutex> lock(this->mutex);
	if (this->descriptor) {
		this->descriptor->transactionRemoveLocked(txnHandle);
	}
}

void TransactionRegistryLink::detach() {
	std::lock_guard<std::mutex> lock(this->mutex);
	this->descriptor = nullptr;
}

/**
 * Releases the `logRefs` of every attached DBHandle created on `env`. See the
 * header for why this is env-scoped rather than part of DBHandle::close().
 * Calls `releaseEnvRefs(env)` on every attached closable (not just
 * DBHandles) -- this binary builds with `-fno-rtti`, so there is no cheap way
 * to filter to DBHandle instances before the call; every other closable's
 * override is a no-op (see core/closable.h).
 */
void DBDescriptor::releaseLogRefsByEnv(napi_env env) {
	std::vector<std::shared_ptr<Closable>> closables;
	{
		std::lock_guard<std::mutex> lock(this->txnsMutex);
		closables.reserve(this->closables.size());
		for (auto& [ptr, weakClosable] : this->closables) {
			if (auto closable = weakClosable.lock()) {
				closables.push_back(std::move(closable));
			}
		}
	}

	for (auto& closable : closables) {
		closable->releaseEnvRefs(static_cast<void*>(env));
	}
}

/**
 * Generates the next unique transaction ID for this database.
 */
uint64_t DBDescriptor::transactionGetNextId() {
	return ++this->nextTransactionId;
}

std::shared_ptr<ColumnFamilyDescriptor> DBDescriptor::findRetiringLocked(const std::string& columnName) {
	for (const auto& entry : this->retiring) {
		if (entry && entry->name == columnName) {
			return entry;
		}
	}
	return nullptr;
}

rocksdb::Status DBDescriptor::retireColumnFamily(
	const std::shared_ptr<ColumnFamilyDescriptor>& column,
	bool& retiredNow
) {
	retiredNow = false;
	if (!column) {
		return rocksdb::Status::InvalidArgument("Column family is not open");
	}
	if (this->readOnly) {
		// RocksDB's own wording for a read-only DropColumnFamily, returned
		// before any registry mutation so a read-only handle cannot hide a
		// family it could never drop.
		return rocksdb::Status::NotSupported("Not supported operation in read only mode");
	}

	bool reclaimNow = false;
	bool stillRetiring = false;
	{
		std::lock_guard<std::mutex> lock(this->columnsMutex);
		auto it = this->columns.find(column->name);
		if (it == this->columns.end() || it->second != column) {
			// Already retired by another handle (retry its physical drop and
			// report the outcome), or a stale handle to a generation a recreated
			// family has replaced (no-op).
			stillRetiring = this->findRetiringLocked(column->name) == column;
			DEBUG_LOG("%p DBDescriptor::retireColumnFamily column \"%s\" %s\n", this, column->name.c_str(),
				stillRetiring ? "retrying reclaim" : (it == this->columns.end() ? "not registered" : "already replaced"));
		} else {
			// Allocations precede publication so a failure leaves the generation
			// registered and droppable.
			this->retiring.reserve(this->retiring.size() + 1);
			const bool trackForInventory = this->attachedWriteBufferManager != nullptr;
			if (trackForInventory) {
				std::erase_if(this->droppedColumns, [](const DroppedColumnFamily& dropped) {
					return dropped.descriptor.expired();
				});
				this->droppedColumns.reserve(this->droppedColumns.size() + 1);
			}
			this->writeStallDebounce.forget(column->name);

			if (!column->lifetime.retire(reclaimNow)) {
				return rocksdb::Status::OK();
			}
			retiredNow = true;
			if (this->compactionFilterFactory && column->column) {
				this->compactionFilterFactory->forgetRules(column->column->GetID());
			}
			if (trackForInventory) {
				this->droppedColumns.push_back({ column, column->maxWriteBufferSizeToMaintain });
			}
			this->columns.erase(it);
			this->retiring.push_back(column);
			DEBUG_LOG("%p DBDescriptor::retireColumnFamily retired column \"%s\" (reclaim %s)\n",
				this, column->name.c_str(), reclaimNow ? "now" : "deferred to last commit");
		}
	}
	this->retiringCondition->notify_all();

	if (reclaimNow || stillRetiring) {
		return this->reclaimColumnFamily(column);
	}
	return rocksdb::Status::OK();
}

// RocksDB rejects dropping a column family that has already been dropped with
// Status::InvalidArgument("Column family already dropped!"). A retry after a
// drop that failed past its MANIFEST publish (RocksDB removes the family
// before it persists OPTIONS) lands here, so it is the success outcome.
static bool isColumnFamilyAlreadyDropped(const rocksdb::Status& status) {
	return status.IsInvalidArgument() && status.ToString().find("Column family already dropped") != std::string::npos;
}

rocksdb::Status DBDescriptor::reclaimColumnFamily(
	const std::shared_ptr<ColumnFamilyDescriptor>& column,
	bool* attempted,
	bool duringClose
) noexcept {
	if (attempted) {
		*attempted = false;
	}
	if (!column) {
		return rocksdb::Status::OK();
	}

	// A retirer can observe the transient claim of an admission about to be
	// refused; re-check after unclaiming so the generation is never left to
	// nobody.
	for (;;) {
		if (!column->lifetime.claimReclaim()) {
			return rocksdb::Status::OK();
		}
		if (column->lifetime.admitted.load() == 0) {
			break;
		}
		column->lifetime.unclaimReclaim();
		if (column->lifetime.admitted.load() != 0) {
			return rocksdb::Status::OK();
		}
	}

	// Participate in the in-flight accounting so `finishClose()` either waits
	// for this drop or this drop sees the close and stands down; the handle is
	// then destroyed by teardown, ahead of the database. `finishClose`'s own
	// retry runs past both gates by construction.
	if (!duringClose) {
		++this->operationsInFlight;
	}
	auto releaseOperation = [this, duringClose]() {
		if (!duringClose && --this->operationsInFlight == 0 && this->isClosing()) {
			this->operationsInFlight.notify_all();
		}
	};
	if ((!duringClose && this->isClosing()) || !this->db) {
		column->lifetime.unclaimReclaim();
		releaseOperation();
		return rocksdb::Status::OK();
	}

	rocksdb::Status status;
	bool dropped = false;
	try {
		{
			std::lock_guard<std::mutex> lock(this->columnsMutex);
			if (!column->column) {
				column->lifetime.unclaimReclaim();
				releaseOperation();
				return rocksdb::Status::OK();
			}
		}

		if (attempted) {
			*attempted = true;
		}
		const int forced = testForceDropFailureMode();
		if (dropBeforeNativeDelayMsFlag().load(std::memory_order_relaxed) > 0) {
			if (const int delayMs = dropBeforeNativeDelayMsFlag().exchange(0, std::memory_order_relaxed); delayMs > 0) {
				dropBeforeNativeDelayActive().store(true, std::memory_order_release);
				std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
				dropBeforeNativeDelayActive().store(false, std::memory_order_release);
			}
		}
		if (forced == 1) {
			status = rocksdb::Status::IOError("forced drop failure (test seam)");
		} else {
			status = this->db->DropColumnFamily(column->column.get());
			if (status.ok() || isColumnFamilyAlreadyDropped(status)) {
				column->lifetime.markDropConfirmed();
			}
			if (forced == 2 && status.ok()) {
				status = rocksdb::Status::IOError("forced post-drop failure (test seam)");
			}
		}
		dropped = status.ok() || isColumnFamilyAlreadyDropped(status);

		// Membership in `retiring` is the whole of "retry me".
		if (dropped) {
			std::lock_guard<std::mutex> lock(this->columnsMutex);
			std::erase(this->retiring, column);
		} else {
			column->lifetime.unclaimReclaim();
		}
	} catch (...) {
		column->lifetime.unclaimReclaim();
		releaseOperation();
		this->retiringCondition->notify_all();
		return rocksdb::Status::IOError();
	}
	releaseOperation();
	this->retiringCondition->notify_all();

	if (dropped) {
		DEBUG_LOG("%p DBDescriptor::reclaimColumnFamily dropped column \"%s\"\n", this, column->name.c_str());
		return rocksdb::Status::OK();
	}

	try {
		DEBUG_LOG("%p DBDescriptor::reclaimColumnFamily drop of column \"%s\" failed: %s\n",
			this, column->name.c_str(), status.ToString().c_str());
		if (GlobalEvents::hasListeners()) {
			const std::string text = "Physical drop of column family \"" + column->name + "\" in database \"" +
				this->path + "\" failed and will be retried on the next drop, open of that name, or close: " +
				status.ToString();
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ text }));
		}
	} catch (...) {
	}
	return status;
}

void DBDescriptor::releaseCommitClaim(const std::shared_ptr<ColumnFamilyDescriptor>& column) noexcept {
	if (column && column->lifetime.release()) {
		this->reclaimColumnFamily(column);
	}
}

void DBDescriptor::retryPendingReclaims(bool duringClose) noexcept {
	std::vector<std::shared_ptr<ColumnFamilyDescriptor>> pending;
	try {
		std::lock_guard<std::mutex> lock(this->columnsMutex);
		pending = this->retiring;
	} catch (...) {
		return;
	}
	for (const auto& column : pending) {
		this->reclaimColumnFamily(column, nullptr, duringClose);
	}
}

size_t DBDescriptor::pendingReclaimCount() {
	std::lock_guard<std::mutex> lock(this->columnsMutex);
	return this->retiring.size();
}

/**
 * Called when a lock callback completes (async or sync) to clean up the lock
 * handle and fire the next callback in the queue.
 */
void DBDescriptor::onLockCallbackComplete(const std::string& key, const std::weak_ptr<LockHandle>& lockHandle) {
	// use a try-catch to handle the case where mutexes might be invalid
	try {
		std::shared_ptr<LockHandle> handle = lockHandle.lock();
		if (!handle) {
			DEBUG_LOG("%p DBDescriptor::onLockCallbackComplete lock already removed (key=\"%s\")\n", this, key.c_str());
			return;
		}
		std::lock_guard<std::mutex> lock(this->locksMutex);
		handle->activeCall.reset();
		handle->isRunning.store(false);
		this->dispatchNextLockCallback(key, handle);
	} catch (const std::exception& e) {
		DEBUG_LOG("%p DBDescriptor::onLockCallbackComplete failed (key=\"%s\"): %s\n", this, key.c_str(), e.what());
	}
}

/**
 * Runs the next queued `withLock()` callback on `lockHandle` unless one is
 * already running, removing the lock once its queue is empty. A no-op once
 * `key` no longer maps to `lockHandle` (an `unlock()` or owner close erased it
 * and another lock may have taken the key).
 */
void DBDescriptor::dispatchNextLockCallback(const std::string& key, const std::shared_ptr<LockHandle>& lockHandle) {
	// Callers hold locksMutex through the TSFN call and active-call publication,
	// so env cleanup cannot miss the call or let Node free its TSFN mid-call.
	while (true) {
		auto entry = this->locks.find(key);
		if (entry == this->locks.end() || entry->second != lockHandle) {
			return;
		}

		auto& handle = entry->second;
		if (handle->isRunning.load()) {
			DEBUG_LOG("%p DBDescriptor::dispatchNextLockCallback another callback is already running (key=\"%s\")\n", this, key.c_str());
			return;
		}

		if (handle->threadsafeCallbacks.empty()) {
			DEBUG_LOG("%p DBDescriptor::dispatchNextLockCallback no callbacks left, removing lock (key=\"%s\")\n", this, key.c_str());
			this->locks.erase(entry);
			return;
		}

		LockCallback lockCallback = handle->threadsafeCallbacks.front();
		handle->threadsafeCallbacks.pop();
		handle->isRunning.store(true);
		handle->activeCall = lockCallback.completion;

		DEBUG_LOG("%p DBDescriptor::dispatchNextLockCallback calling callback %p (key=\"%s\")\n", this, lockCallback.callback, key.c_str());
		napi_status status = ::napi_call_threadsafe_function(lockCallback.callback, lockCallback.completion.get(), napi_tsfn_blocking);
		if (status != napi_closing) {
			::napi_release_threadsafe_function(lockCallback.callback, napi_tsfn_release);
		}
		if (status == napi_ok) {
			return;
		}

		// That callback will never run: pass the lock to the next waiter.
		DEBUG_LOG("%p DBDescriptor::dispatchNextLockCallback failed to call threadsafe function (key=\"%s\")\n", this, key.c_str());
		handle->activeCall.reset();
		handle->isRunning.store(false);
	}
}

/**
 * `lockCallbackCallJs()` helper macros.
 */
#ifdef DEBUG
	#define CALL_JS_CB_DEBUG_LOG(msg, ...) \
	do { \
		std::string errorStr = rocksdb_js::getNapiExtendedError(env, status); \
		rocksdb_js::debugLog(true, "lockCallbackCallJs() " msg ": %s (key=\"%s\")", ##__VA_ARGS__, errorStr.c_str(), callbackData->key.c_str()); \
	} while (0)
#else
	#define CALL_JS_CB_DEBUG_LOG(msg, ...) \
	do { \
		if (false) { rocksdb_js::debugLog(true, "lockCallbackCallJs() " msg, ##__VA_ARGS__); } \
	} while (0)
#endif

#define CALL_JS_CB_NAPI_STATUS_CHECK(call, code, msg, ...) \
	do { \
		napi_status status = (call); \
		if (status != napi_ok) { \
			CALL_JS_CB_DEBUG_LOG(msg, ##__VA_ARGS__); \
			code; \
			return; \
		} \
	} while (0)

/**
 * Retries the registry purge for a descriptor a lock completion pinned: a
 * last-handle close on another env that landed inside the pin saw it and
 * skipped its purge.
 */
struct LockCompletionPurge final {
	std::shared_ptr<const DBKey> key;

	~LockCompletionPurge() {
		retryPurgeAfterPinRelease(this->key);
	}
};

static void completeLockCallback(const LockCallbackCompletionData& callbackData, LockCompletionPurge& purge) noexcept {
	std::shared_ptr<DBDescriptor> descriptor = callbackData.descriptor.lock();
	if (!descriptor) {
		return;
	}
	// A throw must still reach the retry below: a close may have skipped its purge for this pin.
	try {
		descriptor->onLockCallbackComplete(callbackData.key, callbackData.lockHandle);
		if (const int delayMs = lockCompleteDelayMsFlag().load(std::memory_order_relaxed); delayMs > 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
		}
		if (consumeAsyncExceptionForTesting(AsyncExceptionStage::LockComplete)) {
			throw std::bad_alloc();
		}
	} catch (...) {
	}
	descriptor.reset();
	// Skips databasesMutex when another owner remains, relying on each such owner retrying on
	// release (unproven for OperationGuard, #1161). Counting before the release would miss a
	// close that skipped because of this pin.
	if (callbackData.descriptor.use_count() != 1) {
		return;
	}
	if (std::shared_ptr<DBDescriptor> last = callbackData.descriptor.lock()) {
		purge.key = releaseDescriptorPinKeepingKey(last);
	}
}

/**
 * Settles a `withLock()` callback's returned promise: resolves or rejects the
 * caller's deferred and hands the lock to the next waiter. Bound to `.then()`
 * as both handlers; `data` is the handler's own reference to the shared
 * completion data, freed by its finalizer since only one handler ever runs.
 */
static napi_value settleLockCallback(napi_env env, napi_callback_info info, bool rejected) {
	size_t argc = 1;
	napi_value argv[1];
	void* data = nullptr;
	napi_value undefined;
	::napi_get_undefined(env, &undefined);
	if (::napi_get_cb_info(env, info, &argc, argv, nullptr, &data) != napi_ok || data == nullptr) {
		return undefined;
	}

	auto& callbackData = *static_cast<std::shared_ptr<LockCallbackCompletionData>*>(data);
	if (callbackData->completed.exchange(true)) {
		return undefined;
	}

	DEBUG_LOG("lockCallbackCallJs promise %s, calling onLockCallbackComplete() (key=\"%s\")\n", rejected ? "rejected" : "resolved", callbackData->key.c_str());
	// Release before settling: a runtime may run the caller's continuation
	// inside the settle call (Deno does), and it must see the lock released.
	LockCompletionPurge purge;
	completeLockCallback(*callbackData, purge);
	if (callbackData->deferred != nullptr) {
		if (rejected) {
			::napi_reject_deferred(env, callbackData->deferred, argv[0]);
		} else {
			::napi_resolve_deferred(env, callbackData->deferred, undefined);
		}
	}
	return undefined;
}

/**
 * Creates a `.then()` handler holding its own reference to `callbackData`.
 */
static napi_status createLockSettleCallback(
	napi_env env,
	const std::shared_ptr<LockCallbackCompletionData>& callbackData,
	const char* name,
	napi_callback callback,
	napi_value* result
) {
	auto* ref = new std::shared_ptr<LockCallbackCompletionData>(callbackData);
	napi_status status = ::napi_create_function(env, name, NAPI_AUTO_LENGTH, callback, ref, result);
	if (status == napi_ok) {
		status = ::napi_add_finalizer(env, *result, ref, [](napi_env, void* data, void*) { delete static_cast<std::shared_ptr<LockCallbackCompletionData>*>(data); }, nullptr, nullptr);
	}
	if (status != napi_ok) {
		// The function, if created, is unreachable: it is never handed to `.then()`.
		delete ref;
	}
	return status;
}

/**
 * Custom wrapper used by `napi_call_threadsafe_function()` to call user-
 * defined lock callback function. If the lock callback returns a Promise, it
 * is awaited before calling the `onLockCallbackComplete()` handler.
 *
 * For example, the callback passed into `db.tryLock()` or `db.withLock()` is
 * what is passed in as `jsCallback`. The code then invokes `jsCallback` and
 * checks if it returned a promise. If it did, it calls `then()` on the promise
 * with resolve and reject callbacks that call `onLockCallbackComplete()`.
 *
 * This mechanism is key to ensuring that only a single async lock callback
 * is running at a time.
 *
 * Note: Node.js runs this function which ever thread (main or worker) that
 * created the threadsafe function.
 */
static void lockCallbackCallJs(napi_env env, napi_value jsCallback, void* context, void* data) {
	if (data == nullptr) {
		// this is a tryLock callback - call it without completion callback
		if (env == nullptr || jsCallback == nullptr) {
			return;
		}
		DEBUG_LOG("lockCallbackCallJs callbackData is nullptr - calling js callback\n");
		napi_value global;
		if (::napi_get_global(env, &global) == napi_ok) {
			napi_value result;
			::napi_call_function(env, global, jsCallback, 0, nullptr, &result);
		}
		// Deno leaves TSFN exceptions pending for the next native callback.
		bool pending = false;
		if (::napi_is_exception_pending(env, &pending) == napi_ok && pending) {
			napi_value error;
			::napi_get_and_clear_last_exception(env, &error);
		}
		return;
	}

	// The TSFN owns context until its finalizer; copying the preallocated
	// shared_ptr does not allocate during handoff or delivery.
	auto callbackData = *static_cast<std::shared_ptr<LockCallbackCompletionData>*>(context);
	LockCompletionPurge purge;

	// Claims completion, then hands the lock to the next waiter. False when a
	// `.then()` handler already did: a user-overridden `then` can run one and
	// still fail the call.
	auto complete = [&callbackData, &purge]() {
		if (callbackData->completed.exchange(true)) {
			return false;
		}
		completeLockCallback(*callbackData, purge);
		return true;
	};

	if (env == nullptr || jsCallback == nullptr) {
		// This call will never run; pass the lock on.
		DEBUG_LOG("lockCallbackCallJs env is gone, completing (key=\"%s\")\n", callbackData->key.c_str());
		complete();
		return;
	}

	// Rejects the caller with the pending exception (the callback's own throw,
	// or a throwing `then`), else a generic error. The exception is cleared even
	// with no promise to receive it: Deno does not report one left pending when
	// this callback returns, and the next waiter's call would fail on it.
	auto fail = [&]() {
		napi_value error = nullptr;
		bool pending = false;
		if (::napi_is_exception_pending(env, &pending) == napi_ok && pending) {
			::napi_get_and_clear_last_exception(env, &error);
		}
		if (!complete() || callbackData->deferred == nullptr) {
			return;
		}
		if (error == nullptr) {
			napi_value message;
			if (
				::napi_create_string_utf8(env, "Failed to run the withLock() callback", NAPI_AUTO_LENGTH, &message) != napi_ok ||
				::napi_create_error(env, nullptr, message, &error) != napi_ok) {
				::napi_get_undefined(env, &error);
			}
		}
		::napi_reject_deferred(env, callbackData->deferred, error);
	};

	napi_value global;
	CALL_JS_CB_NAPI_STATUS_CHECK(::napi_get_global(env, &global), fail(), "napi_get_global() failed");

	napi_value result;
	DEBUG_LOG("lockCallbackCallJs calling js callback (key=\"%s\")\n", callbackData->key.c_str());
	CALL_JS_CB_NAPI_STATUS_CHECK(
		::napi_call_function(env, global, jsCallback, 0, nullptr, &result),
		fail(),
		"napi_call_function() failed"
	);

	bool isPromise = false;
	CALL_JS_CB_NAPI_STATUS_CHECK(::napi_is_promise(env, result, &isPromise), fail(), "napi_is_promise() failed");

	if (!isPromise) {
		DEBUG_LOG("lockCallbackCallJs result is not a Promise, completing immediately (key=\"%s\")\n", callbackData->key.c_str());
		if (complete() && callbackData->deferred != nullptr) {
			napi_value undefined;
			::napi_get_undefined(env, &undefined);
			::napi_resolve_deferred(env, callbackData->deferred, undefined);
		}
		return;
	}

	DEBUG_LOG("lockCallbackCallJs result is a Promise, attaching .then() callback (key=\"%s\")\n", callbackData->key.c_str());

	napi_value thenMethod;
	CALL_JS_CB_NAPI_STATUS_CHECK(
		::napi_get_named_property(env, result, "then", &thenMethod),
		fail(),
		"failed to get .then() method"
	);

	napi_value thenArgs[2];
	CALL_JS_CB_NAPI_STATUS_CHECK(
		createLockSettleCallback(
			env,
			callbackData,
			"rocksdb-js.lock.callback.resolve",
			[](napi_env env, napi_callback_info info) { return settleLockCallback(env, info, false); },
			&thenArgs[0]
		),
		fail(),
		"failed to create resolve callback"
	);
	CALL_JS_CB_NAPI_STATUS_CHECK(
		createLockSettleCallback(
			env,
			callbackData,
			"rocksdb-js.lock.callback.reject",
			[](napi_env env, napi_callback_info info) { return settleLockCallback(env, info, true); },
			&thenArgs[1]
		),
		fail(),
		"failed to create reject callback"
	);

	napi_value thenResult;
	CALL_JS_CB_NAPI_STATUS_CHECK(
		::napi_call_function(env, result, thenMethod, 2, thenArgs, &thenResult),
		fail(),
		"failed to call .then()"
	);
}

/**
 * Finalize callback for when a user shared ArrayBuffer is garbage collected.
 * It removes the event listener registered with that ArrayBuffer, if any. The
 * buffer itself is not touched: it is owned by the column family's
 * `userSharedBuffers` map for as long as the database is open.
 */
static void userSharedBufferFinalize(napi_env env, void* unusedData, void* hint) {
	auto* finalizeData = static_cast<UserSharedBufferFinalizeData*>(hint);

	if (auto dbHandle = finalizeData->dbHandle.lock()) {
		DEBUG_LOG("userSharedBufferFinalize GC'd dbHandle=%p\n", dbHandle.get());
		// Remove this buffer's listener by identity, never by its napi_ref: the
		// ref is owned by the listener's tsfn (see UserSharedBufferFinalizeData),
		// so re-resolving it here was the shutdown UAF in #790. removeListener is
		// a no-op if the listener is already gone (close / env teardown).
		if (auto listener = finalizeData->listener.lock()) {
			if (dbHandle->descriptor) {
				DEBUG_LOG("%p userSharedBufferFinalize removing listener for key:", dbHandle.get());
				DEBUG_LOG_KEY_LN(finalizeData->key);
				dbHandle->descriptor->removeListener(finalizeData->key, listener);
			}
		}
	} else {
		DEBUG_LOG("userSharedBufferFinalize GC'd dbHandle was already destroyed for key:");
		DEBUG_LOG_KEY_LN(finalizeData->key);
	}

	delete finalizeData;
}

napi_value DBDescriptor::getUserSharedBuffer(
	napi_env env,
	std::string& key,
	std::shared_ptr<DBHandle> dbHandle,
	napi_value defaultBuffer,
	std::shared_ptr<ListenerCallback> listener
) {
	bool isArrayBuffer;
	NAPI_STATUS_THROWS(::napi_is_arraybuffer(env, defaultBuffer, &isArrayBuffer));
	if (!isArrayBuffer) {
		::napi_throw_error(env, nullptr, "Default buffer must be an ArrayBuffer");
		return nullptr;
	}

	std::lock_guard<std::mutex> lock(dbHandle->columnDescriptor->userSharedBuffersMutex);

	auto userSharedBufferIter = dbHandle->columnDescriptor->userSharedBuffers.find(key);
	if (userSharedBufferIter == dbHandle->columnDescriptor->userSharedBuffers.end()) {
		// shared buffer does not exist, create it
		void* data;
		size_t size;

		NAPI_STATUS_THROWS(::napi_get_arraybuffer_info(
			env,
			defaultBuffer,
			&data,
			&size
		));

		DEBUG_LOG("%p DBHandle::getUserSharedBuffer Initializing user shared buffer with default buffer size: %zu\n", this, size);
		userSharedBufferIter = dbHandle->columnDescriptor->userSharedBuffers.emplace(key, std::make_shared<UserSharedBufferData>(data, size)).first;
	} else {
		DEBUG_LOG("%p DBHandle::getUserSharedBuffer User shared buffer already initialized for key:", this);
	}

	auto userSharedBuffer = userSharedBufferIter->second;

	DEBUG_LOG("%p DBHandle::getUserSharedBuffer Creating external ArrayBuffer with size %zu for key:", this, userSharedBuffer->size);
	DEBUG_LOG_KEY_LN(key);

	// Hold a strong ref to the user shared buffer data here so the external
	// ArrayBuffer's storage outlives DBDescriptor / ColumnFamilyDescriptor
	// teardown while JS still retains the ArrayBuffer. The data is released
	// when this finalize data is destroyed.
	auto* finalizeData = new UserSharedBufferFinalizeData(
		key,
		std::weak_ptr<DBHandle>(dbHandle),
		userSharedBuffer,
		std::weak_ptr<ListenerCallback>(listener)
	);

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_external_arraybuffer(
		env,
		userSharedBuffer->data,   // data
		userSharedBuffer->size,   // size
		userSharedBufferFinalize, // finalize_cb
		finalizeData,             // finalize_hint
		&result                   // [out] result
	));
	return result;
}

/**
 * Adds an event listener to this descriptor's event emitter.
 */
std::shared_ptr<ListenerCallback> DBDescriptor::addListener(
	napi_env env,
	std::string& key,
	napi_value callback,
	std::weak_ptr<DBHandle> owner
) {
	// Convert the typed weak_ptr to a type-erased weak_ptr<void> for the
	// EventEmitter. The pointer value held by the weak_ptr is preserved
	// because DBHandle has no virtual/multiple-inheritance offset for void*.
	auto sp = owner.lock();
	std::weak_ptr<void> erasedOwner;
	if (sp) {
		erasedOwner = std::shared_ptr<void>(sp, sp.get());
	}
	return this->events.addListener(env, key, callback, erasedOwner);
}

bool DBDescriptor::notify(std::string key, ListenerData* data) {
	return this->events.notify(key, data);
}

napi_value DBDescriptor::listeners(napi_env env, std::string& key) {
	return this->events.listeners(env, key);
}

napi_value DBDescriptor::removeListener(napi_env env, std::string& key, napi_value callback) {
	return this->events.removeListener(env, key, callback);
}

void DBDescriptor::removeListener(const std::string& key, const std::shared_ptr<ListenerCallback>& target) {
	this->events.removeListener(key, target);
}

void DBDescriptor::removeListenersByOwner(DBHandle* owner) {
	this->events.removeListenersByOwner(static_cast<void*>(owner));
}

void DBDescriptor::removeListenersByEnv(napi_env env) {
	this->events.removeListenersByEnv(env);
}

/**
 * Lists all transaction logs in the database.
 *
 * @param env The environment of the current callback.
 */
napi_value DBDescriptor::listTransactionLogStores(napi_env env) {
	return TransactionLogStoreRegistry::ListStores(env, this->identityPath);
}

/**
 * Purges transaction logs.
 */
std::vector<TransactionLogStoreRegistry::PurgedLogFile> DBDescriptor::purgeTransactionLogs(const TransactionLogStoreRegistry::PurgeOptions& options) {
	return TransactionLogStoreRegistry::PurgeStores(this->identityPath, options);
}

/**
 * Finds or creates a transaction log store by name.
 *
 * @param name The name of the transaction log store.
 * @returns The transaction log store.
 */
std::shared_ptr<TransactionLogStore> DBDescriptor::resolveTransactionLogStore(const std::string& name) {
	return TransactionLogStoreRegistry::ResolveStore(this->identityPath, name, this->readOnly);
}

void DBDescriptor::setLastError(std::string json) {
	// Store, then (for a real error) emit — a single place so "stored" and
	// "emitted" never drift apart, whether the source is OnBackgroundError on a
	// RocksDB background thread or db.setLastError() on the JS thread.
	const bool hasError = !json.empty();
	{
		std::lock_guard<std::mutex> lock(this->lastErrorMutex);
		this->lastError = json;
	}
	// Emit OUTSIDE lastErrorMutex: notify takes the emitter's own lock and
	// dispatches asynchronously. Clearing (empty json) is a silent reset — no
	// event — mirroring Win32 SetLastError(0).
	if (hasError && this->events.hasListeners()) {
		this->events.notify("error", ListenerData::backgroundError(json));
	}
}

// Maps rocksdb::WriteStallCondition to a stable lowercase name for the
// 'writeStall' event.
static const char* writeStallConditionName(rocksdb::WriteStallCondition condition) {
	switch (condition) {
		case rocksdb::WriteStallCondition::kDelayed: return "delayed";
		case rocksdb::WriteStallCondition::kStopped: return "stopped";
		case rocksdb::WriteStallCondition::kNormal: return "normal";
		default: return "unknown";
	}
}

// Rate-limit window for the 'writeStall' rising edge, in milliseconds
// (`ROCKSDB_JS_WRITE_STALL_DEBOUNCE_MS`, default 1000): during one oscillating
// stall episode a CF re-emits at most once per window. Resolved once at
// DBDescriptor construction (JS thread) rather than on the emit path, so the
// RocksDB background thread never touches ::getenv (the parkTimeoutMs
// getenv-vs-setenv caveat). 0 disables the window (every rising edge emits);
// malformed/negative falls back to the default. Mirrors parkTimeoutMs' parsing,
// except 0 is honored as an explicit opt-out here rather than treated as ambiguous.
static uint64_t writeStallDebounceMs() {
	static const uint64_t ms = []() -> uint64_t {
		constexpr uint64_t kDefault = 1000;
		const char* v = ::getenv("ROCKSDB_JS_WRITE_STALL_DEBOUNCE_MS");
		if (v == nullptr) {
			return kDefault;
		}
		const char* firstNonSpace = v;
		while (*firstNonSpace != '\0' && ::isspace(static_cast<unsigned char>(*firstNonSpace))) {
			++firstNonSpace;
		}
		if (*firstNonSpace == '\0' || *firstNonSpace == '-') {
			return kDefault;
		}
		char* end = nullptr;
		errno = 0;
		unsigned long long parsed = ::strtoull(v, &end, 10);
		if (end == v || *end != '\0' || errno == ERANGE) {
			return kDefault;
		}
		return static_cast<uint64_t>(parsed); // 0 = debounce disabled
	}();
	return ms;
}

void DBDescriptor::emitWriteStall(
	const std::string& columnFamily,
	rocksdb::WriteStallCondition previous,
	rocksdb::WriteStallCondition current
) {
	// The FSM decides and emits under one lock so a CF's decision -> enqueue is
	// atomic: RocksDB does not guarantee serialized per-CF listener callbacks, so
	// releasing between them could let a later transition's enqueue overtake this
	// one and reorder what JS sees. The enqueue is a non-blocking tsfn call, so the
	// critical section stays short. The FSM advances regardless of listeners (a
	// detach mid-stall can't strand state); only the enqueue is gated on
	// hasListeners() to avoid building a payload nobody will receive.
	const bool isStalled = current != rocksdb::WriteStallCondition::kNormal;
	this->writeStallDebounce.onTransition(
		columnFamily, isStalled, std::chrono::steady_clock::now(), this->writeStallDebounceWindowMs,
		[&]() {
			if (this->events.hasListeners()) {
				this->events.notify("writeStall", ListenerData::fromStrings({ columnFamily, writeStallConditionName(previous), writeStallConditionName(current) }));
			}
		}
	);
}

/**
 * Returns a copy of the last error that occurred on this database.
 */
std::string DBDescriptor::getLastError() {
	std::lock_guard<std::mutex> lock(this->lastErrorMutex);
	return this->lastError;
}

void DBDescriptor::parkFlushForDropLatch(
	const std::vector<std::shared_ptr<ColumnFamilyDescriptor>>& pinnedColumns,
	int boundMs
) {
	flushDropLatchState().store(FlushDropLatchParked, std::memory_order_release);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(boundMs);
	const auto anyPhysicallyDropped = [&]() {
		return std::any_of(pinnedColumns.begin(), pinnedColumns.end(), [](const auto& column) {
			return column->lifetime.isDropConfirmed();
		});
	};
	while (!anyPhysicallyDropped()) {
		if (std::chrono::steady_clock::now() >= deadline) {
			flushDropLatchState().store(FlushDropLatchTimedOut, std::memory_order_release);
			return;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	flushDropLatchState().store(FlushDropLatchDropped, std::memory_order_release);
}

rocksdb::Status DBDescriptor::flush(bool allowWriteStall) {
	if (this->readOnly) {
		DEBUG_LOG("%p DBDescriptor::flush Skipping flush for readonly database\n", this);
		return rocksdb::Status::OK();
	}

	// Snapshot the column family descriptors under the columns mutex. flush()
	// can run on a libuv worker thread while the JS thread drops a column
	// family (which erases from the map); the shared_ptr copies also pin the
	// handles so they cannot be destroyed mid-Flush.
	std::vector<std::shared_ptr<ColumnFamilyDescriptor>> pinnedColumns;
	{
		std::lock_guard<std::mutex> lock(this->columnsMutex);
		pinnedColumns.reserve(this->columns.size());
		for (const auto& [name, columnDescriptor] : this->columns) {
			pinnedColumns.push_back(columnDescriptor);
		}
	}
	// A closing descriptor admits no drop, so the latch is left for a user flush.
	if (flushDropLatchMsFlag().load(std::memory_order_relaxed) > 0 && !this->isClosing()) {
		if (const int latchMs = flushDropLatchMsFlag().exchange(0, std::memory_order_relaxed); latchMs > 0) {
			this->parkFlushForDropLatch(pinnedColumns, latchMs);
		}
	}
	rocksdb::FlushOptions flushOptions;
	flushOptions.allow_write_stall = allowWriteStall;
	std::vector<rocksdb::ColumnFamilyHandle*> columnHandles;
	columnHandles.reserve(pinnedColumns.size());
	for (;;) {
		columnHandles.clear();
		for (const auto& columnDescriptor : pinnedColumns) {
			columnHandles.push_back(columnDescriptor->column.get());
		}
		rocksdb::Status status = this->db->Flush(flushOptions, columnHandles);
		if (!status.IsColumnFamilyDropped()) {
			return status;
		}
		// An atomic flush of explicit handles fails whole when one of them is
		// dropped (with allow_write_stall=false, before any memtable is switched).
		// A started drop may still be live or fail before removal. Only a
		// confirmed removal can be excluded; an unconfirmed error is surfaced.
		const size_t attempted = pinnedColumns.size();
		std::erase_if(pinnedColumns, [](const auto& column) { return column->lifetime.isDropConfirmed(); });
		if (pinnedColumns.size() == attempted) {
			return status;
		}
		if (pinnedColumns.empty()) {
			return rocksdb::Status::OK();
		}
	}
}

void DBDescriptor::recordFlushedLogPosition(rocksdb::SequenceNumber sequence) {
	// A flush with nothing to write never reached OnFlushBegin, so this syncs too.
	for (auto& store : TransactionLogStoreRegistry::GetStores(this->identityPath)) {
		store->databaseFlushBegin(sequence);
		store->databaseFlushed(sequence);
	}
}

rocksdb::Status DBDescriptor::flushAndRecord(bool allowWriteStall) {
	if (this->readOnly) {
		return rocksdb::Status::OK();
	}
	// Read first: every commit at or below it is in a memtable the flush below waits for.
	const rocksdb::SequenceNumber sequence = this->db->GetLatestSequenceNumber();
	rocksdb::Status status = this->flush(allowWriteStall);
	if (status.ok()) {
		// The flush succeeded; a failure to report it must not become the caller's flush failure.
		try {
			for (auto& store : TransactionLogStoreRegistry::GetStores(this->identityPath)) {
				store->explicitFlushCompleted(sequence);
			}
		} catch (...) {
			DEBUG_LOG("%p DBDescriptor::flushAndRecord Recording the flushed log position failed for \"%s\"\n", this, this->path.c_str());
		}
	}
	return status;
}

rocksdb::Status DBDescriptor::syncWal() {
	if (this->readOnly) {
		DEBUG_LOG("%p DBDescriptor::syncWal Skipping WAL sync for readonly database\n", this);
		return rocksdb::Status::OK();
	}
	if (testConsumeSyncWalFailure()) {
		return rocksdb::Status::IOError("Injected WAL sync failure");
	}
	return this->db->SyncWAL();
}

rocksdb::Status DBDescriptor::catchUpWithPrimary() {
	std::lock_guard<std::mutex> lock(this->catchUpMutex);
	DEBUG_LOG("%p DBDescriptor::catchUpWithPrimary Catching up with primary for \"%s\"\n", this, this->path.c_str());
	return this->db->TryCatchUpWithPrimary();
}

rocksdb::Status DBDescriptor::compactRange(
	rocksdb::ColumnFamilyHandle* column,
	const rocksdb::Slice* start,
	const rocksdb::Slice* end,
	bool bottommost,
	std::atomic<bool>* canceled,
	bool sweepFiltered
) {
	std::lock_guard<std::mutex> lock(this->compactMutex);
	DEBUG_LOG("%p DBDescriptor::compactRange Compacting range (bottommost=%d)\n", this, bottommost);
	rocksdb::CompactRangeOptions options;
	// Let a concurrent close interrupt this compaction rather than wait out its
	// full, unbounded duration; see compactCancelRequested.
	if (canceled) {
		options.canceled = canceled;
		// Test seam (inert unless ROCKSDB_JS_COMPACT_DELAY_MS is set): park here,
		// still inside the caller's OperationGuard / async-work registration,
		// until a close arms the token. That makes the ordering observable from
		// JS without depending on how long a real compaction happens to run.
		// Bounded so a fixture that never closes still finishes.
		const int cancelWaitMs = compactCancelDelayMsFlag().load(std::memory_order_relaxed);
		if (cancelWaitMs > 0) {
			const auto deadline =
				std::chrono::steady_clock::now() + std::chrono::milliseconds(cancelWaitMs);
			while (!canceled->load() &&
				std::chrono::steady_clock::now() < deadline) {
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			}
		}
	}
	if (!bottommost && this->compactionFilterFactory) {
		// The installed factory makes RocksDB's default (kIfHaveCompactionFilter)
		// rewrite the bottommost level. That is wanted only for a caller's own
		// compaction of a family whose rules can remove something.
		const auto rules = sweepFiltered
			? this->compactionFilterFactory->getRules(column->GetID())
			: std::nullopt;
		if (!rules || rules->empty()) {
			options.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kSkip;
		}
	}
	if (bottommost) {
		// RocksDB defaults this to kIfHaveCompactionFilter, so with no compaction filter installed
		// the bottommost level is skipped — and that is where the bulk of the data sits. Rewriting
		// it is the only way to re-encode existing files (a changed compression codec applies to
		// newly written files only), so it has to be requested explicitly. kForceOptimized (rather
		// than kForce) still avoids double-compacting bottommost files this same manual compaction
		// already produced.
		options.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForceOptimized;
		// SST re-encoding alone leaves large values on the old codec: they live in blob files, and
		// blob GC's default age cutoff only reclaims the oldest fraction of blob files. Force GC
		// across the full age range so a bottommost compaction re-encodes blobs too.
		options.blob_garbage_collection_policy = rocksdb::BlobGarbageCollectionPolicy::kForce;
		options.blob_garbage_collection_age_cutoff = 1.0;
	}
	return this->db->CompactRange(
		options,
		column,
		start,
		end
	);
}

} // namespace rocksdb_js
