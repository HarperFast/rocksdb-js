#include "transaction_log/transaction_log_store.h"
#include <chrono>
#include <thread>
#include "database/db_handle.h"
#include "database/db_descriptor.h"
#include "database/db_registry.h"
#include "database/db_stats.h"
#include "database/db_settings.h"
#include "transaction_log/transaction_log_store_registry.h"
#include "core/test_seam.h"
#include "core/verification_table.h"

namespace rocksdb_js {

namespace {

/**
 * Deletes, with one range tombstone, every key a column family still holds
 * after `clear()` deleted its files, and reports the range it deleted (`end`
 * stays empty when it deleted nothing; it is never empty otherwise).
 *
 * `DeleteFilesInRange()` keeps any file a compaction is reading, every L0 file
 * and the memtable. From RocksDB 11.14 every version install reconciles the
 * oldest snapshot, so the trivial move that ends `clear()`'s manual compaction
 * can schedule a bottommost-files compaction of the very file it moved; when
 * that compaction starts first, the clear keeps every entry
 * (HarperFast/harper#5223). Normally the family is empty by now and this costs
 * one seek on an empty iterator and writes nothing.
 *
 * The range runs from the first key to the bytewise successor of the last, so
 * it covers every key visible to the iterator. Keys a concurrent writer adds
 * inside that range before the tombstone lands are deleted with the rest; a
 * write that lands after the tombstone, or outside the range, survives.
 */
rocksdb::Status deleteRemainingKeys(
	DBDescriptor& descriptor,
	ColumnFamilyDescriptor& columnDescriptor,
	std::string& start,
	std::string& end
) {
	rocksdb::ColumnFamilyHandle* column = columnDescriptor.column.get();
	{
		rocksdb::ReadOptions readOptions;
		readOptions.fill_cache = false;
		std::unique_ptr<rocksdb::Iterator> iterator(descriptor.db->NewIterator(readOptions, column));
		iterator->SeekToFirst();
		if (!iterator->Valid()) {
			return iterator->status();
		}
		start = iterator->key().ToString();
		iterator->SeekToLast();
		if (!iterator->Valid()) {
			return iterator->status();
		}
		// DeleteRange's end is exclusive, and appending a zero byte gives the
		// smallest key after the last one under the bytewise comparator
		end = iterator->key().ToString();
		end.push_back('\0');
	}
	// a drop that retired the family meanwhile owns its contents now
	if (columnDescriptor.lifetime.isRetired()) {
		end.clear();
		return rocksdb::Status::OK();
	}
	rocksdb::WriteOptions writeOptions;
	// Always logged, even for a disableWAL handle: the files this tombstone
	// covers are already durable, and a tombstone held only in the memtable
	// would let a crash bring every cleared key back. DeleteFilesInRange() was
	// durable through the MANIFEST without a WAL.
	writeOptions.disableWAL = false;
	// a physical drop racing this write discards it, as for putSync()
	writeOptions.ignore_missing_column_families = true;
	// Both transaction wrappers refuse range deletions because transaction
	// conflict checks cannot see them (OptimisticTransactionDB returns
	// NotSupported; TransactionDB allows them only without concurrency control).
	// clear() never took part in conflict checks: the files it deletes carry no
	// new sequence number either. So it writes to the base database, and a
	// transaction that read a cleared key can still commit.
	rocksdb::Status status = descriptor.db->GetRootDB()->DeleteRange(writeOptions, column, start, end);
	if (!status.ok()) {
		end.clear();
	}
	return status;
}

// Commit-pipeline queue-depth gauges (see docs/stats.md).
constexpr const char* COMMIT_PIPELINE_LOG_QUEUE_DEPTH_KEY = "commitPipeline.logQueueDepth";
constexpr const char* COMMIT_PIPELINE_COMMIT_QUEUE_DEPTH_KEY = "commitPipeline.commitQueueDepth";
constexpr const char* COMMIT_PIPELINE_COMMIT_THREADS_KEY = "commitPipeline.commitThreads";
constexpr const char* COLUMN_FAMILY_PENDING_RECLAIMS_KEY = "columnFamily.pendingReclaims";

bool lookupTxnlogSummaryStat(
	const std::string& statName,
	const TransactionLogStoreStats& total,
	uint64_t logCount,
	double& value
) {
	if (statName == TRANSACTION_LOG_SUMMARY_LOG_COUNT_KEY) {
		value = static_cast<double>(logCount);
		return true;
	}
#define X(key, field) \
	else if (statName == key) { \
		value = static_cast<double>(total.field); \
		return true; \
	}
	TRANSACTION_LOG_SUMMARY_STATS(X)
#undef X
	return false;
}

void addTxnlogStoreStats(TransactionLogStoreStats& total, const TransactionLogStoreStats& s) {
#define X(key, field) total.field += s.field;
	TRANSACTION_LOG_SUMMARY_STATS(X)
#undef X
}

void setTxnlogSummaryStatsOnObject(
	napi_env env,
	napi_value result,
	const TransactionLogStoreStats& total,
	uint64_t logCount
) {
	napi_value jsValue;
	if (::napi_create_double(env, static_cast<double>(logCount), &jsValue) == napi_ok) {
		::napi_set_named_property(env, result, TRANSACTION_LOG_SUMMARY_LOG_COUNT_KEY, jsValue);
	}
#define X(key, field) \
	do { \
		napi_value _txnlogValue; \
		if (::napi_create_double(env, static_cast<double>(total.field), &_txnlogValue) == napi_ok) { \
			::napi_set_named_property(env, result, key, _txnlogValue); \
		} \
	} while (0);
	TRANSACTION_LOG_SUMMARY_STATS(X)
#undef X
}

} // namespace

/**
 * Creates a new DBHandle.
 */
DBHandle::DBHandle(napi_env env, napi_ref exportsRef) : descriptor(nullptr), env(env), ownerThreadId(std::this_thread::get_id()), exportsRef(exportsRef) {}

/**
 * Close the DBHandle and destroy it.
 */
DBHandle::~DBHandle() {
	DEBUG_LOG("%p DBHandle::~DBHandle\n", this);
	this->close();
}

/**
 * Clears all data in the database's column family.
 */
rocksdb::Status DBHandle::clear(std::atomic<bool>* compactCanceled) {
	if (!this->opened() || this->isCancelled()) {
		DEBUG_LOG("%p Database closed during clear operation\n", this);
		return rocksdb::Status::Aborted("Database closed during clear operation");
	}
	if (this->columnDescriptor->lifetime.isRetired()) {
		return rocksdb::Status::OK();
	}

	// compact the database to reclaim space
	rocksdb::Status status = this->descriptor->compactRange(
		this->columnDescriptor->column.get(),
		nullptr,
		nullptr,
		false,
		compactCanceled
	);
	if (!status.ok()) {
		// A dropped column family is effectively already empty — clear is a no-op.
		// Writes a caller subsequently issues on the same handle are discarded by
		// RocksDB rather than applied.
		if (status.IsColumnFamilyDropped()) {
			return rocksdb::Status::OK();
		}
		if (status.IsIncomplete() && (this->isCancelled() || this->descriptor->isClosing())) {
			// A close cancelled the compaction this clear starts with, so nothing
			// was deleted. Reporting RocksDB's "Manual compaction paused" would
			// leave the caller unable to tell whether the clear partially applied.
			return rocksdb::Status::Aborted("Database closed during clear operation");
		}
		return status;
	}
	std::atomic<uint64_t>& clearEpoch = this->columnDescriptor->clearEpoch;
	clearEpoch.fetch_add(1, std::memory_order_acq_rel);
	// Runs when the deletion throws too: an epoch left running would never finish.
	struct ClearEpilogue {
		std::atomic<uint64_t>& clearEpoch;
		bool settleSlots;
		~ClearEpilogue() {
			this->clearEpoch.fetch_add(ColumnFamilyDescriptor::CLEAR_EPOCH_FINISHED - 1, std::memory_order_acq_rel);
			// After data is deleted, advance all non-lock VT slots to fresh
			// settled-empty generations. This prevents stale pre-clear versions from
			// being re-published via a concurrent populate CAS. The sweep is coarse
			// (covers all slots in the process-global table) since slot provenance is
			// not tracked for non-lock slots; the cost is spurious cache misses for
			// other stores, which is acceptable given clear() is already a rare,
			// expensive operation. Lock slots are skipped — the write-intent lifecycle
			// handles them independently. We sweep regardless of the clear's status:
			// if the delete partially succeeded, any keys that were removed must not
			// remain cacheable via stale VT entries.
			if (this->settleSlots) {
				VerificationTable* vt = DBSettings::getInstance().getVerificationTableRaw();
				if (vt) vt->settleAllSlots();
			}
		}
	} epilogue{ clearEpoch, this->enableVerificationTable };
	// Deleting whole files reclaims the space at once, but it skips files a
	// background compaction holds; the range deletion after it removes whatever
	// they still contain.
	rocksdb::Status clearStatus = rocksdb::DeleteFilesInRange(
		this->descriptor->db.get(), this->columnDescriptor->column.get(), nullptr, nullptr
	);
	std::string start;
	std::string end;
	if (clearStatus.ok()) {
		clearStatus = deleteRemainingKeys(*this->descriptor, *this->columnDescriptor, start, end);
	}
	if (clearStatus.ok() && !end.empty()) {
		// The skipped files still hold the cleared data on disk. Compacting the
		// tombstone into them frees it, after waiting out the compaction that
		// held them. The keys are already deleted, so this is only space: a
		// close that cancels it, or any other failure, leaves the clear
		// complete and a later compaction reclaims the space.
		const rocksdb::Slice startSlice(start);
		const rocksdb::Slice endSlice(end);
		rocksdb::Status reclaimStatus = this->descriptor->compactRange(
			this->columnDescriptor->column.get(),
			&startSlice,
			&endSlice,
			false,
			compactCanceled
		);
		if (!reclaimStatus.ok()) {
			DEBUG_LOG("%p DBHandle::clear Reclaiming the space of skipped files failed: %s\n", this, reclaimStatus.ToString().c_str());
		}
	}
	if (int delayMs = clearDeleteDelayMsFlag().load(std::memory_order_relaxed); delayMs > 0) {
		std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
	}
	return clearStatus;
}

/**
 * Closes the DBHandle.
 */
void DBHandle::close() {
	std::lock_guard<std::mutex> closeLock(this->closeMutex);
	DEBUG_LOG("%p DBHandle::close dbDescriptor=%p (ref count = %ld)\n", this, this->descriptor.get(), this->descriptor.use_count());

	// cancel all active async work before closing
	//
	// An async compact() cannot see that flag: its execute callback checks it
	// once at entry and then blocks inside RocksDB, which only reads
	// CompactRangeOptions::canceled. Arm that token here too, before the drain
	// below waits it out -- see DBHandle::compactCancelRequested.
	this->compactCancelRequested.store(true);
	this->cancelAllAsyncWork();

	// wait for all async work to complete before closing
	this->waitForAsyncWorkCompletion();

	// decrement the reference count on the column and descriptor
	if (this->columnDescriptor) {
		if (this->enableVerificationTable) {
			this->columnDescriptor->verifyingHandles.fetch_sub(1);
		} else {
			// Set before the count drops: OpenDB reads them in the other order.
			this->columnDescriptor->nonVerifyingHandleDetached.store(true);
			this->columnDescriptor->nonVerifyingHandles.fetch_sub(1);
		}
		this->columnDescriptor.reset();
	}

	if (this->descriptor) {
		// clean up listeners owned by this handle before releasing locks
		this->descriptor->removeListenersByOwner(this);
		this->descriptor->lockReleaseByOwner(this);

		// Note: pending transactions created through this handle are NOT
		// reaped here — a user-called close() can have a legitimate commit
		// one microtask behind it (db.transaction() awaits its callback
		// before committing). Env-owned transactions are closed by
		// DBRegistry::CloseTransactionsByEnv from the env cleanup hook
		// (HarperFast/rocksdb-js#741).

		// A foreign thread can close a handle while its owner is copying this
		// shared_ptr for an operation. Keep that member owner-thread-only; the
		// descriptor itself is already closed before any foreign close returns.
		if (std::this_thread::get_id() == this->ownerThreadId) {
			this->descriptor.reset();
		}
	}

	// N-API references are environment-thread-affine, and `ownerThreadId` is a
	// `std::thread::id` -- reusable by the OS once that thread exits. A worker
	// env that exits without closing this handle leaves it attached in
	// `descriptor->closables`; if a foreign close later lands on a thread that
	// happens to have been assigned the dead owner's recycled id, this check
	// would wrongly look like "my own thread" and call `napi_delete_reference`
	// against a torn-down env (the corrupting write AGENTS.md invariant 18
	// documents for the equivalent transaction-close case). That is only
	// possible once the owner env is already gone, and by then
	// `DBRegistry::ReleaseLogRefsByEnv` -- run from that env's own cleanup
	// hook while it was still alive -- has already emptied `logRefs`, so this
	// loop finds nothing left to release even if the identity check misfires.
	if (std::this_thread::get_id() == this->ownerThreadId) {
		this->releaseLogRefsLocked();
	}

	DEBUG_LOG("%p DBHandle::close Handle closed\n", this);
}

/**
 * Releases every `logRefs` napi_ref and clears the map. Called either from
 * `close()` on this handle's own owning thread, or from
 * `DBDescriptor::releaseLogRefsByEnv` on the dying env's own thread via the
 * module env-cleanup hook (mirrors `DBRegistry::CloseTransactionsByEnv`) --
 * see the comment in `close()` above for why the latter must run before this
 * handle's owner thread id can be safely reused as an identity check.
 * Guarded by `closeMutex` so the two callers cannot race each other.
 */
void DBHandle::releaseLogRefs() {
	std::lock_guard<std::mutex> lock(this->closeMutex);
	this->releaseLogRefsLocked();
}

void DBHandle::releaseLogRefsLocked() {
	for (auto& [name, ref] : this->logRefs) {
		DEBUG_LOG("%p DBHandle::releaseLogRefs Releasing transaction log JS reference \"%s\"\n", this, name.c_str());
		::napi_delete_reference(this->env, ref);
	}
	this->logRefs.clear();
}

rocksdb::ColumnFamilyHandle* DBHandle::getColumnFamilyHandle() const {
	return this->columnDescriptor->column.get();
}

std::string DBHandle::getColumnFamilyName() const {
	return this->columnDescriptor->column->GetName();
}

napi_value DBHandle::getStat(napi_env env, const std::string& statName) {
	// commit-pipeline queue depths (per-database lanes, not RocksDB stats)
	if (statName.rfind("commitPipeline.", 0) == 0) {
		napi_value jsValue;
		if (statName == COMMIT_PIPELINE_LOG_QUEUE_DEPTH_KEY) {
			NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(this->descriptor->logWorker.depth()), &jsValue));
		} else if (statName == COMMIT_PIPELINE_COMMIT_QUEUE_DEPTH_KEY) {
			NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(this->descriptor->commitWorker.depth()), &jsValue));
		} else if (statName == COMMIT_PIPELINE_COMMIT_THREADS_KEY) {
			NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(this->descriptor->commitWorker.threadCount()), &jsValue));
		} else {
			// unknown commitPipeline.* key: never a RocksDB ticker/property
			NAPI_STATUS_THROWS(::napi_get_undefined(env, &jsValue));
		}
		return jsValue;
	}

	if (statName == COLUMN_FAMILY_PENDING_RECLAIMS_KEY) {
		napi_value jsValue;
		NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(this->descriptor->pendingReclaimCount()), &jsValue));
		return jsValue;
	}

	if (statName.rfind("writeBufferManager.", 0) == 0) {
		double value = 0;
		napi_value jsValue;
		if (DBStats::getInstance().getWriteBufferManagerStat(statName, value)) {
			NAPI_STATUS_THROWS(::napi_create_double(env, value, &jsValue));
		} else {
			NAPI_STATUS_THROWS(::napi_get_undefined(env, &jsValue));
		}
		return jsValue;
	}

	// transaction log summary stats are computed here (not RocksDB tickers or
	// column-family properties), so resolve them before anything else.
	if (statName.rfind("txnlog.", 0) == 0) {
		TransactionLogStoreStats total;
		uint64_t logCount = 0;
		this->collectTransactionLogSummary(total, logCount);
		double txnlogValue = 0;
		bool found = lookupTxnlogSummaryStat(statName, total, logCount, txnlogValue);
		napi_value jsValue;
		if (found) {
			NAPI_STATUS_THROWS(::napi_create_double(env, txnlogValue, &jsValue));
		} else {
			// unknown txnlog.* key: it is never a RocksDB ticker or column-family
			// property, so return undefined rather than falling through (which
			// would throw when statistics are disabled).
			NAPI_STATUS_THROWS(::napi_get_undefined(env, &jsValue));
		}
		return jsValue;
	}

	// check if this is an internal stat first?
	uint64_t value = 0;
	bool success = this->descriptor->db->GetIntProperty(this->getColumnFamilyHandle(), statName, &value);
	if (success) {
		napi_value jsValue;
		NAPI_STATUS_THROWS(::napi_create_int64(env, value, &jsValue));
		return jsValue;
	}

	// not an internal stat, try getting it from the statistics
	return this->descriptor->getStat(env, statName);
}

#define SET_INTERNAL_STAT(result, name) \
	do { \
		uint64_t value = 0; \
		napi_value jsValue; \
		bool success = this->descriptor->db->GetIntProperty(this->getColumnFamilyHandle(), name, &value); \
		napi_status status; \
		if (success) { \
			status = ::napi_create_int64(env, value, &jsValue); \
		} else { \
			status = ::napi_get_undefined(env, &jsValue); \
		} \
		if (status == napi_ok) { \
			::napi_set_named_property(env, result, name, jsValue); \
		} \
	} while (0)

napi_value DBHandle::getStats(napi_env env, bool all) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));

	this->descriptor->getStats(env, all, &result);

	// memtable
	SET_INTERNAL_STAT(result, "rocksdb.num-immutable-mem-table");
	SET_INTERNAL_STAT(result, "rocksdb.num-immutable-mem-table-flushed");
	SET_INTERNAL_STAT(result, "rocksdb.mem-table-flush-pending");
	SET_INTERNAL_STAT(result, "rocksdb.cur-size-active-mem-table");
	SET_INTERNAL_STAT(result, "rocksdb.cur-size-all-mem-tables");
	SET_INTERNAL_STAT(result, "rocksdb.size-all-mem-tables");
	SET_INTERNAL_STAT(result, "rocksdb.num-entries-active-mem-table");
	SET_INTERNAL_STAT(result, "rocksdb.num-deletes-active-mem-table");

	// compaction
	SET_INTERNAL_STAT(result, "rocksdb.compaction-pending");
	SET_INTERNAL_STAT(result, "rocksdb.estimate-pending-compaction-bytes");
	SET_INTERNAL_STAT(result, "rocksdb.num-running-compactions");
	SET_INTERNAL_STAT(result, "rocksdb.num-running-flushes");

	// sst
	SET_INTERNAL_STAT(result, "rocksdb.total-sst-files-size");
	SET_INTERNAL_STAT(result, "rocksdb.live-sst-files-size");

	// data size
	SET_INTERNAL_STAT(result, "rocksdb.estimate-live-data-size");
	SET_INTERNAL_STAT(result, "rocksdb.estimate-num-keys");

	// block cache
	SET_INTERNAL_STAT(result, "rocksdb.block-cache-capacity");
	SET_INTERNAL_STAT(result, "rocksdb.block-cache-usage");
	SET_INTERNAL_STAT(result, "rocksdb.block-cache-pinned-usage");

	// snapshots
	SET_INTERNAL_STAT(result, "rocksdb.num-live-versions");
	SET_INTERNAL_STAT(result, "rocksdb.current-super-version-number");
	SET_INTERNAL_STAT(result, "rocksdb.oldest-snapshot-time");
	SET_INTERNAL_STAT(result, "rocksdb.num-snapshots");

	// blobs
	SET_INTERNAL_STAT(result, "rocksdb.num-blob-files");
	SET_INTERNAL_STAT(result, "rocksdb.total-blob-file-size");
	SET_INTERNAL_STAT(result, "rocksdb.live-blob-file-size");

	// transaction log summary, aggregated across all of this database's logs.
	// This is independent of the RocksDB statistics gate above, so it appears
	// even when statistics are disabled. The same keys are retrievable
	// individually via `db.getStat()`; per-log detail is available via
	// `log.getStats()`. All keys are documented in docs/stats.md.
	{
		TransactionLogStoreStats total;
		uint64_t logCount = 0;
		this->collectTransactionLogSummary(total, logCount);
		setTxnlogSummaryStatsOnObject(env, result, total, logCount);
	}

	DBStats::getInstance().setWriteBufferManagerStatsOnObject(env, result);

	// database-local gauges not supplied by RocksDB statistics
	{
		napi_value jsValue;
		if (::napi_create_double(env, static_cast<double>(this->descriptor->logWorker.depth()), &jsValue) == napi_ok) {
			::napi_set_named_property(env, result, COMMIT_PIPELINE_LOG_QUEUE_DEPTH_KEY, jsValue);
		}
		if (::napi_create_double(env, static_cast<double>(this->descriptor->commitWorker.depth()), &jsValue) == napi_ok) {
			::napi_set_named_property(env, result, COMMIT_PIPELINE_COMMIT_QUEUE_DEPTH_KEY, jsValue);
		}
		if (::napi_create_double(env, static_cast<double>(this->descriptor->commitWorker.threadCount()), &jsValue) == napi_ok) {
			::napi_set_named_property(env, result, COMMIT_PIPELINE_COMMIT_THREADS_KEY, jsValue);
		}
		if (::napi_create_double(env, static_cast<double>(this->descriptor->pendingReclaimCount()), &jsValue) == napi_ok) {
			::napi_set_named_property(env, result, COLUMN_FAMILY_PENDING_RECLAIMS_KEY, jsValue);
		}
	}

	return result;
}

void DBHandle::collectTransactionLogSummary(TransactionLogStoreStats& total, uint64_t& logCount) {
	auto stores = TransactionLogStoreRegistry::GetStores(this->descriptor->identityPath);
	logCount = 0;
	for (const auto& store : stores) {
		if (!store) {
			continue;
		}
		TransactionLogStoreStats s;
		store->collectStats(s);
		logCount++;
		addTxnlogStoreStats(total, s);
	}
}

/**
 * Has the DBRegistry open a RocksDB database and then move it's handle properties
 * to this DBHandle.
 *
 * @param path - The filesystem path to the database.
 * @param options - The options for the database.
 */
void DBHandle::open(const std::string& path, const DBOptions& options) {
	this->path = path;
	this->readOnly = options.readOnly;

	// Drop the previous lifecycle's transaction-log cache, on this handle's own
	// (owning) thread. close() can only release `logRefs` from here -- a foreign
	// cross-env close must not touch this env's napi_refs -- so after a foreign
	// destroy()/shutdown() the cache survives into the reopen, and `useLog()`
	// would hand back a TransactionLog whose store weak_ptr points at the
	// unregistered store of the closed lifecycle. Only its write path
	// re-resolves; every read accessor reports an empty log
	// (test/fixtures/fork-foreign-close-log-cache.mts).
	this->releaseLogRefs();

	// Same owning-thread rule: the cached completion belongs to the descriptor
	// this handle is leaving, so drop it before the registry attaches the new one.
	this->commitCompletion.reset();

	// Every descriptor-backed field, `identityPath` included, is published by
	// OpenDB() under `databasesMutex` (invariant 28) -- reading one back here
	// would be exactly the post-lock dereference that invariant forbids.
	DBRegistry::OpenDB(this->shared_from_this(), path, options);
}

/**
 * Checks if the referenced database is opened.
 */
bool DBHandle::opened() const {
	return this->descriptor && !this->descriptor->isClosing();
}

/**
 * Unreferences a transaction log instance.
 */
void DBHandle::unrefLog(const std::string& name) {
	auto it = this->logRefs.find(name);
	if (it == this->logRefs.end()) {
		DEBUG_LOG("%p DBHandle::unrefLog Transaction log \"%s\" not found (size=%zu)\n", this, name.c_str(), this->logRefs.size());
		return;
	}

	DEBUG_LOG("%p DBHandle::unrefLog Unreferencing transaction log \"%s\" (size=%zu)\n", this, name.c_str(), this->logRefs.size());
	::napi_delete_reference(this->env, it->second);
	this->logRefs.erase(it);
}

/**
 * Get or create a transaction log instance.
 */
napi_value DBHandle::useLog(napi_env env, napi_value jsDatabase, std::string& name) {
	napi_value instance;

	// check if we already have it cached
	auto existingRef = this->logRefs.find(name);
	if (existingRef != this->logRefs.end()) {
		napi_status status = ::napi_get_reference_value(env, existingRef->second, &instance);

		if (status == napi_ok && instance != nullptr) {
			// DEBUG_LOG("%p DBHandle::useLog Returning existing transaction log \"%s\"\n", this, name.c_str());
			return instance;
		}

		DEBUG_LOG("%p DBHandle::useLog Removing stale reference to transaction log \"%s\"\n", this, name.c_str());
		::napi_delete_reference(env, existingRef->second);
		this->logRefs.erase(name);
	}

	DEBUG_LOG("%p DBHandle::useLog Creating new transaction log \"%s\"\n", this, name.c_str());

	napi_value exports;
	NAPI_STATUS_THROWS(::napi_get_reference_value(env, this->exportsRef, &exports));

	napi_value args[2];
	args[0] = jsDatabase;

	napi_value transactionLogCtor;
	NAPI_STATUS_THROWS(::napi_get_named_property(env, exports, "TransactionLog", &transactionLogCtor));

	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, name.c_str(), name.size(), &args[1]));

	// The constructor can throw (e.g. an undiscovered store on a read-only
	// handle); a NAPI_STATUS_THROWS here would throw a second, generic error
	// over the pending one, which Bun surfaces as "An exception is pending".
	napi_status newInstanceStatus = ::napi_new_instance(env, transactionLogCtor, 2, args, &instance);
	if (newInstanceStatus != napi_ok) {
		bool exceptionPending = false;
		::napi_is_exception_pending(env, &exceptionPending);
		if (!exceptionPending) {
			::napi_throw_error(env, nullptr, "Failed to create TransactionLog instance");
		}
		return nullptr;
	}

	napi_ref ref;
	NAPI_STATUS_THROWS(::napi_create_reference(env, instance, 0, &ref));
	this->logRefs.emplace(name, ref);

	this->descriptor->notify("new-transaction-log", ListenerData::fromStrings({ name }));

	return instance;
}

} // namespace rocksdb_js
