#ifndef __DB_HANDLE_H__
#define __DB_HANDLE_H__

#include <atomic>
#include <memory>
#include <vector>
#include <utility>
#include <string>
#include <unordered_map>
#include <thread>
#include <mutex>
#include <node_api.h>
#include "core/assert.h"
#include "rocksdb/db.h"
#include "database/db_descriptor.h"
#include "options/db_options.h"
#include "transaction_log/transaction_log_store.h"
#include "core/platform.h"
#include "napi/helpers.h"
#include "napi/async.h"

namespace rocksdb_js {

// forward declarations
struct ColumnFamilyDescriptor;
struct DBDescriptor;

/**
 * Handle for a RocksDB database and the selected column family. This handle is
 * returned by the Registry and is used by the `Database` class.
 *
 * This handle is for convenience since passing around a shared pointer is a
 * pain.
 */
struct DBHandle final : Closable, AsyncWorkHandle, public std::enable_shared_from_this<DBHandle> {
	/**
	 * The RocksDB database descriptor. Assigned and reset only on `ownerThreadId`; a foreign
	 * `close()` leaves it set. Another thread reads it only inside `close()`, or from work
	 * registered with this handle's async-work drain, which `close()` waits out before the reset.
	 * A commit registers with its transaction instead, so it uses the descriptor its operation pins.
	 */
	std::shared_ptr<DBDescriptor> descriptor;

	const std::shared_ptr<DBDescriptor>& ownerDescriptor() const {
		this->assertOwnerThread();
		return this->descriptor;
	}

	/**
	 * Debug builds only, so release builds pay nothing for the thread-id read on this path.
	 */
	void assertOwnerThread() const {
#ifdef DEBUG
		ROCKSDB_JS_ASSERT(std::this_thread::get_id() == this->ownerThreadId, "DBHandle::descriptor used off its owner thread");
#endif
	}

	// Accessed only by this handle's env thread; reset on reopen, never from
	// cross-env close. The registry owns TSFN release independently of this cache.
	std::shared_ptr<DBDescriptor::CommitCompletion> commitCompletion;

	/**
	 * The RocksDB column family descriptor.
	 */
	std::shared_ptr<ColumnFamilyDescriptor> columnDescriptor;

	/**
	 * The path of the database.
	 */
	std::string path;

	/**
	 * The database's resolved filesystem identity, copied from the descriptor at
	 * open and kept after close: `destroy()` on a closed handle must delete the
	 * database this handle actually opened, and re-resolving `path` then would
	 * follow a mapping that may have moved since (a repointed symlink, a
	 * relative path whose CWD changed). Empty only for a handle never opened.
	 */
	std::string identityPath;

	/**
	 * The mode of the last requested open, retained after close or open failure so destructive
	 * operations cannot bypass a read-only handle's guard.
	 */
	bool readOnly = false;

	/**
	 * This handle opened with `transactionLogRetention` off, so its `purgeLogs()` deletes nothing by
	 * age, whatever the log stores another handle loaded were configured with.
	 */
	bool transactionLogRetentionOff = false;

	/**
	 * Whether to disable WAL.
	 */
	bool disableWAL = false;

	/**
	 * Whether to register writes from this column family into the
	 * VerificationTable so that cached record versions are invalidated
	 * on commit. Set via the `verificationTable: true` open option.
	 *
	 * Only enable this for column families whose records are cached
	 * (typically the primary CF of a table). Secondary-index CFs should
	 * leave this false to avoid unnecessary VT contention.
	 */
	bool enableVerificationTable = false;

	/**
	 * Immutable VerificationTable address components for this open lifecycle.
	 * These let VT-only fast paths avoid dereferencing teardown-owned native
	 * descriptors or registering as in-flight database operations.
	 */
	uint64_t verificationTableDbId = 0;
	uint32_t verificationTableColumnFamilyId = 0;

	/**
	 * Cancellation token handed to `rocksdb::CompactRangeOptions::canceled` by
	 * an async `compact()`/`clear()` issued through this handle -- the twin of
	 * `DBDescriptor::compactCancelRequested`, which serves the synchronous
	 * callers. Armed by `close()` (self-close) and, for a foreign close, by
	 * `finishClose()` before its first blocking step, via
	 * `cancelBlockingWork()`. Safe to arm from a thread that does not own this
	 * handle because this token is cleared by `DBRegistry::OpenDB()`; the
	 * descriptor's is never cleared.
	 *
	 * Why there are two tokens, why each is armed where it is, and what each of
	 * `test/fixtures/fork-compact-cancel-{sync,async,close,destroy}.mts` does
	 * and does not pin down: AGENTS.md invariant 6.
	 */
	std::atomic<bool> compactCancelRequested{ false };

	void cancelBlockingWork() override { this->compactCancelRequested.store(true); }

	/**
	 * Guarded calls in flight through this handle (`HandleOperationGuard`),
	 * all on its owning thread; `finishClose()` drains it.
	 */
	std::atomic<uint32_t> operationsInFlight{ 0 };

	std::atomic<uint32_t>* getOperationCounter() override { return &this->operationsInFlight; }

	/**
	 * Set while `open()` reads its options, on the owning thread: an option getter
	 * that opened this handle too could attach it to a different path.
	 */
	bool opening = false;

	/**
	 * Only the owning thread changes the count, and a thread that has exited
	 * left it at zero, so a reused thread id cannot match a stale count.
	 */
	bool hasOperationOnThisThread() const override {
		return this->ownerThreadId == std::this_thread::get_id() && this->operationsInFlight.load() != 0;
	}

	/**
	 * The node environment.
	 */
	napi_env env;
	std::thread::id ownerThreadId;

	/**
	 * A reference to the main `rocksdb_js` exports object. This is needed to
	 * get the `TransactionLog` class.
	 */
	napi_ref exportsRef;
	std::mutex closeMutex;

	/**
	 * The default transaction log store.
	 */
	std::weak_ptr<TransactionLogStore> defaultLog;

	/**
	 * A map of transaction log store names to `TransactionLog` JavaScript
	 * instances.
	 */
	std::unordered_map<std::string, napi_ref> logRefs;

	/**
	 * The shared default value buffer and its length.
	 */
	char* defaultValueBufferPtr = nullptr;
	size_t defaultValueBufferLength = 0;

	/**
	 * The shared default key buffer and its length.
	 */
	char* defaultKeyBufferPtr = nullptr;
	size_t defaultKeyBufferLength = 0;

	/**
	 * Pointer to a shared Uint32Array buffer used by iterators to communicate
	 * key and value lengths back to JavaScript without per-iteration NAPI
	 * property accesses. Layout: [keyLength, valueLength].
	 */
	char* iteratorStatePtr = nullptr;
	size_t iteratorStateLength = 0;

	DBHandle(napi_env env, napi_ref exportsRef);
	~DBHandle();

	/**
	 * Clears the handle's column family, compacting afterwards to reclaim space.
	 * `compactCanceled` is the token that compaction hands RocksDB; pass the
	 * descriptor's for a synchronous caller and this handle's for an async one
	 * (see `compactCancelRequested`).
	 */
	rocksdb::Status clear(std::atomic<bool>* compactCanceled);
	void close() override;
	napi_value get(
		napi_env env,
		rocksdb::Slice& key,
		napi_value resolve,
		napi_value reject,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);

	rocksdb::ColumnFamilyHandle* getColumnFamilyHandle() const;
	std::string getColumnFamilyName() const;

	napi_value getStat(napi_env env, const std::string& statName);
	napi_value getStats(napi_env env, bool all);

	/**
	 * Aggregates the summarized `txnlog.*` statistics across all of this
	 * database's transaction logs into `total` (a sum of per-store
	 * TransactionLogStoreStats fields) and `logCount` (the number of logs).
	 */
	void collectTransactionLogSummary(TransactionLogStoreStats& total, uint64_t& logCount);

	void open(const std::string& path, const DBOptions& options);
	bool opened() const;
	void unrefLog(const std::string& name);
	napi_value useLog(napi_env env, napi_value jsDatabase, std::string& name);

	/**
	 * Releases every `logRefs` napi_ref and clears the map. Takes
	 * `closeMutex` itself; see `DBDescriptor::releaseLogRefsByEnv` for why
	 * this exists as a separate, env-cleanup-hook-driven path rather than
	 * folding into `close()`'s existing `ownerThreadId` guard (AGENTS.md
	 * invariant 18).
	 */
	void releaseLogRefs();

	// Closable override: releases `logRefs` only if `env` is this handle's own.
	void releaseEnvRefs(void* env) override {
		if (static_cast<napi_env>(env) == this->env) {
			this->releaseLogRefs();
		}
	}

private:
	// Same as `releaseLogRefs()`, but assumes `closeMutex` is already held --
	// `close()` calls this directly to avoid re-locking its own mutex.
	void releaseLogRefsLocked();

public:
};

} // namespace rocksdb_js

#endif
