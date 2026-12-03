#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <utility>
#include "core/assert.h"
#include "database/database.h"
#include "database/db_descriptor.h"
#include "database/db_handle.h"
#include "database/db_registry.h"
#include "iterator/db_iterator.h"
#include "database/db_settings.h"
#include "database/multi_get.h"
#include "napi/macros.h"
#include "transaction/transaction.h"
#include "transaction/transaction_handle.h"
#include "core/platform.h"
#include "core/test_seam.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include "core/verification_table.h"
#include "rocksdb/utilities/optimistic_transaction_db.h"

#define UNWRAP_TRANSACTION_HANDLE(fnName) \
	std::shared_ptr<TransactionHandle>* txnHandle = nullptr; \
	do { \
		NAPI_STATUS_THROWS(::napi_unwrap(env, jsThis, reinterpret_cast<void**>(&txnHandle))); \
		if (!txnHandle || !(*txnHandle)) { \
			::napi_throw_error(env, nullptr, fnName " failed: Transaction has already been closed"); \
			return nullptr; \
		} \
	} while (0)

#define ADMIT_TRANSACTION_OPERATION(closedMessage) \
	TransactionOperation transactionOperation(**txnHandle); \
	do { \
		if (const char* refusal = transactionOperation.refusal(closedMessage)) { \
			::napi_throw_error(env, nullptr, refusal); \
			return nullptr; \
		} \
	} while (0)

namespace rocksdb_js {

/**
 * Creates a new `NativeTransaction` object.
 *
 * @param env - The NAPI environment.
 * @param info - The callback info.
 * @returns The new `NativeTransaction` object.
 *
 * @example
 * ```typescript
 * const db = RocksDatabase.open('/path/to/database');
 * const txn = new NativeTransaction(db);
 * txn.putSync('key', 'value');
 * await txn.commit();
 * ```
 */
napi_value Transaction::Constructor(napi_env env, napi_callback_info info) {
	NAPI_CONSTRUCTOR_ARGV_WITH_DATA("Transaction", 2);

	napi_ref exportsRef = reinterpret_cast<napi_ref>(data);
	napi_value exports;
	NAPI_STATUS_THROWS(::napi_get_reference_value(env, exportsRef, &exports));

	napi_value databaseCtor;
	bool isDatabase = false;
	NAPI_STATUS_THROWS(::napi_get_named_property(env, exports, "Database", &databaseCtor));
	NAPI_STATUS_THROWS(::napi_instanceof(env, argv[0], databaseCtor, &isDatabase));
	if (!isDatabase) {
		::napi_throw_error(env, nullptr, "Invalid argument, expected Database instance");
		return nullptr;
	}

	std::shared_ptr<DBHandle>* dbHandle = nullptr;
	NAPI_STATUS_THROWS(::napi_unwrap(env, argv[0], reinterpret_cast<void**>(&dbHandle)));

	if (dbHandle == nullptr || !(*dbHandle)->opened()) {
		::napi_throw_error(env, nullptr, "Database not open");
		return nullptr;
	}

	// THROW_IF_READONLY((*dbHandle)->descriptor, "");

	bool disableSnapshot = false;
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, argv[1], "disableSnapshot", disableSnapshot));

	bool coordinatedRetry = false;
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, argv[1], "coordinatedRetry", coordinatedRetry));

	// After the option getters, which run JavaScript that can close this handle. Held until
	// transactionAdd(): the closables sweep drains transactions before it closes handles.
	if (!(*dbHandle)->descriptor) {
		::napi_throw_error(env, nullptr, "Database not open");
		return nullptr;
	}
	OperationGuard operationGuard((*dbHandle)->descriptor);
	if ((*dbHandle)->descriptor->isClosing()) {
		::napi_throw_error(env, nullptr, "Database is closing!");
		return nullptr;
	}

	// create shared_ptr on heap so it persists after function returns
	std::shared_ptr<TransactionHandle>* txnHandle = new std::shared_ptr<TransactionHandle>(
		std::make_shared<TransactionHandle>(env, *dbHandle, disableSnapshot)
	);
	(*txnHandle)->coordinatedRetry = coordinatedRetry;

	(*dbHandle)->descriptor->transactionAdd(*txnHandle);

	DEBUG_LOG(
		"%p Transaction::Constructor Initializing transaction %llu (dbHandle=%p, dbDescriptor=%p, use_count=%ld)\n",
		(*txnHandle).get(),
		(unsigned long long)(*txnHandle)->id,
		(*txnHandle)->dbHandle.get(),
		(*txnHandle)->dbHandle->descriptor.get(),
		(*txnHandle)->dbHandle.use_count()
	);

	try {
		NAPI_STATUS_THROWS(::napi_wrap(
			env,
			jsThis,
			reinterpret_cast<void*>(txnHandle),
			[](napi_env env, void* data, void* hint) {
				auto* txnHandle = static_cast<std::shared_ptr<TransactionHandle>*>(data);
				DEBUG_LOG("Transaction::Constructor NativeTransaction GC'd (txnHandle=%p, ref count=%ld)\n",
					data, txnHandle->use_count());
				if (*txnHandle) {
					// Must run before the reset: the registry's own strong reference means
					// resetting alone cannot destroy the handle.
					(*txnHandle)->onWrapperCollected();
					(*txnHandle).reset();
				}
				delete txnHandle;
			},
			nullptr, // finalize_hint
			nullptr  // result
		));

		return jsThis;
	} catch (const std::exception& e) {
		delete txnHandle;
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
}

/**
 * Aborts the transaction.
 */
napi_value Transaction::Abort(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("Abort");

	static const char* unresolvedMessage =
		"Transaction was aborted after writing to the transaction log, and its batch could not be marked aborted; "
		"the log store refuses appends until a retry marks it";
	TransactionState txnState = (*txnHandle)->state.load();
	if (txnState == TransactionState::Aborted) {
		if ((*txnHandle)->committedPosition.logSequenceNumber > 0) {
			auto cancellation = (*txnHandle)->cancellation.load();
			if (cancellation == TransactionHandle::Cancellation::None && (*txnHandle)->cancelOnAbort) {
				// a teardown close() owns the abort and has not marked the batch yet
				NAPI_THROW_JS_ERROR("ERR_TRANSACTION_ABANDONED", "Transaction was abandoned after writing to the transaction log");
			}
			auto store = (*txnHandle)->boundLogStore.lock();
			if (cancellation == TransactionHandle::Cancellation::Failed && store &&
				store->isFailedCancellation((*txnHandle)->committedPosition)) {
				NAPI_THROW_JS_ERROR("ERR_TRANSACTION_ABORT_UNRESOLVED", unresolvedMessage);
			}
		}
		return nullptr;
	}
	if (txnState == TransactionState::Committing || txnState == TransactionState::Committed) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_COMMITTED", "Transaction has already been committed");
	}
	bool hadLogWrites = (*txnHandle)->committedPosition.logSequenceNumber > 0;

	// close() drains admitted async work before it deletes `txn`, and that drain
	// can wait on a disk read. On an already-cancelled handle, or a closing
	// descriptor with work in flight, abort does not close or wait. See
	// src/binding/transaction/DESIGN.md.
	const AsyncWorkHandle::IdleCancel idle = (*txnHandle)->cancelIfIdle();
	const bool drainAsyncWork = idle == AsyncWorkHandle::IdleCancel::Busy;
	std::shared_ptr<DBDescriptor> descriptor;
	if (drainAsyncWork) {
		descriptor = (*txnHandle)->owningDescriptor.lock();
	}
	{
		OperationGuard operationGuard(descriptor);
		const bool closeElsewhere = idle == AsyncWorkHandle::IdleCancel::AlreadyCancelled ||
			(drainAsyncWork && (!descriptor || descriptor->isClosing()));

		if (closeElsewhere) {
			// Terminal to later writes and commits now; `state` is that close()'s to set.
			(*txnHandle)->writesAbandoned.store(true, std::memory_order_relaxed);
			if (drainAsyncWork) {
				// A quarantined descriptor never reaches its sweep, so the last read's completion
				// closes it unless a sweep gets there first.
				(*txnHandle)->abortDeferred = true;
				(*txnHandle)->cancelAllAsyncWork();
			}
		} else {
			DEBUG_LOG("Transaction::Abort closing txnHandle=%p txnId=%llu\n", (*txnHandle).get(), (unsigned long long)(*txnHandle)->id);
			(*txnHandle)->close();
		}
	}
	// The pin can make a concurrent last-handle close skip its purge.
	releaseDescriptorPin(descriptor);

	if (hadLogWrites) {
		if ((*txnHandle)->cancellation == TransactionHandle::Cancellation::Resolved) {
			NAPI_RETURN_UNDEFINED();
		}
		if ((*txnHandle)->cancellation == TransactionHandle::Cancellation::Failed) {
			NAPI_THROW_JS_ERROR("ERR_TRANSACTION_ABORT_UNRESOLVED", unresolvedMessage);
		}
		NAPI_THROW_JS_ERROR("ERR_TRANSACTION_ABANDONED", "Transaction was abandoned after writing to the transaction log");
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Releases the staged writes' verification-table write intents without closing
 * the transaction, and bars any later commit or write: the intents are gone, so
 * a commit would publish writes no longer protected against a concurrent
 * reader's cached version. For a handle kept open only for its outstanding read
 * iterators after the writes were replayed onto another transaction — nothing
 * else will ever release those intents, and other writers' coordinated-retry
 * commits park on them. Reads keep working, including read-your-own-writes.
 *
 * VT intents only: RocksDB's own transaction locks (pessimistic mode) are held
 * until the transaction is aborted.
 */
napi_value Transaction::AbandonWrites(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("AbandonWrites");

	TransactionState txnState = (*txnHandle)->state.load();
	if (txnState == TransactionState::Aborted) {
		return nullptr;
	}
	if (txnState == TransactionState::Committing || txnState == TransactionState::Committed) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_COMMITTED", "Transaction has already been committed");
	}

	TransactionOperation operation(**txnHandle);
	if (operation.admitted()) {
		(*txnHandle)->abandonStagedWrites();
	} else {
		// A teardown close() owns the release.
		(*txnHandle)->writesAbandoned.store(true, std::memory_order_relaxed);
	}
	NAPI_RETURN_UNDEFINED();
}

/**
 * Context passed through the RETRY_NOW TSFN; owns the resolve/reject refs.
 * Freed by retryNowFinalize after the TSFN fires.
 */
struct RetryNowContext {
	napi_ref resolveRef;
	napi_ref rejectRef;
};

static void retryNowCallJs(napi_env env, napi_value /*func*/, void* context, void* /*data*/) {
	// env is nullptr when the env is tearing down and this tsfn's queue is
	// being drained as part of that (same as commitCompletionCallJs above) —
	// nothing left to resolve into; retryNowFinalize still runs afterward to
	// free ctx.
	if (env == nullptr) {
		return;
	}
	auto* ctx = reinterpret_cast<RetryNowContext*>(context);
	napi_value global, resolveFn, retryVal;
	::napi_get_global(env, &global);
	::napi_get_reference_value(env, ctx->resolveRef, &resolveFn);
	::napi_create_int32(env, RETRY_NOW_VALUE, &retryVal);
	::napi_call_function(env, global, resolveFn, 1, &retryVal, nullptr);
}

static void retryNowFinalize(napi_env env, void* finalizeData, void* /*hint*/) {
	auto* ctx = reinterpret_cast<RetryNowContext*>(finalizeData);
	if (ctx->resolveRef) ::napi_delete_reference(env, ctx->resolveRef);
	if (ctx->rejectRef) ::napi_delete_reference(env, ctx->rejectRef);
	delete ctx;
}

// Until the timeout registry owns the wake, failure must release the TSFN without
// consuming the commit state's callbacks. Its empty context is freed by the finalizer.
struct PendingRetryNow {
	RetryNowContext* context = new RetryNowContext{};
	napi_threadsafe_function tsfn = nullptr;

	~PendingRetryNow() {
		if (this->tsfn) {
			::napi_release_threadsafe_function(this->tsfn, napi_tsfn_release);
		} else {
			delete this->context;
		}
	}

	void release(napi_ref& resolveRef, napi_ref& rejectRef) {
		this->context->resolveRef = std::exchange(resolveRef, nullptr);
		this->context->rejectRef = std::exchange(rejectRef, nullptr);
		this->context = nullptr;
		this->tsfn = nullptr;
	}
};

/**
 * Bounded wait (ms) for a coordinated-retry commit parked on a conflicting
 * holder's VT lock, selected by ROCKSDB_JS_PARK_TIMEOUT_MS (harper#2001).
 * Default is the top of the 2-5s range this was scoped to: a timeout
 * consumes a coordinatedRetry attempt like a genuine wake would, so a
 * higher default leaves more headroom for a merely-slow (not abandoned)
 * holder before maxRetries exhausts -- a deployment that would rather wait
 * than fail raises this, it cannot disable the bound.
 *
 * Read once per process, like commitThreadMode()/commitDelayMs() below: a park
 * runs on whichever env's JS thread owns the transaction, and ::getenv is not
 * safe against a `process.env` write on another thread (uv_os_setenv ->
 * setenv(3) may reallocate `environ`). Varying it therefore means starting a
 * process with the value already set -- worker-thread `process.env` writes
 * never reach ::getenv at all (core/test_seam.h).
 *
 * Malformed input falls back to the default rather than producing a
 * degenerate effective timeout; a positive value below kMinimum is clamped up
 * to it instead, since the intent there is unambiguous.
 */
static unsigned parkTimeoutMs() {
	static const unsigned ms = []() -> unsigned {
		constexpr unsigned kDefault = 5000;
		constexpr unsigned kMinimum = 50;
		const char* v = ::getenv("ROCKSDB_JS_PARK_TIMEOUT_MS");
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
		unsigned long parsed = ::strtoul(v, &end, 10);
		// parsed == 0 is the one ambiguous input: a literal "0" reads as "disable
		// the bound", which is exactly the unbounded park this exists to prevent,
		// so it falls back to the default like malformed input rather than being
		// honored as an opt-out or clamped up to kMinimum.
		if (end == v || *end != '\0' || errno == ERANGE || parsed > UINT32_MAX || parsed == 0) {
			return kDefault;
		}
		return std::max(kMinimum, static_cast<unsigned>(parsed));
	}();
	return ms;
}

/**
 * The claims one commit attempt holds on the generations its batch names
 * (invariant 24). Taken once at admission, before any transaction-log byte is
 * written, and released right after `txn->Commit()` returns. Holds no
 * reference to the descriptor: one here would make a close racing the commit
 * skip its purge (the HarperFast/rocksdb-js#672 hazard), so the caller passes
 * the descriptor it already holds, and the destructor — every other exit —
 * releases the counts without reclaiming, leaving the generation in `retiring`
 * for the next retry point.
 */
struct ColumnFamilyCommitClaim final {
	InlineVector<std::shared_ptr<ColumnFamilyDescriptor>, 2> claimed;

	ColumnFamilyCommitClaim() = default;
	ColumnFamilyCommitClaim(const ColumnFamilyCommitClaim&) = delete;
	ColumnFamilyCommitClaim& operator=(const ColumnFamilyCommitClaim&) = delete;

	~ColumnFamilyCommitClaim() {
		this->release(nullptr);
	}

	rocksdb::Status admit(const ColumnFamilySet& touched, DBDescriptor& descriptor) {
		// Storage for every claim is secured before the first claim is
		// published, so recording one can never fail after its count was taken.
		try {
			const size_t total = touched.size();
			if (total > decltype(this->claimed)::inlineCapacity) {
				this->claimed.overflow.reserve(total - decltype(this->claimed)::inlineCapacity);
			}
		} catch (...) {
			return rocksdb::Status::MemoryLimit();
		}
		rocksdb::Status status;
		touched.forEach([this, &status, &descriptor](const TouchedColumnFamily& touchedColumn) {
			if (!status.ok()) {
				return;
			}
			std::shared_ptr<ColumnFamilyDescriptor> column = touchedColumn.descriptor.lock();
			bool reclaimNow = false;
			if (column && column->lifetime.admit(reclaimNow)) {
				this->claimed.add(std::move(column));
				return;
			}
			if (column && reclaimNow) {
				descriptor.reclaimColumnFamily(column);
			}
			try {
				status = column
					? rocksdb::Status::ColumnFamilyDropped("Column family \"" + column->name + "\" was dropped")
					: rocksdb::Status::ColumnFamilyDropped("Column family was dropped and reclaimed");
			} catch (...) {
				status = rocksdb::Status::ColumnFamilyDropped();
			}
		});
		if (!status.ok()) {
			this->release(&descriptor);
		}
		return status;
	}

	void release(DBDescriptor* descriptor) noexcept {
		this->claimed.forEach([descriptor](const std::shared_ptr<ColumnFamilyDescriptor>& column) {
			if (descriptor) {
				descriptor->releaseCommitClaim(column);
			} else {
				column->lifetime.release();
			}
		});
		this->claimed.clear();
	}
};

/**
 * State for the `Commit` async work.
 */
static void purgeAfterCommit(std::shared_ptr<DBDescriptor> descriptor) noexcept;

struct TransactionCommitState final : BaseAsyncState<std::shared_ptr<TransactionHandle>> {
	bool hasLog;
	std::shared_ptr<DBDescriptor::CommitCompletion> completion;
	ColumnFamilyCommitClaim claim;
	// Set and read by async commits only.
	std::weak_ptr<DBDescriptor> descriptor;
	std::shared_ptr<DBDescriptor> libuvDescriptor;
	DBDescriptor* operationDescriptor = nullptr;
	bool descriptorOperationActive = false;
	const bool parksOnBusy;
	// Slot pointers captured before releaseIntent() for coordinated-retry parking.
	std::vector<std::atomic<uint64_t>*> savedSlots;
	std::weak_ptr<ParkTimeoutRegistry> parkTimeouts;
	// Refused on an older transaction's write intent before writing the batch: nothing was logged.
	bool refusedBeforeLog = false;
	const char* errorCode = nullptr;

	// Reads no `handle->dbHandle`: a foreign close() resets it, so an async commit captures
	// `descriptor` and `parkTimeouts` only once registered with the transaction.
	TransactionCommitState(
		napi_env env,
		const std::shared_ptr<TransactionHandle>& handle,
		bool async
	) :
		BaseAsyncState<std::shared_ptr<TransactionHandle>>(env, handle),
		hasLog(false),
		parksOnBusy(async && handle && handle->coordinatedRetry) {}

	void registerDescriptorOperation(std::shared_ptr<DBDescriptor> descriptor) {
		this->libuvDescriptor = std::move(descriptor);
		this->registerDescriptorOperation(this->libuvDescriptor.get());
	}

	void registerDescriptorOperation(DBDescriptor* descriptor) {
		this->operationDescriptor = descriptor;
		++this->operationDescriptor->operationsInFlight;
		this->descriptorOperationActive = true;
	}

	void releaseDescriptorOperation() noexcept {
		if (!this->descriptorOperationActive) {
			return;
		}
		this->descriptorOperationActive = false;
		DBDescriptor* descriptor = this->operationDescriptor;
		this->operationDescriptor = nullptr;
		if (--descriptor->operationsInFlight == 0 && descriptor->isClosing()) {
			descriptor->operationsInFlight.notify_all();
		}
	}

	~TransactionCommitState() override {
		this->releaseDescriptorOperation();
		purgeAfterCommit(std::move(this->libuvDescriptor));
	}
};

static void purgeAfterCommit(std::shared_ptr<DBDescriptor> descriptor) noexcept {
	releaseDescriptorPin(descriptor);
}

/** Owns commit setup until work is successfully handed to a native executor. */
struct PendingTransactionCommitState final {
	napi_env env;
	std::unique_ptr<TransactionCommitState> state;
	bool asyncWorkRegistered = false;
	// Set once registerCommitCompletion() has accounted this commit on its completion.
	bool completionRegistered = false;

	PendingTransactionCommitState(napi_env env, std::unique_ptr<TransactionCommitState> state) : env(env), state(std::move(state)) {}

	~PendingTransactionCommitState() {
		if (!this->state) {
			return;
		}
		if (this->state->handle) {
			this->state->handle->state.transition(TransactionState::Committing, TransactionState::Pending);
		}
		if (this->state->resolveRef) {
			::napi_delete_reference(this->env, this->state->resolveRef);
			this->state->resolveRef = nullptr;
		}
		if (this->state->rejectRef) {
			::napi_delete_reference(this->env, this->state->rejectRef);
			this->state->rejectRef = nullptr;
		}
		if (this->state->asyncWork) {
			this->state->deleteAsyncWork();
		}
		if (this->asyncWorkRegistered) {
			// Unregister before ~TransactionCommitState releases its descriptor
			// pin; a deferred purge may immediately enter the closables sweep.
			this->state->signalExecuteCompleted();
		} else {
			this->state->completed.store(true);
		}
		if (this->completionRegistered) {
			// An accounted commit that never dispatches would keep this env's loop alive.
			this->state->completion->finish(this->env);
		}
	}

	TransactionCommitState* get() const {
		return this->state.get();
	}

	TransactionCommitState* release() {
		return this->state.release();
	}
};

static void rejectRetryNowSetupFailure(
	napi_env env,
	TransactionCommitState* state,
	napi_status status
) {
	napi_value error = nullptr;
	bool exceptionPending = false;
	if (::napi_is_exception_pending(env, &exceptionPending) == napi_ok && exceptionPending) {
		::napi_get_and_clear_last_exception(env, &error);
	}
	if (error == nullptr) {
		std::string detail = "Failed to initialize coordinated retry: " +
			getNapiExtendedError(env, status);
		napi_value message;
		if (::napi_create_string_utf8(env, detail.c_str(), detail.size(), &message) == napi_ok) {
			::napi_create_error(env, nullptr, message, &error);
		}
	}
	if (error == nullptr) {
		::napi_get_and_clear_last_exception(env, &error);
	}
	if (error == nullptr) {
		::napi_get_undefined(env, &error);
	}
	state->callReject(error);
}
/** An attempt behind an older transaction's write intent (transaction/DESIGN.md, "Write-intent refusal"). */
static const rocksdb::Status& intentRefusal() {
	static const rocksdb::Status status =
		rocksdb::Status::Busy("an older transaction holds a write intent on one of this transaction's keys");
	return status;
}

/**
 * Must run after admission: its claims keep the batch's column families from being dropped, as
 * RocksDB requires (transaction/DESIGN.md, "Conflict check before the log write").
 */
static rocksdb::Status checkBeforeLog(TransactionHandle& txnHandle, const DBDescriptor& descriptor) {
#ifdef ROCKSDB_HAS_CHECK_OPTIMISTIC_TRANSACTION_FOR_CONFLICTS
	// Only where RocksDB itself already runs this check off the write thread, without the DB mutex.
	if (txnHandle.abortMarkers && descriptor.parallelValidation &&
		!prelogConflictCheckDisabled().load(std::memory_order_relaxed) &&
		(txnHandle.retries > 0 || !prelogConflictCheckRetriesOnly().load(std::memory_order_relaxed))) {
		rocksdb::Status status = rocksdb::CheckOptimisticTransactionForConflicts(txnHandle.txn);
		if (status.IsBusy() || status.IsTryAgain()) {
			txnHandle.lastConflictKind = TransactionHandle::ConflictCheckBeforeLog;
		}
		return status;
	}
#else
	(void)txnHandle;
	(void)descriptor;
#endif
	return rocksdb::Status::OK();
}

/** Writes the handle's batch, recording what an abort marker would name. */
static void writeLogBatch(TransactionHandle& txnHandle, TransactionLogStore& store) {
	txnHandle.batchTimestamp = txnHandle.logEntryBatch->timestamp;
	txnHandle.cancelOnAbort = txnHandle.abortMarkers;
	if (txnHandle.cancelOnAbort) {
		store.abortMarkersInUse.store(true, std::memory_order_relaxed);
	}
	store.writeBatch(*txnHandle.logEntryBatch, txnHandle.committedPosition, &txnHandle.batchAddress, txnHandle.cancelOnAbort);
}

/**
 * Log-lane stage of the commit: validates the handle and writes the
 * transaction-log batch (recording the committed position). Runs on the
 * database's log lane, on a libuv threadpool thread in the legacy path (which
 * runs both stages back to back), or inline in commitSync(). A pass-through
 * no-op for transactions with no log entries so total dispatch order is
 * preserved into the commit lane.
 */
static void executeLogWork(TransactionCommitState* state) {
	auto txnHandle = state->handle;
	if (!txnHandle) {
		DEBUG_LOG("%p Transaction::Commit ERROR: Called with nullptr txnHandle\n", txnHandle.get());
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
	} else if (txnHandle->isCancelled()) {
		DEBUG_LOG("%p Transaction::Commit ERROR: Called with txnHandle cancelled\n", txnHandle.get());
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
	} else if (!txnHandle->dbHandle) {
		// Defensive: close() resets dbHandle only after draining this commit's registration.
		DEBUG_LOG("%p Transaction::Commit ERROR: Called with nullptr dbHandle\n", txnHandle.get());
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
	} else if (!state->operationDescriptor || state->operationDescriptor->isClosing()) {
		// The commit's descriptor operation keeps this alive; `dbHandle->descriptor` is owner-thread-only.
		DEBUG_LOG("%p Transaction::Commit ERROR: Called with database closing\n", txnHandle.get());
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
	} else if (txnHandle->logEntryBatch && txnHandle->dbHandle->isCancelled()) {
		// A conflict after the log write could not be retried through the closed handle, stranding the
		// batch; refuse before writing it.
		DEBUG_LOG("%p Transaction::Commit ERROR: Called with log entries and handle closed\n", txnHandle.get());
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
	} else if (rocksdb::Status admission = state->claim.admit(txnHandle->touchedColumnFamilies, *state->operationDescriptor);
		!admission.ok()) {
		DEBUG_LOG("%p Transaction::Commit refused at admission for transaction %llu: %s\n",
			txnHandle.get(), (unsigned long long)txnHandle->id, admission.ToString().c_str());
		state->status = admission;
	} else if (txnHandle->logEntryBatch) {
		DEBUG_LOG("%p Transaction::Commit Committing log entries for transaction %llu\n",
			txnHandle.get(), (unsigned long long)txnHandle->id);
		auto store = txnHandle->boundLogStore.lock();
		if (txnHandle->intentConflictSlot) {
			txnHandle->lastConflictKind = TransactionHandle::ConflictIntentBeforeLog;
			state->refusedBeforeLog = true;
			state->status = intentRefusal();
		} else if (rocksdb::Status check = checkBeforeLog(*txnHandle, *state->operationDescriptor); !check.ok()) {
			state->refusedBeforeLog = true;
			state->status = check;
		} else if (store) {
			try {
				// write the batch to the store
				writeLogBatch(*txnHandle, *store);
				// free the batch after writing to avoid memory leak
				txnHandle->logEntryBatch.reset();
				state->hasLog = true;
			} catch (const std::exception& e) {
				DEBUG_LOG("%p Transaction::Commit ERROR: writeBatch failed for transaction %llu: %s\n", txnHandle.get(), (unsigned long long)txnHandle->id, e.what());
				state->status = rocksdb::Status::Aborted(e.what());
				state->errorCode = "ERR_TRANSACTION_LOG_WRITE";
			}
		} else {
			DEBUG_LOG("%p Transaction::Commit ERROR: Log store not found for transaction %llu\n", txnHandle.get(), (unsigned long long)txnHandle->id);
			state->status = rocksdb::Status::Aborted("Log store not found for transaction");
			state->errorCode = "ERR_LOG_STORE_NOT_FOUND";
		}
	}
}

/**
 * Commit-lane stage of the commit: commits the RocksDB transaction and records
 * the committed position against the RocksDB sequence number. Runs on the
 * database's commit lane, on a libuv threadpool thread in the legacy path, or
 * inline in commitSync(). Always runs after executeLogWork on the same state; skips
 * the RocksDB commit if the log stage failed. This stage's commitFinished can
 * run concurrently with the log lane's writeBatch for a later transaction —
 * the store synchronizes the shared position state on dataSetsMutex (the same
 * interleaving the legacy multi-threaded libuv path exercised).
 */
static void executeCommitWork(TransactionCommitState* state) {
	auto txnHandle = state->handle;
	DBDescriptor* descriptor = state->operationDescriptor;
	if (!txnHandle || !descriptor) {
		if (state->status.ok()) {
			state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
		}
		state->claim.release(nullptr);
	} else {
		// ensure the log stage (or handle validation) hasn't errored
		if (!state->status.ok()) {
			state->claim.release(descriptor);
			if (state->refusedBeforeLog) {
				// A failed conflict check has no holder to wait for: the conflicting writer committed.
				if (state->parksOnBusy && txnHandle->intentConflictSlot) {
					state->savedSlots = { txnHandle->intentConflictSlot };
				}
				txnHandle->releaseIntent();
			}
			if (state->status.IsColumnFamilyDropped()) {
				txnHandle->abandonStagedWrites();
			}
		}
		if (state->status.ok()) {
			// Test seam: stall immediately before the RocksDB commit, with the
			// async work still registered and `txn` about to be dereferenced.
			// This is the window TransactionHandle::close()'s bounded drain is
			// supposed to protect: if close() gives up and destroys `txn`, this
			// thread then commits through a destroyed transaction. Distinct from
			// ROCKSDB_JS_COMMIT_DELAY_MS, which fires after execute completes and
			// therefore cannot exercise the drain at all. Noop in production.
			if (const int executeDelayMs = commitExecuteDelayMsFlag().load(std::memory_order_relaxed);
				executeDelayMs > 0) {
				transactionCommitExecuteDelayActive().store(true, std::memory_order_release);
				std::this_thread::sleep_for(std::chrono::milliseconds(executeDelayMs));
				transactionCommitExecuteDelayActive().store(false, std::memory_order_release);
			}
			std::atomic<uint64_t>* refusedOn =
				txnHandle->committedPosition.logSequenceNumber > 0 ? txnHandle->intentConflictSlot : nullptr;
			if (refusedOn) {
				txnHandle->lastConflictKind = TransactionHandle::ConflictIntentAfterLog;
				txnHandle->notePinnedConflict();
				state->status = intentRefusal();
			} else if (testForceTryAgain()) {
				// Test seam: strand this commit. Roll back so no data lands, then report TryAgain
				// so the retry path (reset onto a fresh snapshot + re-run) is exercised. A failed
				// rollback (e.g. underlying DB corruption) is a real error, not a simulated one —
				// surface it rather than masking it behind the forced TryAgain.
				rocksdb::Status rollbackStatus = txnHandle->txn->Rollback();
				state->status = rollbackStatus.ok()
					? rocksdb::Status::TryAgain("forced stranded snapshot (test seam)")
					: rollbackStatus;
			} else {
				state->status = txnHandle->txn->Commit();
			}
			state->claim.release(descriptor);

			if (!refusedOn && (state->status.IsBusy() || state->status.IsTryAgain())) {
				txnHandle->lastConflictKind = TransactionHandle::ConflictAtCommit;
				txnHandle->notePinnedConflict();
			}

			// For coordinated retry: save slot pointers before
			// releaseIntent() clears them so the complete callback
			// can park on any new lock installed on those slots.
			if (state->status.IsBusy() && state->parksOnBusy) {
				if (refusedOn) {
					state->savedSlots = { refusedOn };
				} else {
					state->savedSlots = txnHandle->lockedVTSlots;
				}
			}

			// Release VT locks that were installed at putSync/removeSync
			// time, regardless of commit outcome (success or IsBusy).
			if (!txnHandle->lockedVTSlots.empty()) {
				txnHandle->releaseIntent();
			}
		}

		// Publish the log entries (advance the committed-read watermark) only when the data
		// transaction actually committed. IsBusy and TryAgain are both retried on a reset
		// transaction (committedPosition survives, so the WAL batch is not rewritten — #668),
		// and the eventual successful commit is what publishes. A hard error is abandoned:
		// close()'s commitAborted drops the position from the uncommitted set so it stops
		// pinning the watermark (the bytes themselves cannot be unwritten — abandoning a
		// logged transaction remains the loudly-flagged ERR_TRANSACTION_ABANDONED case).
		// Gating on !IsBusy (rather than ok()) published on a failed TryAgain commit, making
		// the entry visible while the record was rolled back and only re-committed later on a
		// retry — a change-feed entry ahead of its data for every reader in that window.
		if (txnHandle->committedPosition.logSequenceNumber > 0 && state->status.ok()) {
			auto store = txnHandle->boundLogStore.lock();
			if (store) {
				rocksdb::DB* db = descriptor->db.get();
				store->commitFinished(txnHandle->committedPosition, [db]() { return db->GetLatestSequenceNumber(); });
				txnHandle->recordPinnedTime(*store);
			} else {
				DEBUG_LOG("%p Transaction::Commit ERROR: Log store not found for transaction, log number: %u id: %llu\n", txnHandle.get(), txnHandle->committedPosition.logSequenceNumber, (unsigned long long)txnHandle->id);
				state->status = rocksdb::Status::Aborted("Log store not found for transaction");
			}
		}

		if (state->status.ok()) {
			DEBUG_LOG("%p Transaction::Commit Emitted committed event (txnId=%llu)\n", txnHandle.get(), (unsigned long long)txnHandle->id);
			// close() settles state only after this execute drains, so nothing else has moved it. A miss
			// means close() ran concurrently: it may be freeing `txn`, and it would cancel the batch just
			// published although RocksDB committed it. Nothing past that point is safe.
			const bool committed = txnHandle->state.transition(TransactionState::Committing, TransactionState::Committed);
			ROCKSDB_JS_CHECK(committed, "Commit left Committing before its execute finished");
			descriptor->notify("committed", nullptr);
		} else if (state->status.IsBusy() || state->status.IsTryAgain()) {
			DEBUG_LOG("%p Transaction::Commit ERROR: Commit failed with %s, resetting transaction\n",
				txnHandle.get(), state->status.IsBusy() ? "IsBusy" : "TryAgain");
			// Clear/delete the previous transaction and create a new one so the retry re-drives the
			// commit. resetTransaction preserves committedPosition (the WAL batch stays write-once,
			// #668) but takes a fresh RocksDB snapshot: IsBusy converges by re-tracking keys at the
			// current sequence, and TryAgain — whose snapshot was stranded outside the memtable
			// window after a flush, so recommitting the same transaction re-checks the same lost
			// history forever (harper#1695) — converges because the re-run reads and validates
			// against current state instead. The caller must re-run the transaction body so the
			// reads are re-taken on the new snapshot (db.transaction()'s retry loop does this).
			// The caller re-runs the body through this handle, so one still closed ends the commit.
			if (txnHandle->dbHandle && !txnHandle->dbHandle->isCancelled()) {
				// A throw must not leave this execute: on a commit thread or libuv worker it terminates the
				// process.
				bool resetFailed = true;
				try {
					txnHandle->resetTransaction(descriptor);
					resetFailed = false;
				} catch (const std::bad_alloc&) {
					state->status = rocksdb::Status::MemoryLimit();
					state->errorCode = OUT_OF_MEMORY_CODE;
				} catch (...) {
					state->status = rocksdb::Status::Aborted();
				}
				if (resetFailed) {
					// The old batch survives the failed reset, but its write intents were released above,
					// so it must never commit. abandonStagedWrites() sets the flag before anything that
					// can throw.
					try {
						txnHandle->abandonStagedWrites();
					} catch (...) {
					}
				}
			} else {
				state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
			}
		}
	}
	state->claim.release(nullptr);
	// signal that execute handler is complete
	state->signalExecuteCompleted();
}

// forward declaration; defined after completeCommitWork
static void commitCompletionCallJs(napi_env env, napi_value jsCallback, void* context, void* data);

static void createCommitError(napi_env env, const TransactionCommitState& state, napi_value& error) {
	if (state.errorCode) {
		const char* message = state.status.getState();
		rocksdb_js::createJSError(env, state.errorCode, message ? message : state.status.ToString().c_str(), error);
	} else {
		ROCKSDB_CREATE_ERROR_LIKE_VOID(error, state.status, "Transaction commit failed");
	}
	// #668: writeBatch is skipped on an IsBusy/TryAgain retry once the WAL batch is durable
	// (committedPosition set), so this attempt may not have logged. Fall back to committedPosition
	// so the retry heuristic still treats the transaction as logged.
	napi_value hasLogValue;
	bool hasLog = state.hasLog || (state.handle && state.handle->committedPosition.logSequenceNumber > 0);
	if (::napi_get_boolean(env, hasLog, &hasLogValue) == napi_ok) {
		::napi_set_named_property(env, error, "hasLog", hasLogValue);
	}
	napi_value refusedValue;
	if (state.refusedBeforeLog && ::napi_get_boolean(env, true, &refusedValue) == napi_ok) {
		::napi_set_named_property(env, error, "refusedBeforeLog", refusedValue);
	}
}

/**
 * Runs no JavaScript, so commitSync() can call it while still holding its descriptor operation; the
 * caller builds the error for a failed commit afterwards with createCommitError().
 */
static bool settleCommit(TransactionCommitState* state) {
	if (state->status.ok()) {
		if (state->handle) {
			DEBUG_LOG("%p Transaction::Commit Complete closing (txnId=%llu)\n", state->handle.get(), (unsigned long long)state->handle->id);
			state->handle->close();
		}
		return true;
	}
	// Fails, leaving Aborted, when a foreign close() already settled it and deleted txn.
	if (state->handle) {
		state->handle->state.transition(TransactionState::Committing, TransactionState::Pending);
	}
	// A failed commit is deliberately left open for the caller to retry or abort; there is no
	// caller left, so release it here rather than leaving it registered forever.
	if (state->handle && state->handle->wrapperCollected.load()) {
		state->handle->close();
	}
	return false;
}

/**
 * Completes the commit on the JS thread: resolves/rejects the commit promise,
 * handles the coordinated-retry parking, and closes the transaction handle.
 * Shared by the legacy async-work complete callback and the commit-thread
 * tsfn callback. Does NOT free the state.
 */
static void settleCommitWork(napi_env env, TransactionCommitState* state) {
	if (
		state->status.IsBusy() &&
		state->handle &&
		state->handle->coordinatedRetry) {
		// Coordinated-retry path: signal RETRY_NOW to JS instead of
		// rejecting. The native layer may park on an active VT lock
		// before firing the resolve, so JS retries only after the
		// conflicting transaction has released its write intent.
		// Intentionally IsBusy-only: RETRY_NOW parks on the conflicting
		// holder's VT-slot lock, and TryAgain (stranded snapshot after a
		// flush) has no lock holder to park on — it takes the normal
		// reject→reset→retry path below instead.
		state->handle->state.transition(TransactionState::Committing, TransactionState::Pending);

		// Nobody is left to act on RETRY_NOW — the resolve below fires into a dropped promise chain.
		if (state->handle->wrapperCollected.load()) {
			state->handle->close();
		}

		bool parked = false;
		VerificationTable* vt = DBSettings::getInstance().getVerificationTableRaw();
		std::shared_ptr<ParkTimeoutRegistry> parkTimeouts = state->parkTimeouts.lock();
		unsigned timeoutMs = parkTimeoutMs();
		if (state->handle->parkDeadline > 0) {
			double remaining = state->handle->parkDeadline -
				static_cast<double>(std::chrono::duration_cast<std::chrono::milliseconds>(
					std::chrono::system_clock::now().time_since_epoch()
				)
						.count());
			timeoutMs = remaining < 1 ? 0 : static_cast<unsigned>(std::min<double>(timeoutMs, remaining));
		}
		// Past the deadline nothing parks: RETRY_NOW resolves at once, so the caller can give up.
		static const std::vector<std::atomic<uint64_t>*> noSlots;
		for (auto* slot : timeoutMs > 0 ? state->savedSlots : noSlots) {
			// refTrackerIfLocked takes a temporary reference under the VT
			// writer mutex, so the tracker cannot be freed by a concurrent
			// releaseWriteIntent between loading the slot and referencing it
			// (the old load-then-incref use-after-free).
			LockTracker* t = vt ? vt->refTrackerIfLocked(slot) : nullptr;
			if (!t) continue;
			auto unrefTracker = [vt](LockTracker* tracker) { vt->unrefTracker(tracker); };
			std::unique_ptr<LockTracker, decltype(unrefTracker)> tracker(t, unrefTracker);

			// Create a TSFN that calls resolve(RETRY_NOW) when fired.
			napi_value resource_name;
			napi_status resourceStatus = ::napi_create_string_latin1(
				env, "transaction.retry", NAPI_AUTO_LENGTH, &resource_name
			);
			if (resourceStatus != napi_ok) {
				rejectRetryNowSetupFailure(env, state, resourceStatus);
				return;
			}

			if (consumeAsyncExceptionForTesting(AsyncExceptionStage::RetryContext)) {
				throw std::bad_alloc();
			}
			PendingRetryNow retry;
			napi_status tsfnStatus = ::napi_create_threadsafe_function(
				env, nullptr, nullptr, resource_name,
				0, 1,
				retry.context, retryNowFinalize,
				retry.context, retryNowCallJs,
				&retry.tsfn
			);
			if (tsfnStatus != napi_ok) {
				rejectRetryNowSetupFailure(env, state, tsfnStatus);
				return;
			}
			napi_threadsafe_function tsfn = retry.tsfn;
			if (consumeAsyncExceptionForTesting(AsyncExceptionStage::RetryTsfn)) {
				throw std::bad_alloc();
			}
			// Must stay ref'd: see "Pending-wake threadsafe functions" in
			// database/DESIGN.md.

			// Exactly-once gate: independent of `ctx` so a loser arriving after
			// the winner's ctx/tsfn are already gone just loses the CAS.
			auto fired = std::make_shared<std::atomic<bool>>(false);

			// #741 bound (harper#2001): resolves RETRY_NOW after
			// ROCKSDB_JS_PARK_TIMEOUT_MS if the holder never releases. 0 both
			// when the descriptor is closing and when there is no descriptor
			// at all (DBHandle::close() can reset it concurrently) -- either
			// way there is no timeout thread behind this park.
			uint64_t parkId = parkTimeouts && timeoutMs > 0
				? parkTimeouts->schedule(env, timeoutMs, tsfn, fired)
				: 0;
			// No JS callback can run until this completion returns to the event loop.
			retry.release(state->resolveRef, state->rejectRef);

			if (parkId == 0) {
				// No timeout thread behind this park -- resolve now rather
				// than register with the LockTracker unbounded. No exactly-once
				// gate: `schedule` returns 0 only before it publishes `fired`,
				// and the wake callback below is not built yet, so this side
				// owns the park outright.
				// A closing tsfn (env teardown racing this resolve) must not be
				// touched again -- see the matching guard in
				// ParkTimeoutRegistry::resolve.
				if (::napi_call_threadsafe_function(tsfn, nullptr, napi_tsfn_nonblocking) == napi_ok) {
					::napi_release_threadsafe_function(tsfn, napi_tsfn_release);
				}
				parked = true;
				break;
			}

			// weak_ptr, not raw: the park cancels this registration when it
			// ends, but a callback wake() has already claimed still runs, so
			// it can outlive the park registry (e.g. a foreign-dbId tracker from
			// a colliding VT slot woken while this database closes). `.lock()`
			// failing means ParkTimeoutRegistry::shutdown already resolved this
			// park at close.
			// The weak reference is deliberately to the registry and not to the
			// descriptor: this runs inline under the process-global VT
			// `writerMutex_`, where re-entering DBRegistry can self-deadlock and
			// where a transient descriptor ref would perturb the use_count that
			// PurgeIfUnreferenced decides on (see the ParkTimeoutRegistry docs).
			std::weak_ptr<ParkTimeoutRegistry> weakParks = parkTimeouts;
			std::weak_ptr<std::atomic<bool>> weakFired = fired;
			auto fireOnce = [weakParks, weakFired, parkId]() {
				auto fired = weakFired.lock();
				if (!fired || fired->load(std::memory_order_acquire)) {
					return;
				}
				if (auto parks = weakParks.lock()) {
					parks->fire(parkId);
				}
			};

			// Register wake callback; if the tracker already fired wake()
			// before we got here, nothing is registered and we call+release
			// the TSFN immediately (async on the JS thread). A registration
			// that fails to allocate takes the same path rather than throwing
			// out of a commit completion.
			LockTracker::WakeRegistration registration;
			try {
				registration = t->addWakeCallback(fireOnce);
			} catch (...) {
			}
			if (registration) {
				parkTimeouts->attachWakeRegistration(parkId, std::move(registration));
			} else {
				fireOnce();
			}

			parked = true;
			break;
		}

		if (!parked) {
			napi_value retryVal;
			napi_status retryStatus = ::napi_create_int32(env, RETRY_NOW_VALUE, &retryVal);
			if (retryStatus == napi_ok) {
				state->callResolve(retryVal);
			} else {
				rejectRetryNowSetupFailure(env, state, retryStatus);
			}
		}
		return;
	}

	if (settleCommit(state)) {
		state->callResolve();
	} else {
		napi_value error;
		createCommitError(env, *state, error);
		state->callReject(error);
	}
}

static void completeCommitWork(napi_env env, TransactionCommitState* state) noexcept {
	// Before rejection can run JS: a failed attempt must already be abortable/retryable.
	if (!state->status.ok() && state->handle) {
		state->handle->state.transition(TransactionState::Committing, TransactionState::Pending);
	}
	runAsyncComplete(env, state, [&] { settleCommitWork(env, state); });
}

/**
 * TSFN callback: completes a commit dispatched to the commit thread on the
 * originating JS thread, accounts the completion (unref-ing the tsfn when the
 * env goes idle), and frees the state.
 */
static void commitCompletionCallJs(napi_env env, napi_value jsCallback, void* context, void* data) {
	TransactionCommitState* state = reinterpret_cast<TransactionCommitState*>(data);
	std::shared_ptr<DBDescriptor> descriptor = state->descriptor.lock();

	// env is nullptr when the env is tearing down; nothing left to resolve and
	// the descriptor's per-env tsfn is being released — do not touch napi.
	if (env != nullptr) {
		completeCommitWork(env, state);
		state->completion->finish(env);
	} else if (state->handle) {
		// Still close the txn handle so it is removed from the descriptor's
		// transactions map and the native RocksDB transaction is destroyed —
		// the descriptor may be shared with (and outlive us on) other envs.
		state->handle->close();
	}

	delete state;
	purgeAfterCommit(std::move(descriptor));
}

/**
 * How async commits are executed, selected by ROCKSDB_JS_COMMIT_THREAD:
 * - `0` / `false`: legacy path — one libuv async-work item per commit.
 * - unset / anything else (default): each commit runs its log write and its
 *   RocksDB commit back to back on one of the database's commit threads (up
 *   to `commitThreads`; with one, in dispatch order). Log writes serialize on
 *   the store's write mutex.
 * - `2`: two-lane pipeline — the log lane writes transaction-log batches in
 *   dispatch order, then forwards each commit to the commit threads. Measured
 *   slower than the default for a caller with one commit in flight (an extra
 *   thread handoff per commit) and no faster under concurrency; selectable
 *   for evaluation on real workloads.
 */
enum class CommitThreadMode {
	Legacy,
	SingleLane,
	TwoLane
};

static CommitThreadMode commitThreadMode() {
	static const CommitThreadMode mode = []() {
		const char* v = ::getenv("ROCKSDB_JS_COMMIT_THREAD");
		if (v != nullptr && (::strcmp(v, "0") == 0 || ::strcmp(v, "false") == 0)) {
			return CommitThreadMode::Legacy;
		}
		if (v != nullptr && ::strcmp(v, "2") == 0) {
			return CommitThreadMode::TwoLane;
		}
		return CommitThreadMode::SingleLane;
	}();
	return mode;
}

/**
 * Test-only seam: milliseconds the commit thread sleeps after executing the
 * commit and before calling back into JS. Widens the window in which env
 * teardown can race an in-flight commit completion so the worker-teardown
 * test reproduces deterministically. Zero (unset) in production.
 */
static unsigned commitDelayMs() {
	static const unsigned ms = []() -> unsigned {
		const char* v = ::getenv("ROCKSDB_JS_COMMIT_DELAY_MS");
		return v != nullptr ? static_cast<unsigned>(::atoi(v)) : 0;
	}();
	return ms;
}

static void throwAtCommitDispatchForTesting() {
	if (consumeAsyncExceptionForTesting(AsyncExceptionStage::CommitDispatch)) {
		throw std::bad_alloc();
	}
}

/**
 * After registration the pause ends once a closer cancels the transaction: that closer is draining on
 * this registration.
 */
static void pauseAtCommitAdmissionForTesting(const TransactionHandle& txnHandle, bool registered) {
	if (transactionCommitAdmissionDelayMs().load(std::memory_order_acquire) <= 0 ||
		transactionCommitAdmissionDelayRegistered().load(std::memory_order_acquire) != registered) {
		return;
	}
	const int delayMs = transactionCommitAdmissionDelayMs().exchange(0, std::memory_order_acq_rel);
	if (delayMs <= 0) {
		return;
	}
	transactionCommitAdmissionDelayActive().store(true, std::memory_order_release);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(delayMs);
	while (transactionCommitAdmissionDelayActive().load(std::memory_order_acquire) &&
		!(registered && txnHandle.isCancelled()) &&
		std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	transactionCommitAdmissionDelayActive().store(false, std::memory_order_release);
}

/**
 * Commits the transaction.
 */
napi_value Transaction::Commit(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	napi_value resolve = argv[0];
	napi_value reject = argv[1];
	UNWRAP_TRANSACTION_HANDLE("Commit");

	// The rejection order matches CommitSync's (aborted before abandoned — a handle that is both
	// reports the abort, which is the more specific state). Only a concurrent close() is decided
	// after the allocations below, and stateOwner releases them.
	TransactionState txnState = (*txnHandle)->state.load();
	if (txnState == TransactionState::Aborted) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_ABORTED", "Transaction has already been aborted");
	}
	if ((*txnHandle)->writesAbandoned.load(std::memory_order_relaxed)) {
		NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned and can no longer be committed");
	}
	if (txnState == TransactionState::Committing || txnState == TransactionState::Committed) {
		// already committed
		napi_value global;
		NAPI_STATUS_THROWS(::napi_get_global(env, &global));
		NAPI_STATUS_THROWS(::napi_call_function(env, global, resolve, 0, nullptr, nullptr));
		return nullptr;
	}
	(*txnHandle)->closeIterators();

	// Keep the descriptor pin alive until setup cleanup releases its operation
	// claim: locals are destroyed in reverse declaration order, so stateOwner
	// must be destroyed before descriptor, including on N-API setup failures.
	std::shared_ptr<DBDescriptor> descriptor;
	auto stateOwner = PendingTransactionCommitState(
		env,
		std::make_unique<TransactionCommitState>(env, *txnHandle, /*async=*/true)
	);
	TransactionCommitState* state = stateOwner.get();
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	DEBUG_LOG("%p Transaction::Commit Setting state to committing\n", (*txnHandle).get(), (*txnHandle)->id);
	// Only a foreign close() can have moved Pending since the check above, and it settles Aborted.
	if (!(*txnHandle)->state.transition(TransactionState::Pending, TransactionState::Committing)) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_ABORTED", "Transaction has already been aborted");
	}

	const bool admissionPauseArmed = transactionCommitAdmissionDelayMs().load(std::memory_order_relaxed) > 0;
	if (admissionPauseArmed) {
		pauseAtCommitAdmissionForTesting(**txnHandle, /*registered=*/false);
	}
	// Registered before anything reads `dbHandle`: a foreign close() resets it from its own thread,
	// so it must either wait for this commit or refuse it here. Refusal means cancellation was
	// already published; that close() settles the state to Aborted.
	if (!(*txnHandle)->registerAsyncWork()) {
		napi_value error;
		rocksdb_js::createJSError(env, "ERR_TRANSACTION_CLOSING", "Transaction is closing", error);
		state->callReject(error);
		NAPI_RETURN_UNDEFINED();
	}
	stateOwner.asyncWorkRegistered = true;
	if (admissionPauseArmed) {
		pauseAtCommitAdmissionForTesting(**txnHandle, /*registered=*/true);
	}

	const std::shared_ptr<DBHandle>& dbHandle = (*txnHandle)->dbHandle;
	if (dbHandle && (*txnHandle)->isOwningDescriptor(dbHandle->ownerDescriptor())) {
		descriptor = dbHandle->ownerDescriptor();
	}
	if (descriptor) {
		state->descriptor = descriptor;
		if (state->parksOnBusy) {
			state->parkTimeouts = descriptor->parkTimeouts;
		}
	}
	// Releases the registration before completeCommitWork(), which can close() the handle and so
	// would wait on it.
	auto rejectClosed = [env, state]() {
		state->status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
		state->signalExecuteCompleted();
		completeCommitWork(env, state);
	};

	CommitThreadMode mode = commitThreadMode();
	bool completionsClosed = false;
	if (mode != CommitThreadMode::Legacy && descriptor) {
		// The workers are descriptor members, and every descriptor close drains and
		// joins the log lane before the commit lane. Their tasks therefore use a raw
		// pointer to their owner: a shared_ptr capture would make CloseDB skip its
		// purge, then could still be alive when the JS completion retries it.
		DBDescriptor* descriptorOwner = descriptor.get();
		// Publish before checking closing and before touching the handle cache:
		// teardown either waits for this claim or rejects admission here.
		// CloseDB may claim the last-handle purge while the task runs, but
		// finishClose waits on this operation before draining the owning lanes.
		state->registerDescriptorOperation(descriptorOwner);
		if (descriptorOwner->isClosing()) {
			rejectClosed();
			NAPI_RETURN_UNDEFINED();
		}
		// Ensure this env has a completion tsfn and account the dispatch (refs
		// the tsfn as the env goes idle->busy so the event loop stays alive).
		// Closed completion plumbing means finishClose() has already drained the
		// lanes; the commit is rejected below rather than dispatched elsewhere.
		auto& completion = dbHandle->commitCompletion;
		NAPI_STATUS_THROWS(descriptor->registerCommitCompletion(env, commitCompletionCallJs, completionsClosed, completion));
		state->completion = completion;
		if (!completionsClosed) {
			stateOwner.completionRegistered = true;
			// Commit-lane stage: RocksDB commit, then marshal the completion
			// back to the originating env.
			auto commitStage = [state]() {
				executeCommitWork(state);
				state->releaseDescriptorOperation();
				if (unsigned delay = commitDelayMs()) {
					std::this_thread::sleep_for(std::chrono::milliseconds(delay));
				}
				if (!state->completion->dispatch(state)) {
					// Env torn down (e.g. worker terminate) — the completion has
					// nowhere to run. Close the txn handle (cross-thread safe) so
					// the shared descriptor doesn't retain the transaction, then
					// drop the state.
					DEBUG_LOG("%p Transaction::Commit commit thread: env gone, dropping completion\n", state);
					if (state->handle) {
						state->handle->close();
					}
					delete state;
				}
			};

			throwAtCommitDispatchForTesting();
			if (mode == CommitThreadMode::TwoLane) {
				// Two-lane pipeline: the log lane writes the transaction-log
				// batch, then forwards to the commit worker. Commits are in
				// dispatch order only with `commitThreads: 1`.
				descriptor->logWorker.enqueue([descriptorOwner, state, commitStage]() {
					executeLogWork(state);
					descriptorOwner->commitWorker.enqueue(commitStage);
				});
			} else {
				descriptor->commitWorker.enqueue([state, commitStage]() {
					executeLogWork(state);
					commitStage();
				});
			}

			stateOwner.release();
			NAPI_RETURN_UNDEFINED();
		}
	}
	if (mode != CommitThreadMode::Legacy || !descriptor) {
		rejectClosed();
		NAPI_RETURN_UNDEFINED();
	}

	// Legacy path: dispatch the commit to the libuv threadpool.
	state->registerDescriptorOperation(descriptor);
	// Publish the operation before checking closing, as in the checkpoint path:
	// teardown either waits for us or this check observes that it already won.
	if (descriptor->isClosing()) {
		rejectClosed();
		NAPI_RETURN_UNDEFINED();
	}

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"transaction.commit",
		NAPI_AUTO_LENGTH,
		&name
	));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			TransactionCommitState* state = reinterpret_cast<TransactionCommitState*>(data);
			executeLogWork(state);
			executeCommitWork(state);
			// executeCommitWork unregisters the transaction work first, so a
			// closing descriptor cannot reach its closables sweep too early.
			state->releaseDescriptorOperation();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			TransactionCommitState* state = reinterpret_cast<TransactionCommitState*>(data);

			DEBUG_LOG("%p Transaction::Commit Complete callback entered (status=%d, txnId=%llu)\n",
				state->handle.get(), status, state->handle ? (unsigned long long)state->handle->id : 0ULL);

			state->deleteAsyncWork();
			// A cancelled item never entered executeCommitWork, so clear the
			// transaction registration before its descriptor pin can be released.
			state->signalExecuteCompleted();

			// only process result if the work wasn't cancelled
			if (status != napi_cancelled) {
				completeCommitWork(env, state);
			}

			delete state;
		},
		state,     // data
		&state->asyncWork // -> result
	));

	// A queue failure leaves the admission above with nothing to run it down, so
	// it cannot simply throw: `stateOwner` unwinds it (signalExecuteCompleted()
	// releases the real claim and the handle returns to Pending). Without that
	// release the stranded claim blocks this handle's close forever, and with it
	// every later OpenDB() for the path.
	throwAtCommitDispatchForTesting();
	if (::napi_queue_async_work(env, state->asyncWork) != napi_ok) {
		napi_value error;
		rocksdb_js::createJSError(env, "ERR_COMMIT_QUEUE_FAILED", "Failed to queue commit work", error);
		state->callReject(error);
		NAPI_RETURN_UNDEFINED();
	}
	stateOwner.release();

	NAPI_RETURN_UNDEFINED();
}

/**
 * Commits the transaction synchronously.
 */
napi_value Transaction::CommitSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("CommitSync");

	TransactionState txnState = (*txnHandle)->state.load();
	if (txnState == TransactionState::Aborted) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_ABORTED", "Transaction has already been aborted");
	}
	if ((*txnHandle)->writesAbandoned.load(std::memory_order_relaxed)) {
		NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned and can no longer be committed");
	}
	if (txnState == TransactionState::Committing || txnState == TransactionState::Committed) {
		NAPI_RETURN_UNDEFINED();
	}
	(*txnHandle)->closeIterators();
	// Only a foreign close() can have moved Pending since the check above, and it settles Aborted.
	if (!(*txnHandle)->state.transition(TransactionState::Pending, TransactionState::Committing)) {
		NAPI_THROW_JS_ERROR("ERR_ALREADY_ABORTED", "Transaction has already been aborted");
	}
	pauseAtCommitAdmissionForTesting(**txnHandle, /*registered=*/false);

	// Registered before anything reads `dbHandle`, so a foreign close() of this transaction waits
	// for the commit instead of resetting it underneath.
	if (!(*txnHandle)->registerAsyncWork()) {
		(*txnHandle)->state.transition(TransactionState::Committing, TransactionState::Pending);
		NAPI_THROW_JS_ERROR("ERR_TRANSACTION_CLOSING", "Transaction is closing");
	}
	TransactionCommitState state(env, *txnHandle, /*async=*/false);
	bool committed;
	{
		// Held through the commit; released, with the descriptor pin, before any JavaScript runs.
		const std::shared_ptr<DBHandle>& dbHandle = (*txnHandle)->dbHandle;
		OperationGuard operationGuard(
			dbHandle && (*txnHandle)->isOwningDescriptor(dbHandle->ownerDescriptor()) ? dbHandle->ownerDescriptor() : nullptr
		);
		DBDescriptor* descriptor = operationGuard.descriptor.get();
		const bool holdsOperation = descriptor && !descriptor->isClosing();
		if (!holdsOperation) {
			state.status = rocksdb::Status::Aborted("Database closed during transaction commit operation");
			state.signalExecuteCompleted();
		} else {
			state.operationDescriptor = descriptor;
			executeLogWork(&state);
			executeCommitWork(&state);
		}
		// Never parks: the holder of a coordinated-retry conflict may need this event loop.
		committed = settleCommit(&state);
	}
	if (!committed) {
		napi_value error;
		createCommitError(env, state, error);
		NAPI_STATUS_THROWS(::napi_throw(env, error));
		return nullptr;
	}
	NAPI_RETURN_UNDEFINED();
}

/**
 * Asynchronously gets a value through the transaction. The first argument, that specifies the key, can be a buffer or a number
 * indicating the length of the key that was written to the shared buffer.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txn = new NativeTransaction(db);
 * const value = await txn.get('foo');
 * ```
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txn = new NativeTransaction(db);
 * const b = Buffer.alloc(1024);
 * db.setDefaultKeyBuffer(b);
 * b.utf8Write('foo');
 * const value = await txn.get(3);
 * ```
 */
napi_value Transaction::Get(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(6);
	napi_value resolve = argv[1];
	napi_value reject = argv[2];
	UNWRAP_TRANSACTION_HANDLE("Get");
	// argv[3]: txnId (ignored — the transaction is self)
	// argv[4]: optional expectedVersion for VT check and populate
	bool hasExpectedVersion = false;
	uint64_t expectedVersion = 0;
	if (argc >= 5) {
		hasExpectedVersion = parseExpectedVersion(env, argv[4], expectedVersion);
	}
	const int32_t optionalFlags = parseOptionalFlags(env, argv[5]);

	// The key may be in the handle's shared default key buffer, which JavaScript run by prepareGet()
	// can overwrite, so it is copied first. get() rechecks the handle under its own registration.
	std::string key;
	std::weak_ptr<ColumnFamilyDescriptor> readColumn;
	{
		ADMIT_TRANSACTION_OPERATION("Transaction is closed");
		// UNWRAP_DB_HANDLE_AND_OPEN() cannot be used here: it unwraps `jsThis`, which for this
		// method is the Transaction.
		if (!(*txnHandle)->dbHandle) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}
		if (!(*txnHandle)->dbHandle->opened()) {
			::napi_throw_error(env, nullptr, "Database not open");
			return nullptr;
		}
		rocksdb::Slice keySlice;
		if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*txnHandle)->dbHandle->defaultKeyBufferPtr, "Key must be a buffer")) {
			return nullptr;
		}
		key.assign(keySlice.data(), keySlice.size());
		readColumn = (*txnHandle)->dbHandle->columnDescriptor;
	}

	auto read = (*txnHandle)->prepareGet(env, std::move(key), resolve, reject);
	if (!read.state) {
		return nullptr;
	}
	return (*txnHandle)->get(env, std::move(read), nullptr, optionalFlags, hasExpectedVersion, expectedVersion, readColumn);
}

/**
 * Gets the number of keys within a range or in the entire RocksDB database.
 *
 * @example
 * ```typescript
 * const txn = new NativeTransaction(db);
 * const total = txn.getCount();
 * const range = txn.getCount({ start: 'a', end: 'z' });
 * ```
 */
napi_value Transaction::GetCount(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_HANDLE("GetCount");
	DBIteratorOptions itOptions;
	try {
		if (itOptions.initFromNapiObject(env, argv[0]) != napi_ok) {
			return nullptr;
		}
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	itOptions.values = false;

	// After the option getters: JavaScript run while admitted that aborts or closes this transaction
	// would wait on the admission.
	ADMIT_TRANSACTION_OPERATION("Transaction is not in pending state");
	if (!(*txnHandle)->dbHandle) {
		::napi_throw_error(env, nullptr, "Transaction is not in pending state");
		NAPI_RETURN_UNDEFINED();
	}

	uint64_t count = 0;
	try {
		const CountScan scan = (*txnHandle)->getCount(itOptions, count);
		if (scan != CountScan::Counted) {
			::napi_throw_error(env, nullptr, countScanRefusal(scan, /*transactional=*/true));
			NAPI_RETURN_UNDEFINED();
		}
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, count, &result));
	return result;
}

/**
 * Asynchronously reads a batch of keys through the transaction with one `MultiGet`; see
 * `Database::GetMany` for the arguments and the resolved buffer.
 *
 * @example
 * ```typescript
 * txn.getMany(keysBuffer, keyEnds, count, resolve, reject);
 * ```
 */
napi_value Transaction::GetMany(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(5);
	UNWRAP_TRANSACTION_HANDLE("GetMany");
	std::vector<rocksdb::Slice> keys;
	if (!readMultiGetKeys(env, argv[0], argv[1], argv[2], keys)) {
		return nullptr;
	}
	std::weak_ptr<ColumnFamilyDescriptor> readColumn;
	{
		ADMIT_TRANSACTION_OPERATION("Transaction is closed");
		if (!(*txnHandle)->dbHandle) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}
		readColumn = (*txnHandle)->dbHandle->columnDescriptor;
	}
	auto read = (*txnHandle)->prepareMultiGet(env, keys, argv[3], argv[4]);
	if (!read.state) {
		return nullptr;
	}
	ADMIT_TRANSACTION_OPERATION("Transaction is closed");
	std::shared_ptr<DBHandle> txnDbHandle = (*txnHandle)->dbHandle;
	if (!txnDbHandle) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return nullptr;
	}
	if (readColumn.owner_before(txnDbHandle->columnDescriptor) || txnDbHandle->columnDescriptor.owner_before(readColumn)) {
		::napi_throw_error(env, nullptr, "Database column family changed during transaction read");
		return nullptr;
	}
	return (*txnHandle)->multiGet(env, std::move(read), txnDbHandle);
}

/**
 * Synchronously reads a batch of keys through the transaction with one `MultiGet`; see
 * `Database::GetManySync` for the arguments and the return value.
 *
 * @example
 * ```typescript
 * const result = txn.getManySync(keysBuffer, keyEnds, count, flags);
 * ```
 */
napi_value Transaction::GetManySync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(4);
	UNWRAP_TRANSACTION_HANDLE("GetManySync");
	ADMIT_TRANSACTION_OPERATION("Transaction is closed");
	std::shared_ptr<DBHandle> txnDbHandle = (*txnHandle)->dbHandle;
	if (!txnDbHandle) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return nullptr;
	}

	MultiGetBatch batch;
	if (!readMultiGetKeys(env, argv[0], argv[1], argv[2], batch.keys)) {
		return nullptr;
	}
	int32_t flags;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[3], &flags));

	rocksdb::ReadOptions readOptions;
	if (flags & ONLY_IF_IN_MEMORY_CACHE_FLAG) {
		readOptions.read_tier = rocksdb::kBlockCacheTier;
	}
	if (!batch.allocateResults()) {
		::napi_throw_error(env, nullptr, "Get many failed: out of memory");
		return nullptr;
	}
	rocksdb::Status status = (*txnHandle)->multiGetSync(batch, readOptions, txnDbHandle);
	if (!status.ok()) {
		ROCKSDB_STATUS_CREATE_NAPI_ERROR(status, "Get many failed");
		::napi_throw(env, error);
		return nullptr;
	}

	return multiGetSyncResult(env, "Get many failed", batch, flags, *txnDbHandle);
}

/**
 * Synchronously gets a value through the transaction. The first argument, that specifies the key, can be a buffer or a number
 * indicating the length of the key that was written to the shared buffer.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txn = new NativeTransaction(db);
 * const value = txn.getSync('foo');
 * ```
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txn = new NativeTransaction(db);
 * const b = Buffer.alloc(1024);
 * db.setDefaultKeyBuffer(b);
 * b.utf8Write('foo');
 * const value = txn.getSync(3);
 * ```
 */
napi_value Transaction::GetSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(4);
	UNWRAP_TRANSACTION_HANDLE("GetSync");
	ADMIT_TRANSACTION_OPERATION("Transaction is closed");
	// close() (after commit or abort) resets the handle; the wrapper outlives it.
	if (!(*txnHandle)->dbHandle) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return nullptr;
	}
	rocksdb::Slice keySlice;
	if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*txnHandle)->dbHandle->defaultKeyBufferPtr, "Key must be a buffer")) {
		return nullptr;
	}
	int32_t flags;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[1], &flags));
	// argv[2]: txnId (ignored — the transaction is self)
	// argv[3]: optional expectedVersion for VT check and populate
	bool hasExpectedVersion = false;
	uint64_t expectedVersion = 0;
	if (argc >= 4) {
		hasExpectedVersion = parseExpectedVersion(env, argv[3], expectedVersion);
	}

	bool wantsPopulate = readWantsPopulate(flags, (*txnHandle)->dbHandle);

	// Establish the transaction snapshot BEFORE loading the VT slot.
	// If we loaded the slot first, a complete write cycle (lock → commit →
	// settle) landing in the window between the slot load and the snapshot-set
	// could let us observe V_old in the slot, pass the fast-path check, and
	// then pin a snapshot that already sees V_new — a torn view where the VT
	// says FRESH for V_old but the transaction's snapshot is post-V_new.
	// Pinning the snapshot first ensures that the write cycle's lock clears
	// the slot before our load, so a FRESH hit is consistent with the snapshot.
	(*txnHandle)->ensureSnapshot();

	VtSlotRef vtSlot;
	// Observe the slot after the snapshot is established; reused for the
	// fast-path check and the post-read conditional CAS.
	uint64_t vtObserved = 0;
	if ((hasExpectedVersion || wantsPopulate) && !(*txnHandle)->readsBypassVerificationTable()) {
		vtSlot = vtSlotFor((*txnHandle)->dbHandle, DBSettings::getInstance().getVerificationTableRaw(), keySlice);
		if (vtSlot) vtObserved = vtSlot.load();
	}

	// VT fast-path: caller-supplied version matches the table → return FRESH
	if (vtSlot && hasExpectedVersion && vtSlot.holds(vtObserved, expectedVersion)) {
		// Snapshot already established above; no further action needed.
		napi_value result;
		NAPI_STATUS_THROWS(::napi_create_int32(env, FRESH_VERSION_FLAG, &result));
		return result;
	}

	rocksdb::PinnableSlice value;
	rocksdb::ReadOptions readOptions;
	if (flags & ONLY_IF_IN_MEMORY_CACHE_FLAG) {
		readOptions.read_tier = rocksdb::kBlockCacheTier;
	}
	rocksdb::Status status = (*txnHandle)->getSync(keySlice, value, readOptions);

	if (status.IsNotFound()) {
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	// Must precede the generic !ok() check: Incomplete is not ok(), so testing ok()
	// first turns a kBlockCacheTier miss (the caller asked for cache-only via
	// ONLY_IF_IN_MEMORY_CACHE_FLAG) into a thrown "Result incomplete" error and leaves
	// the sentinel branch unreachable. The JS layer needs the sentinel to fall back to
	// an async kReadAllTier read (see Store.get()), so a value that merely isn't cached
	// would surface as an error instead of being read from disk. Mirrors Database::GetSync.
	if (status.IsIncomplete()) {
		NAPI_STATUS_THROWS(::napi_create_int32(env, NOT_IN_MEMORY_CACHE_FLAG, &result));
		return result;
	}

	if (!status.ok()) {
		::napi_throw_error(env, nullptr, status.ToString().c_str());
		return nullptr;
	}

	// Seed the slot with the key's LATEST committed version, gated so it only
	// becomes cacheable when that latest version is the single accessible value —
	// so a transactional read at a stale snapshot can't publish a stale version,
	// while a settled transactional read does seed the cache. Passing this
	// transaction's read snapshot lets vtPopulateIfSettled skip a redundant
	// latest-read when the snapshot is current (the common no-concurrent-write
	// case) and re-read only when the snapshot is behind a newer write.
	if (vtSlot && (wantsPopulate || hasExpectedVersion) && !VerificationTable::valueVersionIsNotUnique(value)) {
		uint64_t extracted = VerificationTable::extractVersionFromValue(value);
		const rocksdb::Snapshot* readSnapshot = (*txnHandle)->readSnapshot();
		const VtLatestCheck latest = vtCheckLatest(
			(*txnHandle)->dbHandle->descriptor->db.get(),
			(*txnHandle)->dbHandle->getColumnFamilyHandle(),
			keySlice,
			readSnapshot
		);
		if (!latest.notUnique) {
			const uint64_t populateVersion = latest.read ? latest.latestVersion : extracted;
			const rocksdb::Snapshot* populateSnapshot = latest.read ? nullptr : readSnapshot;
			if (hasExpectedVersion && extracted == expectedVersion) {
				// Soft VT miss confirmed fresh: value carries the caller's expected version.
				vtPopulateIfSettled((*txnHandle)->dbHandle, vtSlot, keySlice, populateVersion, populateSnapshot, vtObserved);
				NAPI_STATUS_THROWS(::napi_create_int32(env, FRESH_VERSION_FLAG, &result));
				return result;
			}
			vtPopulateIfSettled((*txnHandle)->dbHandle, vtSlot, keySlice, populateVersion, populateSnapshot, vtObserved);
		}
	}

	if (!(flags & ALWAYS_CREATE_NEW_BUFFER_FLAG) &&
		(*txnHandle)->dbHandle->defaultValueBufferPtr != nullptr &&
		value.size() <= (*txnHandle)->dbHandle->defaultValueBufferLength) {
		// if it fits in the default value buffer, copy the data and just return the length
		::memcpy((*txnHandle)->dbHandle->defaultValueBufferPtr, value.data(), value.size());
		NAPI_STATUS_THROWS(::napi_create_int32(env, value.size(), &result));
		return result;
	}

	NAPI_STATUS_THROWS(::napi_create_buffer_copy(
		env,
		value.size(),
		value.data(),
		nullptr,
		&result
	));

	return result;
}

/**
 * Retrieves the timestamp of the transaction in milliseconds.
 */
napi_value Transaction::GetTimestamp(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("GetTimestamp");

	napi_value result;
	NAPI_STATUS_THROWS_ERROR(::napi_create_double(env, (*txnHandle)->startTimestamp, &result), "Failed to get timestamp");
	return result;
}

/**
 * Whether this transaction's batch is in the transaction log: an attempt that conflicted after
 * writing it keeps it for the retry, one refused before writing it does not.
 */
napi_value Transaction::LogWritten(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("LogWritten");
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, (*txnHandle)->committedPosition.logSequenceNumber > 0, &result));
	return result;
}

/**
 * Why the last attempt was refused or retried: 0 none, 1 refused on an older transaction's write
 * intent before writing its batch, 2 the same after writing it, 3 a conflict found at commit.
 */
napi_value Transaction::LastConflictKind(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("LastConflictKind");
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, (*txnHandle)->lastConflictKind, &result));
	return result;
}

/**
 * Sets the epoch-millisecond time past which a coordinated-retry park resolves, so a parked
 * attempt never waits past its caller's deadline. 0 clears it.
 */
napi_value Transaction::SetParkDeadline(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_HANDLE("SetParkDeadline");
	double deadline = 0;
	if (::napi_get_value_double(env, argv[0], &deadline) != napi_ok || !std::isfinite(deadline) || deadline < 0) {
		NAPI_THROW_JS_ERROR("ERR_INVALID_ARG_TYPE", "Park deadline must be a non-negative number of epoch milliseconds");
	}
	(*txnHandle)->parkDeadline = deadline;
	NAPI_RETURN_UNDEFINED();
}

/**
 * Retrieves the ID of the transaction.
 */
napi_value Transaction::Id(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_HANDLE("Id");

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(
		env,
		static_cast<double>((*txnHandle)->id),
		&result
	));
	return result;
}

/**
 * Puts a value for the given key.
 */
napi_value Transaction::PutSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	NAPI_GET_BUFFER(argv[1], value, nullptr);
	UNWRAP_TRANSACTION_HANDLE("Put");
	// THROW_IF_READONLY((*txnHandle)->dbHandle->descriptor, "Put failed: ");
	if ((*txnHandle)->writesAbandoned.load(std::memory_order_relaxed)) {
		NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned; the transaction is read-only");
	}
	// Built once admission has ended: building the error can run JavaScript.
	const char* refusal = nullptr;
	rocksdb::Status writeStatus = [&] {
		TransactionOperation operation(**txnHandle);
		if (!operation.admitted()) {
			return rocksdb::Status::Aborted("Transaction is closed");
		}
		if ((refusal = operation.refusal("Transaction is closed"))) {
			return rocksdb::Status::OK();
		}
		rocksdb::Slice keySlice(key + keyStart, keyEnd - keyStart);
		rocksdb::Slice valueSlice(value + valueStart, valueEnd - valueStart);

		DEBUG_LOG("%p Transaction::PutSync key:", txnHandle->get());
		DEBUG_LOG_KEY_LN(keySlice);

		DEBUG_LOG("%p Transaction::PutSync value:", txnHandle->get());
		DEBUG_LOG_KEY_LN(valueSlice);

		return (*txnHandle)->putSync(keySlice, valueSlice);
	}();
	if (refusal) {
		::napi_throw_error(env, nullptr, refusal);
		return nullptr;
	}
	ROCKSDB_STATUS_THROWS_ERROR_LIKE(writeStatus, "Transaction put failed");

	NAPI_RETURN_UNDEFINED();
}

/**
 * Removes a value for the given key.
 */
napi_value Transaction::RemoveSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_TRANSACTION_HANDLE("Remove");
	// THROW_IF_READONLY((*txnHandle)->dbHandle->descriptor, "Remove failed: ");
	if ((*txnHandle)->writesAbandoned.load(std::memory_order_relaxed)) {
		NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned; the transaction is read-only");
	}
	const char* refusal = nullptr;
	rocksdb::Status writeStatus = [&] {
		TransactionOperation operation(**txnHandle);
		if (!operation.admitted()) {
			return rocksdb::Status::Aborted("Transaction is closed");
		}
		if ((refusal = operation.refusal("Transaction is closed"))) {
			return rocksdb::Status::OK();
		}
		rocksdb::Slice keySlice(key + keyStart, keyEnd - keyStart);
		return (*txnHandle)->removeSync(keySlice);
	}();
	if (refusal) {
		::napi_throw_error(env, nullptr, refusal);
		return nullptr;
	}
	ROCKSDB_STATUS_THROWS_ERROR_LIKE(writeStatus, "Transaction remove failed");

	NAPI_RETURN_UNDEFINED();
}

/**
 * Sets the timestamp of the transaction.
 */
napi_value Transaction::SetTimestamp(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_HANDLE("SetTimestamp");

	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &type));

	// The commit lane may delete txn after leaving Pending, so this check must precede the
	// staged-write inspection. A relaxed load is enough here because Commit() leaves
	// Pending on this same JS thread before dispatching, so a lane that can touch txn is never
	// concurrent with a Pending observation.
	if ((*txnHandle)->state.load() != TransactionState::Pending) {
		NAPI_THROW_JS_ERROR("ERR_TIMESTAMP_FROZEN", "Cannot set timestamp: transaction is not pending");
	}
	// Decided while admitted and thrown after: building the error can run JavaScript.
	const char* errorCode = nullptr;
	const char* errorMessage = nullptr;
	{
		// Reads only `txn`, so a database handle the owner has since closed does not matter.
		TransactionOperation operation(**txnHandle);
		if (!operation.admitted()) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}

		double timestampMs = 0.0;
		if (type == napi_number) {
			NAPI_STATUS_THROWS_ERROR(::napi_get_value_double(env, argv[0], &timestampMs),
				"Invalid timestamp, expected positive number");
			if (timestampMs <= 0 || !std::isfinite(timestampMs) || timestampMs >= 8.64e15) {
				errorCode = "ERR_INVALID_TIMESTAMP";
				errorMessage = "Invalid timestamp, expected a finite positive number below 8640000000000000";
			}
		} else if (type != napi_undefined) {
			errorCode = "ERR_INVALID_TIMESTAMP";
			errorMessage = "Invalid timestamp, expected positive number";
		}

		const bool isIdempotent = type == napi_number && timestampMs == (*txnHandle)->startTimestamp;
		auto* txn = (*txnHandle)->txn;
		if (!errorCode) {
			if ((*txnHandle)->committedPosition.logSequenceNumber > 0) {
				if (!isIdempotent) {
					errorCode = "ERR_TIMESTAMP_FROZEN";
					errorMessage = "Cannot set timestamp: transaction log batch is already durable";
				}
			} else if ((*txnHandle)->logEntryBatch ||
				(txn && txn->GetNumPuts() + txn->GetNumDeletes() + txn->GetNumMerges() > 0)) {
				if (!isIdempotent) {
					errorCode = "ERR_TIMESTAMP_FROZEN";
					errorMessage = "Cannot set timestamp: transaction already has staged writes or log entries";
				}
			} else if (type == napi_undefined) {
				// use current timestamp
				(*txnHandle)->startTimestamp = rocksdb_js::getMonotonicTimestamp();
			} else {
				(*txnHandle)->startTimestamp = timestampMs;
			}
		}
	}
	if (errorCode) {
		NAPI_THROW_JS_ERROR(errorCode, errorMessage);
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Creates a new transaction log instance bound to this transaction.
 *
 * The JS database object is passed per-call by the TS layer instead of being
 * held as a napi_ref on the TransactionHandle: a weak ref still alive at
 * worker-env teardown crashes Node's second-pass finalizer drain
 * (HarperFast/rocksdb-js#741), and this is the ref's only consumer.
 */
napi_value Transaction::UseLog(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_STRING(argv[0], name, "Name is required");
	UNWRAP_TRANSACTION_HANDLE("UseLog");

	// Admitted only around reads of the transaction: the validation and the TransactionLog constructor
	// below can run JavaScript, which could abort or close this transaction on this thread.
	std::shared_ptr<DBHandle> ownHandle;
	{
		TransactionOperation operation(**txnHandle);
		if (const char* refusal = operation.refusal("Transaction is closed")) {
			::napi_throw_error(env, nullptr, refusal);
			return nullptr;
		}
		if (!(*txnHandle)->txn || !(*txnHandle)->dbHandle) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}
		ownHandle = (*txnHandle)->dbHandle;
	}

	// The caller supplies the JS database (the transaction deliberately holds no
	// napi_ref to it). Validate it is THIS transaction's database before any
	// state changes: transaction ids are descriptor-local and collide freely
	// across databases, so binding through a foreign database would hand the
	// TransactionLog a database whose descriptor resolves the id to an
	// unrelated transaction — addEntry() would then silently attach entries to
	// it. Checked before the bind below so a mismatch cannot leave
	// pendingTransactionCount incremented.
	napi_value exports;
	NAPI_STATUS_THROWS_ERROR(::napi_get_reference_value(env, ownHandle->exportsRef, &exports), "Failed to get 'exports' reference");

	napi_value databaseCtor;
	bool isDatabase = false;
	NAPI_STATUS_THROWS_ERROR(::napi_get_named_property(env, exports, "Database", &databaseCtor), "Failed to get 'Database' constructor");
	NAPI_STATUS_THROWS_ERROR(::napi_instanceof(env, argv[1], databaseCtor, &isDatabase), "Failed to check 'database' argument");
	if (!isDatabase) {
		::napi_throw_error(env, nullptr, "Invalid argument, expected Database instance");
		return nullptr;
	}

	std::shared_ptr<DBHandle>* jsDbHandle = nullptr;
	NAPI_STATUS_THROWS_ERROR(::napi_unwrap(env, argv[1], reinterpret_cast<void**>(&jsDbHandle)), "Failed to unwrap 'database' argument");
	if (jsDbHandle == nullptr || (*jsDbHandle).get() != ownHandle.get()) {
		::napi_throw_error(env, nullptr, "Database does not own this transaction");
		return nullptr;
	}

	{
		TransactionOperation operation(**txnHandle);
		if (const char* refusal = operation.refusal("Transaction is closed")) {
			::napi_throw_error(env, nullptr, refusal);
			return nullptr;
		}
		if (!(*txnHandle)->txn || (*txnHandle)->dbHandle != ownHandle) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}

		// check if transaction is already bound to a different log store
		auto boundStore = (*txnHandle)->boundLogStore.lock();
		if (boundStore && boundStore->name != name) {
			std::string errorMessage = "Transaction " + std::to_string((*txnHandle)->id) + " is already bound to the log store \"" + boundStore->name + "\"";
			::napi_throw_error(env, nullptr, errorMessage.c_str());
			return nullptr;
		}

		// resolve the store and bind if not already bound
		std::shared_ptr<TransactionLogStore> store;
		try {
			store = ownHandle->descriptor->resolveTransactionLogStore(name);
		} catch (const std::exception& e) {
			// See TransactionLog::Constructor: resolution throws a DBException, and
			// an escaped C++ exception aborts from an N-API callback.
			::napi_throw_error(env, nullptr, e.what());
			return nullptr;
		}
		if (!store) {
			// Resolvable to null only on a read-only/secondary handle for a store
			// this process has never loaded (a read-only registration never creates
			// or lazily loads one).
			std::string errorMsg = "Transaction log \"" + name + "\" not found";
			::napi_throw_error(env, nullptr, errorMsg.c_str());
			return nullptr;
		}
		if (!boundStore) {
			if (!store->tryBindTransaction()) {
				::napi_throw_error(env, nullptr, "Transaction log store is closed");
				return nullptr;
			}
			(*txnHandle)->boundLogStore = store;
			DEBUG_LOG("%p Transaction::UseLog Binding transaction %llu to log store \"%s\"\n",
				(*txnHandle).get(), (unsigned long long)(*txnHandle)->id, name.c_str());
		}
	}

	// this needs to create a new TransactionLog instance that is not tracked by
	// the DBHandle and is bound to this transaction
	napi_value transactionLogCtor;
	NAPI_STATUS_THROWS_ERROR(::napi_get_named_property(env, exports, "TransactionLog", &transactionLogCtor), "Failed to get 'TransactionLog' constructor");

	napi_value args[3];
	args[0] = argv[1];

	NAPI_STATUS_THROWS_ERROR(::napi_create_string_utf8(env, name.c_str(), name.size(), &args[1]), "Invalid log name");
	NAPI_STATUS_THROWS_ERROR(::napi_create_double(env, static_cast<double>((*txnHandle)->id), &args[2]), "Failed to create transaction id argument");

	napi_value instance;
	NAPI_STATUS_THROWS_ERROR(::napi_new_instance(env, transactionLogCtor, 3, args, &instance), "Failed to create new TransactionLog instance");

	return instance;
}

/**
 * Called by the JS layer once the synchronous run of ranges that filled the
 * pool has ended: an idle iterator pins the memtables and SST files current at
 * its creation.
 */
napi_value Transaction::TrimIterators(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	std::shared_ptr<TransactionHandle>* txnHandle = nullptr;
	NAPI_STATUS_THROWS(::napi_unwrap(env, jsThis, reinterpret_cast<void**>(&txnHandle)));
	if (txnHandle && *txnHandle) {
		(*txnHandle)->closeIdleIterators();
	}
	NAPI_RETURN_UNDEFINED();
}

/**
 * Initializes the `NativeTransaction` JavaScript class.
 */
void Transaction::Init(napi_env env, napi_value exports) {
	napi_property_descriptor properties[] = {
		{ "abandonWrites", nullptr, AbandonWrites, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "abort", nullptr, Abort, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "commit", nullptr, guardAsyncEntry<Commit>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "commitSync", nullptr, CommitSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "get", nullptr, guardAsyncEntry<Get>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getCount", nullptr, GetCount, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getMany", nullptr, guardAsyncEntry<GetMany>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getManySync", nullptr, GetManySync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getSync", nullptr, GetSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getTimestamp", nullptr, GetTimestamp, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "logWritten", nullptr, LogWritten, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "lastConflictKind", nullptr, LastConflictKind, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setParkDeadline", nullptr, SetParkDeadline, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "id", nullptr, nullptr, Id, nullptr, nullptr, napi_default, nullptr },
		{ "putSync", nullptr, PutSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "removeSync", nullptr, RemoveSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setTimestamp", nullptr, SetTimestamp, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "trimIterators", nullptr, TrimIterators, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "useLog", nullptr, UseLog, nullptr, nullptr, nullptr, napi_default, nullptr }
	};

	auto className = "Transaction";
	constexpr size_t len = sizeof("Transaction") - 1;

	napi_ref exportsRef;
	NAPI_STATUS_THROWS_VOID(::napi_create_reference(env, exports, 1, &exportsRef));

	napi_value ctor;
	NAPI_STATUS_THROWS_VOID(::napi_define_class(
		env,
		className,                // className
		len,                      // length of class name
		Transaction::Constructor, // constructor
		(void*)exportsRef,        // constructor arg
		sizeof(properties) / sizeof(napi_property_descriptor), // number of properties
		properties,               // properties array
		&ctor                     // [out] constructor
	));

	NAPI_STATUS_THROWS_VOID(::napi_set_named_property(env, exports, className, ctor));
}

} // namespace rocksdb_js
