#include <node_api.h>
#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <mutex>
#include <set>
#include <sstream>
#include "database/database.h"
#include "database/db_handle.h"
#include "iterator/db_iterator.h"
#include "iterator/db_iterator_handle.h"
#include "database/db_registry.h"
#include "database/db_settings.h"
#include "napi/background_error.h"
#include "napi/macros.h"
#include "transaction/transaction.h"
#include "transaction/transaction_handle.h"
#include "core/platform.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include "core/verification_table.h"
#include "core/compression.h"
#include "rocksdb/table.h"
#include "transaction_log/transaction_log_store.h"

namespace rocksdb_js {

/**
 * Creates a new `NativeDatabase` JavaScript object containing an database
 * handle to an unopened RocksDB database.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * ```
 */
napi_value Database::Constructor(napi_env env, napi_callback_info info) {
	NAPI_CONSTRUCTOR_WITH_DATA("Database");

	// create shared_ptr on heap so it persists after function returns
	napi_ref exportsRef = reinterpret_cast<napi_ref>(data);
	auto* dbHandle = new std::shared_ptr<DBHandle>(std::make_shared<DBHandle>(env, exportsRef));

	DEBUG_LOG("Database::Constructor Creating NativeDatabase DBHandle=%p\n", dbHandle->get());

	try {
		NAPI_STATUS_THROWS(::napi_wrap(
			env,
			jsThis,
			reinterpret_cast<void*>(dbHandle),
			[](napi_env env, void* data, void* hint) {
				DEBUG_LOG("Database::Constructor NativeDatabase GC'd dbHandle=%p\n", data);
				auto* dbHandle = static_cast<std::shared_ptr<DBHandle>*>(data);
				if (*dbHandle) {
					DBRegistry::CloseDB(*dbHandle);
				}
				delete dbHandle;
			},
			nullptr, // finalize_hint
			nullptr  // result
		));

		return jsThis;
	} catch (const std::exception& e) {
		delete dbHandle;
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
}

/**
 * Guarded calls run only on their handle's owning thread, so a count seen here
 * means this call was made from JavaScript inside one of them (an options
 * getter, `toJSON`). Closing or reopening would replace the descriptor that
 * call borrows; destroying would wait for it on this thread forever.
 */
static bool throwIfOperationInFlight(napi_env env, DBHandle& dbHandle, const char* message) {
	if (dbHandle.operationsInFlight.load() == 0) {
		return true;
	}
	::napi_throw_error(env, nullptr, message);
	return false;
}

static napi_value doClear(napi_env env, napi_callback_info info, const char* failureMsg) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"database.clear",
		NAPI_AUTO_LENGTH,
		&name
	));

	auto state = new AsyncClearState(env, *dbHandle, failureMsg);
	state->completed.store(true, std::memory_order_relaxed);
	PendingAsyncState pending(env, state);
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			auto state = reinterpret_cast<AsyncClearState*>(data);
			// check if database is still open before proceeding
			runAsyncExecute(state, [state] {
				if (!state->handle || !state->handle->opened() || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during clear operation");
				} else {
					// awaited by DBHandle::close()'s async-work drain, so the token
					// that drain arms is the one that can cancel it
					state->status = state->handle->clear(&state->handle->compactCancelRequested);
				}
			});
			// signal that execute handler is complete
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			auto state = reinterpret_cast<AsyncClearState*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] {
					if (state->status.ok()) {
						napi_value undefined;
						NAPI_STATUS_THROWS_VOID(::napi_get_undefined(env, &undefined));
						state->callResolve(undefined);
					} else {
						ROCKSDB_STATUS_CREATE_NAPI_ERROR_VOID(state->status, state->failureMsg);
						state->callReject(error);
					}
				});
			}

			delete state;
		},
		state,     // data
		&state->asyncWork // -> result
	));

	// Register the async work with the database handle
	pending.release();
	state->completed.store(false, std::memory_order_relaxed);
	if (!admitAsyncWorkOrReject(env, (*dbHandle).get(), state, "Database is closing")) {
		NAPI_RETURN_UNDEFINED();
	}

	if (!queueAsyncWorkOrReject(env, state, "Failed to queue clear work")) {
		NAPI_RETURN_UNDEFINED();
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Removes all entries in a RocksDB database column family using an uncapped
 * range.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await db.clear();
 * ```
 */
napi_value Database::Clear(napi_env env, napi_callback_info info) {
	return doClear(env, info, "Clear failed");
}

static napi_value doClearSync(napi_env env, napi_callback_info info, const char* failureMsg) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	// synchronous: drained by finishClose(), which beginClose() arms the
	// descriptor token ahead of
	rocksdb::Status status = (*dbHandle)->clear(&(*dbHandle)->descriptor->compactCancelRequested);
	if (!status.ok()) {
		ROCKSDB_STATUS_CREATE_NAPI_ERROR(status, failureMsg);
		::napi_throw(env, error);
		return nullptr;
	}
	NAPI_RETURN_UNDEFINED();
}

/**
 * Removes all entries in a RocksDB database column family using an uncapped
 * range (synchronously).
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.clearSync();
 * ```
 */
napi_value Database::ClearSync(napi_env env, napi_callback_info info) {
	return doClearSync(env, info, "Clear failed");
}

/**
 * Closes the RocksDB database. If this is the last database instance for this
 * given path and column family, it will automatically be removed from the
 * registry.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.close();
 * ```
 */
napi_value Database::Close(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE();

	if (*dbHandle) {
		if (!throwIfOperationInFlight(env, **dbHandle, "Cannot close the database during one of its own operations")) {
			return nullptr;
		}
		DEBUG_LOG("%p Database::Close Closing database: \"%s\"\n", dbHandle->get(), (*dbHandle)->path.c_str());
		CloseResult closeResult = DBRegistry::CloseDB(*dbHandle);
		if (!closeResult.error.empty()) {
			std::string message = closeResult.error;
			if (closeResult.quarantined) {
				message += ". Call shutdown() to retry close, or destroy() to delete the database";
			}
			::napi_throw_error(env, nullptr, message.c_str());
			return nullptr;
		}
		DEBUG_LOG("%p Database::Close Closed database\n", dbHandle->get());
	} else {
		DEBUG_LOG("%p Database::Close Database not opened\n", dbHandle->get());
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Returns the list of column families in the RocksDB database.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * console.log(db.columns);
 * ```
 */
napi_value Database::Columns(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();

	std::vector<std::string> columnNames;
	{
		// Snapshot under the columns mutex; a concurrent drop on another
		// thread erases from this map.
		std::lock_guard<std::mutex> columnsLock((*dbHandle)->descriptor->columnsMutex);
		const auto& columns = (*dbHandle)->descriptor->columns;
		columnNames.reserve(columns.size());
		for (const auto& [name, _column] : columns) {
			columnNames.push_back(name);
		}
	}
	std::sort(columnNames.begin(), columnNames.end());

	napi_value result;
	size_t i = 0;
	NAPI_STATUS_THROWS(::napi_create_array(env, &result));
	for (const auto& name : columnNames) {
		napi_value columnValue;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, name.c_str(), name.size(), &columnValue));
		NAPI_STATUS_THROWS(::napi_set_element(env, result, i++, columnValue));
	}
	return result;
}

/**
 * The database's resolved filesystem identity — the registry key that two
 * spellings of one directory (`data` and `./data`, a symlink and its target)
 * share and that a repointed symlink or a `chdir` cannot change afterwards.
 * `undefined` until the handle has been opened; retained after close.
 *
 * Callers comparing two handles for "same database" must use this and never
 * the path they passed to `open()`, which is a spelling, not an identity.
 */
napi_value Database::IdentityPath(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE();

	if (dbHandle == nullptr || (*dbHandle)->identityPath.empty()) {
		NAPI_RETURN_UNDEFINED();
	}

	const std::string& identityPath = (*dbHandle)->identityPath;
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, identityPath.c_str(), identityPath.size(), &result));
	return result;
}

/**
 * Compacts the entire key range of the database asynchronously.
 * This triggers manual compaction which removes tombstones and reclaims space.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await db.compact();
 * ```
 */
napi_value Database::Compact(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(5);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	std::string startKey;
	std::string endKey;
	bool hasStart = false;
	bool hasEnd = false;
	bool bottommost = false;

	// Check for optional start key (argv[2])
	napi_valuetype startType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &startType));
	if (startType != napi_undefined && startType != napi_null) {
		NAPI_GET_BUFFER(argv[2], startKeyBuf, "Start key must be a buffer");
		startKey = std::string(startKeyBuf, startKeyBufLength);
		hasStart = true;
	}

	// Check for optional end key (argv[3])
	napi_valuetype endType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[3], &endType));
	if (endType != napi_undefined && endType != napi_null) {
		NAPI_GET_BUFFER(argv[3], endKeyBuf, "End key must be a buffer");
		endKey = std::string(endKeyBuf, endKeyBufLength);
		hasEnd = true;
	}

	// Check for optional bottommost flag (argv[4])
	napi_valuetype bottommostType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[4], &bottommostType));
	if (bottommostType == napi_boolean) {
		NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[4], &bottommost));
	}

	if ((*dbHandle)->descriptor->readOnly) {
		__operationGuard.release();
		napi_value recv;
		NAPI_STATUS_THROWS(::napi_get_undefined(env, &recv));
		napi_value ignored;
		NAPI_STATUS_THROWS(::napi_call_function(env, recv, resolve, 0, nullptr, &ignored));
		NAPI_RETURN_UNDEFINED();
	}

	auto state = new AsyncCompactState(env, *dbHandle);
	state->completed.store(true, std::memory_order_relaxed);
	PendingAsyncState pending(env, state);
	state->startKey = std::move(startKey);
	state->endKey = std::move(endKey);
	state->hasStart = hasStart;
	state->hasEnd = hasEnd;
	state->bottommost = bottommost;

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"database.compact",
		NAPI_AUTO_LENGTH,
		&name
	));

	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			auto state = reinterpret_cast<AsyncCompactState*>(data);
			// check if database is still open before proceeding
			runAsyncExecute(state, [state] {
				if (!state->handle || !state->handle->opened() || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during compact operation");
				} else {
					rocksdb::Slice startSlice(state->startKey);
					rocksdb::Slice endSlice(state->endKey);
					rocksdb::Slice* startPtr = state->hasStart ? &startSlice : nullptr;
					rocksdb::Slice* endPtr = state->hasEnd ? &endSlice : nullptr;
					state->status = state->handle->descriptor->compactRange(
						state->handle->columnDescriptor->column.get(),
						startPtr,
						endPtr,
						state->bottommost,
						// awaited by DBHandle::close()'s async-work drain; the
						// descriptor token is not armed until beginClose(), which a
						// self-close does not reach until after that drain returns
						&state->handle->compactCancelRequested,
						true
					);
				}
			});
			// signal that execute handler is complete
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			auto state = reinterpret_cast<AsyncCompactState*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] {
					if (state->status.ok()) {
						napi_value undefined;
						NAPI_STATUS_THROWS_VOID(::napi_get_undefined(env, &undefined));
						state->callResolve(undefined);
					} else {
						ROCKSDB_STATUS_CREATE_NAPI_ERROR_VOID(state->status, "Compact failed");
						state->callReject(error);
					}
				});
			}

			delete state;
		},
		state,
		&state->asyncWork
	));

	pending.release();
	state->completed.store(false, std::memory_order_relaxed);
	if (!admitAsyncWorkOrReject(env, (*dbHandle).get(), state, "Database is closing")) {
		NAPI_RETURN_UNDEFINED();
	}

	if (!queueAsyncWorkOrReject(env, state, "Failed to queue compact work")) {
		NAPI_RETURN_UNDEFINED();
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Compacts the entire key range of the database synchronously.
 * This triggers manual compaction which removes tombstones and reclaims space.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.compactSync();
 * ```
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.compactSync('a', 'z');
 * ```
 */
napi_value Database::CompactSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(3);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	rocksdb::Slice startSlice;
	rocksdb::Slice* startPtr = nullptr;
	napi_valuetype startType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &startType));
	if (startType != napi_undefined && startType != napi_null) {
		NAPI_GET_BUFFER(argv[0], startKey, "Start key must be a buffer");
		startSlice = rocksdb::Slice(startKey, startKeyLength);
		startPtr = &startSlice;
	}

	rocksdb::Slice endSlice;
	rocksdb::Slice* endPtr = nullptr;
	napi_valuetype endType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &endType));
	if (endType != napi_undefined && endType != napi_null) {
		NAPI_GET_BUFFER(argv[1], endKey, "End key must be a buffer");
		endSlice = rocksdb::Slice(endKey, endKeyLength);
		endPtr = &endSlice;
	}

	bool bottommost = false;
	napi_valuetype bottommostType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &bottommostType));
	if (bottommostType == napi_boolean) {
		NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[2], &bottommost));
	}

	if ((*dbHandle)->descriptor->readOnly) {
		NAPI_RETURN_UNDEFINED();
	}

	ROCKSDB_STATUS_THROWS_ERROR_LIKE(
		(*dbHandle)->descriptor->compactRange(
			(*dbHandle)->columnDescriptor->column.get(),
			startPtr,
			endPtr,
			bottommost,
			// synchronous: drained by finishClose(), which beginClose() arms
			// the descriptor token ahead of
			&(*dbHandle)->descriptor->compactCancelRequested,
			true
		),
		"Compact failed"
	);

	NAPI_RETURN_UNDEFINED();
}

/**
 * State for the `CatchUpWithPrimary` async work. Pins the descriptor for the
 * duration of the replay so a concurrent close cannot destroy the RocksDB
 * instance under the worker; like backup/checkpoint, that pin can be the
 * reason a racing close skipped its registry purge, so the destructor retries
 * it (HarperFast/rocksdb-js#672 discipline).
 */
struct AsyncCatchUpState final : BaseAsyncState<std::shared_ptr<DBHandle>> {
	std::shared_ptr<DBDescriptor> descriptor;

	/**
	 * Guards the `operationsInFlight` claim this state inherited when the work
	 * was queued, so exactly one of the execute callback and the destructor
	 * releases it. Queued work that is cancelled never runs execute, and a
	 * claim left standing there makes `finishClose()` — which waits on the
	 * counter unbounded — wedge close and destroy.
	 */
	std::atomic<bool> inFlightReleased{ false };

	AsyncCatchUpState(
		napi_env env,
		std::shared_ptr<DBHandle> handle,
		std::shared_ptr<DBDescriptor> descriptor
	) :
		BaseAsyncState<std::shared_ptr<DBHandle>>(env, handle),
		descriptor(std::move(descriptor)) {}

	void releaseInFlight() {
		if (this->inFlightReleased.exchange(true)) {
			return;
		}
		if (--this->descriptor->operationsInFlight == 0 && this->descriptor->isClosing()) {
			this->descriptor->operationsInFlight.notify_all();
		}
	}

	~AsyncCatchUpState() override {
		this->releaseInFlight();
		releaseDescriptorPin(this->descriptor);
	}
};

static bool throwIfNotSecondary(napi_env env, const std::shared_ptr<DBHandle>& dbHandle) {
	if (dbHandle->descriptor->secondaryPath.empty()) {
		::napi_throw_error(
			env,
			"ERR_NOT_SECONDARY",
			"Database is not a secondary instance; catchUpWithPrimary requires opening with the secondaryPath option"
		);
		return false;
	}
	return true;
}

/**
 * RAII release for a descriptor `operationsInFlight` claim made on the JS
 * thread, mirroring CheckpointInFlightClaim: decrements (and wakes a waiting
 * `finishClose()`) on any early return before the claim is handed off. Handoff
 * happens the moment `AsyncCatchUpState` is allocated, because that object
 * releases the claim itself — from the worker when it runs, from its destructor
 * when setup fails and it unwinds. Two owners would decrement twice and
 * underflow the counter, and `finishClose()` waits on it unbounded.
 */
struct CatchUpInFlightClaim {
	DBDescriptor* descriptor;
	const bool& handedOff;

	~CatchUpInFlightClaim() {
		if (!handedOff && --descriptor->operationsInFlight == 0 && descriptor->isClosing()) {
			descriptor->operationsInFlight.notify_all();
		}
	}
};

/**
 * Advances a secondary instance to the primary's current state asynchronously
 * by tailing and replaying the primary's MANIFEST and WAL.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await db.catchUpWithPrimary();
 * ```
 */
napi_value Database::CatchUpWithPrimary(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	if (!throwIfNotSecondary(env, *dbHandle)) {
		return nullptr;
	}

	// Claim an in-flight operation BEFORE queuing so teardown paths that call
	// DBDescriptor::finishClose() — which waits on this counter unbounded —
	// cannot reset descriptor->db under a long replay (a follower catching up on
	// a big backlog opens every new SST/blob eagerly and can run far longer than
	// any bound a drain could reasonably carry).
	auto descriptor = (*dbHandle)->descriptor;
	++descriptor->operationsInFlight;
	bool handedOff = false;
	CatchUpInFlightClaim claim{ descriptor.get(), handedOff };

	if (descriptor->isClosing()) {
		::napi_throw_error(env, nullptr, "Database is closing");
		NAPI_RETURN_UNDEFINED();
	}

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"database.catchUpWithPrimary",
		NAPI_AUTO_LENGTH,
		&name
	));

	// Owned here until the work is queued. An N-API failure on any step below
	// returns through NAPI_STATUS_THROWS, and a leaked state would keep its
	// strong descriptor pin forever: PurgeIfUnreferenced would never see the
	// count drop, so the follower's RocksDB and its <secondaryPath>/.secondary
	// .lock would stay held for the life of the process, leaving that workspace
	// unopenable by any process on the host until restart.
	//
	// The state takes the in-flight claim with it: from here the claim is
	// released exactly once, by the state (its destructor when this unwinds,
	// the worker otherwise). Leaving `handedOff` false would release it twice
	// on a failure path and underflow the counter, wedging finishClose()'s
	// unbounded wait forever.
	//
	// The async-work registration has to precede the allocation for the same
	// reason: ~BaseAsyncState unregisters unconditionally, so a state destroyed
	// during setup would decrement a count that was never incremented and
	// close()'s drain would then report "nothing in flight" while a worker is
	// still running. Refusal means a concurrent self-close published
	// cancellation between the isClosing() check above and here; the claim's
	// destructor releases the in-flight count since handedOff stays false. The
	// registration stays scoped until the state owns it, so a failed allocation
	// releases it too.
	ScopedAsyncWorkRegistration registration(dbHandle->get());
	if (!registration.ok()) {
		::napi_throw_error(env, nullptr, "Database is closing");
		NAPI_RETURN_UNDEFINED();
	}
	auto owned = std::make_unique<AsyncCatchUpState>(env, *dbHandle, descriptor);
	registration.release();
	handedOff = true;
	AsyncCatchUpState* state = owned.get();

	// ~BaseAsyncState drops the resolve/reject refs without deleting them (the
	// completion path deletes them as it calls them), so setup has to.
	struct SetupRefs {
		AsyncCatchUpState* state;
		bool released = false;
		~SetupRefs() {
			if (released) {
				return;
			}
			if (state->resolveRef != nullptr) {
				::napi_delete_reference(state->env, state->resolveRef);
				state->resolveRef = nullptr;
			}
			if (state->rejectRef != nullptr) {
				::napi_delete_reference(state->env, state->rejectRef);
				state->rejectRef = nullptr;
			}
		}
	} setupRefs{ state };
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			auto state = reinterpret_cast<AsyncCatchUpState*>(data);
			// Only the atomic isCancelled() may be inspected here — opened()
			// reads the handle's non-atomic descriptor while a concurrent
			// close() resets it on the JS thread (AGENTS invariant 9; same
			// discipline as CreateCheckpoint). state->descriptor is this
			// worker's own strong pin and stays valid regardless.
			runAsyncExecute(state, [state] {
				if (!state->handle || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during catch-up operation");
				} else {
					state->status = state->descriptor->catchUpWithPrimary();
				}
			});
			state->releaseInFlight();
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			auto state = reinterpret_cast<AsyncCatchUpState*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] {
					if (state->status.ok()) {
						napi_value undefined;
						NAPI_STATUS_THROWS_VOID(::napi_get_undefined(env, &undefined));
						state->callResolve(undefined);
					} else {
						ROCKSDB_STATUS_CREATE_NAPI_ERROR_VOID(state->status, "Catch up with primary failed");
						state->callReject(error);
					}
				});
			}

			delete state;
		},
		state,
		&state->asyncWork
	));

	napi_status queued = ::napi_queue_async_work(env, state->asyncWork);
	if (queued != napi_ok) {
		// The work was created but will never run, and ~BaseAsyncState asserts
		// it was deleted first. The destructor unregisters the async work and
		// releases the in-flight claim; setupRefs deletes the references.
		owned->deleteAsyncWork();
		NAPI_STATUS_THROWS(queued);
	}
	setupRefs.released = true;
	owned.release();

	NAPI_RETURN_UNDEFINED();
}

/**
 * Advances a secondary instance to the primary's current state synchronously.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.catchUpWithPrimarySync();
 * ```
 */
napi_value Database::CatchUpWithPrimarySync(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	if (!throwIfNotSecondary(env, *dbHandle)) {
		return nullptr;
	}

	ROCKSDB_STATUS_THROWS_ERROR_LIKE(
		(*dbHandle)->descriptor->catchUpWithPrimary(),
		"Catch up with primary failed"
	);

	NAPI_RETURN_UNDEFINED();
}

/**
 * Destroys the RocksDB database.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.destroy();
 * ```
 */
napi_value Database::Destroy(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE();

	if (*dbHandle) {
		// A never-opened handle has no native readOnly flag to check (that is
		// only set by open()), so the caller passes the JS-tracked intent
		// (Store::readOnly, fixed at construction) explicitly. An already-opened
		// handle's own flag still applies -- either source rejects the call.
		bool readOnly = (*dbHandle)->readOnly;
		napi_valuetype readOnlyType;
		NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &readOnlyType));
		if (readOnlyType == napi_boolean) {
			bool requestedReadOnly = false;
			NAPI_STATUS_THROWS_ERROR(rocksdb_js::getValue(env, argv[0], requestedReadOnly), "Read-only flag must be a boolean");
			readOnly = readOnly || requestedReadOnly;
		} else if (readOnlyType != napi_undefined) {
			::napi_throw_type_error(env, nullptr, "Read-only flag must be a boolean");
			return nullptr;
		}
		if (readOnly) {
			::napi_throw_error(env, "ERR_DATABASE_READONLY", "Destroy failed: Unsupported operation in read-only mode");
			return nullptr;
		}
		if (!throwIfOperationInFlight(env, **dbHandle, "Cannot destroy the database during one of its own operations")) {
			return nullptr;
		}
		// A handle that was never opened knows no path, and destroy ends in
		// remove_all(): refuse rather than resolve an empty string into
		// whatever the platform makes of it.
		if ((*dbHandle)->identityPath.empty() && (*dbHandle)->path.empty()) {
			::napi_throw_error(env, nullptr, "Database must be opened before it can be destroyed");
			return nullptr;
		}
		try {
			// Opened handles retain this immutable identity; see DBHandle::identityPath.
			const std::string identityPath = (*dbHandle)->identityPath.empty()
				? rocksdb_js::resolveIdentityPath((*dbHandle)->path).string()
				: (*dbHandle)->identityPath;
			DBRegistry::DestroyDB(identityPath);
		} catch (const std::exception& e) {
			DEBUG_LOG("%p Database::Destroy Error: %s\n", dbHandle->get(), e.what());
			::napi_throw_error(env, nullptr, e.what());
			return nullptr;
		} catch (...) {
			::napi_throw_error(env, nullptr, "Unknown native database destruction failure");
			return nullptr;
		}
	} else {
		::napi_throw_error(env, nullptr, "Invalid database handle");
		return nullptr;
	}

	NAPI_RETURN_UNDEFINED();
}

static rocksdb::Status dropColumnFamily(DBHandle& dbHandle) noexcept {
	try {
		dbHandle.descriptor->retryPendingReclaims();
		bool retiredNow = false;
		rocksdb::Status status = dbHandle.descriptor->retireColumnFamily(dbHandle.columnDescriptor, retiredNow);
		if (retiredNow && dbHandle.enableVerificationTable) {
			VerificationTable* vt = DBSettings::getInstance().getVerificationTableRaw();
			if (vt) vt->settleAllSlots();
		}
		return status;
	} catch (const std::exception& e) {
		// `Status::IOError(msg)` heap-copies the message, so building the
		// status can itself throw `std::bad_alloc`. This function is
		// `noexcept` (invariant 24: reclamation runs from commit completions
		// and destructors), so that second failure has to fall through to the
		// message-free status below rather than terminate the process.
		try {
			return rocksdb::Status::IOError(e.what());
		} catch (...) {
		}
	} catch (...) {
	}
	return rocksdb::Status::IOError();
}

/**
 * Drops the RocksDB database column family asynchronously. If the column family
 * is the default, it will clear the database instead.
 *
 * The name is retired before this returns; the physical drop is deferred
 * behind any commit already admitted on the family (see AGENTS.md
 * invariant 24), so a rejection here reports a physical drop this call ran
 * itself and that will be retried, never a family that is still reachable.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await db.drop();
 * ```
 */
static napi_value dropDefault(napi_env env, napi_callback_info info) {
	return doClear(env, info, "Drop failed");
}

napi_value Database::Drop(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	if ((*dbHandle)->getColumnFamilyName() == "default") {
		return guardAsyncEntry<dropDefault>(env, info);
	}

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	napi_value global;
	NAPI_STATUS_THROWS(::napi_get_global(env, &global));

	DEBUG_LOG("%p Database::Drop dropping database: %s\n", dbHandle->get(), (*dbHandle)->path.c_str());
	rocksdb::Status status = dropColumnFamily(**dbHandle);
	__operationGuard.release();
	if (!status.ok()) {
		napi_value error = nullptr;
		rocksdb_js::createRocksDBError(env, status, "Drop failed", error);
		if (error == nullptr) {
			return nullptr;
		}
		NAPI_STATUS_THROWS_ERROR(::napi_call_function(
									 env, global, reject, 1, &error, nullptr
								 ),
			"Failed to call reject function");
		return nullptr;
	}

	NAPI_STATUS_THROWS_ERROR(::napi_call_function(
								 env, global, resolve, 0, nullptr, nullptr
							 ),
		"Failed to call resolve function");
	DEBUG_LOG("%p Database::Drop dropped database\n", dbHandle->get());
	NAPI_RETURN_UNDEFINED();
}

/**
 * Drops the RocksDB database column family. If the column family is the
 * default, it will clear the database instead. Same deferral contract as
 * `drop()`.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.dropSync();
 * ```
 */
napi_value Database::DropSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	if ((*dbHandle)->getColumnFamilyName() == "default") {
		return doClearSync(env, info, "Drop failed");
	}

	DEBUG_LOG("%p Database::DropSync dropping database: %s\n", dbHandle->get(), (*dbHandle)->path.c_str());
	rocksdb::Status status = dropColumnFamily(**dbHandle);
	if (!status.ok()) {
		napi_value error = nullptr;
		rocksdb_js::createRocksDBError(env, status, "Drop failed", error);
		if (error != nullptr) {
			::napi_throw(env, error);
		}
		return nullptr;
	}

	DEBUG_LOG("%p Database::DropSync dropped database\n", dbHandle->get());
	NAPI_RETURN_UNDEFINED();
}

static napi_status getFlushOptions(napi_env env, napi_value options, bool& allowWriteStall) {
	return rocksdb_js::getProperty(env, options, "allowWriteStall", allowWriteStall);
}

/**
 * Flushes the RocksDB database memtable to disk synchronously.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.flushSync();
 * db.flushSync({ allowWriteStall: true });
 * ```
 */
napi_value Database::FlushSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	bool allowWriteStall = false;
	if (getFlushOptions(env, argv[0], allowWriteStall) != napi_ok) {
		::napi_throw_type_error(env, nullptr, "Flush options must be an object with an optional boolean allowWriteStall");
		return nullptr;
	}

	if ((*dbHandle)->descriptor->readOnly) {
		NAPI_RETURN_UNDEFINED();
	}

	ROCKSDB_STATUS_THROWS_ERROR_LIKE((*dbHandle)->descriptor->flushAndRecord(allowWriteStall), "Flush failed");

	NAPI_RETURN_UNDEFINED();
}

/**
 * Flushes the RocksDB database memtable to disk asynchronously.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await db.flush();
 * await db.flush({ allowWriteStall: true });
 * ```
 */
napi_value Database::Flush(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(3);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	bool allowWriteStall = false;
	if (getFlushOptions(env, argv[2], allowWriteStall) != napi_ok) {
		::napi_throw_type_error(env, nullptr, "Flush options must be an object with an optional boolean allowWriteStall");
		return nullptr;
	}

	if ((*dbHandle)->descriptor->readOnly) {
		__operationGuard.release();
		napi_value recv;
		NAPI_STATUS_THROWS(::napi_get_undefined(env, &recv));
		napi_value ignored;
		NAPI_STATUS_THROWS(::napi_call_function(env, recv, resolve, 0, nullptr, &ignored));
		NAPI_RETURN_UNDEFINED();
	}

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"database.flush",
		NAPI_AUTO_LENGTH,
		&name
	));

	auto state = new AsyncFlushState(env, *dbHandle, allowWriteStall);
	state->completed.store(true, std::memory_order_relaxed);
	PendingAsyncState pending(env, state);
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			auto state = reinterpret_cast<AsyncFlushState*>(data);
			// check if database is still open before proceeding
			runAsyncExecute(state, [state] {
				if (!state->handle || !state->handle->opened() || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during flush operation");
				} else {
					// Recorded here, before the signal below lets a close release the log stores.
					state->status = state->handle->descriptor->flushAndRecord(state->allowWriteStall);
				}
			});
			// signal that execute handler is complete
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			auto state = reinterpret_cast<AsyncFlushState*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] {
					if (state->status.ok()) {
						napi_value undefined;
						NAPI_STATUS_THROWS_VOID(::napi_get_undefined(env, &undefined));
						state->callResolve(undefined);
					} else {
						ROCKSDB_STATUS_CREATE_NAPI_ERROR_VOID(state->status, "Flush failed");
						state->callReject(error);
					}
				});
			}

			delete state;
		},
		state,
		&state->asyncWork
	));

	pending.release();
	state->completed.store(false, std::memory_order_relaxed);
	if (!admitAsyncWorkOrReject(env, (*dbHandle).get(), state, "Database is closing")) {
		NAPI_RETURN_UNDEFINED();
	}

	if (!queueAsyncWorkOrReject(env, state, "Failed to queue flush work")) {
		NAPI_RETURN_UNDEFINED();
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * `DB::SyncWAL` on the calling thread; returns without syncing on a read-only
 * database. The operation guard is held for the whole sync, so close waits.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * db.syncWalSync();
 * ```
 */
napi_value Database::SyncWalSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	if ((*dbHandle)->descriptor->readOnly) {
		NAPI_RETURN_UNDEFINED();
	}

	ROCKSDB_STATUS_THROWS_ERROR_LIKE((*dbHandle)->descriptor->syncWal(), "WAL sync failed");

	NAPI_RETURN_UNDEFINED();
}

/**
 * `DB::SyncWAL` on the libuv threadpool; resolves without syncing on a
 * read-only database.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * await new Promise((resolve, reject) => db.syncWal(resolve, reject));
 * ```
 */
napi_value Database::SyncWal(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	napi_value resolve = argv[0];
	napi_value reject = argv[1];

	if ((*dbHandle)->descriptor->readOnly) {
		__operationGuard.release();
		napi_value recv;
		NAPI_STATUS_THROWS(::napi_get_undefined(env, &recv));
		napi_value ignored;
		NAPI_STATUS_THROWS(::napi_call_function(env, recv, resolve, 0, nullptr, &ignored));
		NAPI_RETURN_UNDEFINED();
	}

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		"database.syncWal",
		NAPI_AUTO_LENGTH,
		&name
	));

	// Same setup discipline as CatchUpWithPrimary: the registration precedes the
	// allocation because ~BaseAsyncState unregisters unconditionally, and the
	// state is owned until the work is queued so a failed N-API step frees it.
	ScopedAsyncWorkRegistration registration(dbHandle->get());
	if (!registration.ok()) {
		::napi_throw_error(env, nullptr, "Database is closing");
		NAPI_RETURN_UNDEFINED();
	}
	auto owned = std::make_unique<BaseAsyncState<std::shared_ptr<DBHandle>>>(env, *dbHandle);
	registration.release();
	auto state = owned.get();

	// ~BaseAsyncState drops the resolve/reject refs without deleting them (the
	// completion path deletes them as it calls them), so setup has to.
	struct SetupRefs {
		BaseAsyncState<std::shared_ptr<DBHandle>>* state;
		bool released = false;
		~SetupRefs() {
			if (released) {
				return;
			}
			if (state->resolveRef != nullptr) {
				::napi_delete_reference(state->env, state->resolveRef);
				state->resolveRef = nullptr;
			}
			if (state->rejectRef != nullptr) {
				::napi_delete_reference(state->env, state->rejectRef);
				state->rejectRef = nullptr;
			}
		}
	} setupRefs{ state };
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,
		nullptr,
		name,
		[](napi_env doNotUse, void* data) {
			auto state = reinterpret_cast<BaseAsyncState<std::shared_ptr<DBHandle>>*>(data);
			runAsyncExecute(state, [state] {
				if (!state->handle || !state->handle->opened() || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during WAL sync");
				} else {
					state->status = state->handle->descriptor->syncWal();
				}
			});
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) {
			auto state = reinterpret_cast<BaseAsyncState<std::shared_ptr<DBHandle>>*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] {
					if (state->status.ok()) {
						napi_value undefined;
						NAPI_STATUS_THROWS_VOID(::napi_get_undefined(env, &undefined));
						state->callResolve(undefined);
					} else {
						ROCKSDB_STATUS_CREATE_NAPI_ERROR_VOID(state->status, "WAL sync failed");
						state->callReject(error);
					}
				});
			}

			delete state;
		},
		state,
		&state->asyncWork
	));

	napi_status queued = ::napi_queue_async_work(env, state->asyncWork);
	if (queued != napi_ok) {
		// created but never run: the destructor unregisters it after it is deleted
		owned->deleteAsyncWork();
		NAPI_STATUS_THROWS(queued);
	}
	setupRefs.released = true;
	owned.release();

	NAPI_RETURN_UNDEFINED();
}

/**
 * Asynchronously gets a value from the RocksDB database. The first argument, that specifies the key, can be a buffer or a number
 * indicating the length of the key that was written to the shared buffer.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const value = await db.get('foo');
 * ```
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const b = Buffer.alloc(1024);
 * db.setDefaultKeyBuffer(b);
 * b.utf8Write('foo');
 * const value = await db.get(3);
 * ```
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txnId = 123;
 * const value = await db.get('foo', txnId);
 * ```
 */
napi_value Database::Get(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(6);

	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();
	rocksdb::Slice keySlice;
	if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*dbHandle)->defaultKeyBufferPtr, "Key must be a buffer")) {
		return nullptr;
	}
	std::string key(keySlice.data(), keySlice.size());

	napi_value resolve = argv[1];
	napi_value reject = argv[2];

	napi_valuetype txnIdType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[3], &txnIdType));

	// argv[4]: optional expectedVersion for VT check and populate.
	bool hasExpectedVersion = false;
	uint64_t expectedVersion = 0;
	if (argc >= 5) {
		hasExpectedVersion = parseExpectedVersion(env, argv[4], expectedVersion);
	}
	const int32_t optionalFlags = parseOptionalFlags(env, argv[5]);

	if (txnIdType == napi_number) {
		uint64_t txnId;
		if (!rocksdb_js::readTransactionId(env, argv[3], txnId)) {
			return nullptr;
		}

		auto txnHandle = getOwnedTransaction(env, *(*dbHandle)->descriptor, txnId, "Get failed");
		if (!txnHandle) {
			return nullptr;
		}
		auto read = txnHandle->prepareGet(env, std::move(key), resolve, reject);
		if (!read.state) {
			return nullptr;
		}
		return txnHandle->get(env, std::move(read), *dbHandle, optionalFlags, hasExpectedVersion, expectedVersion);
	}

	const bool wantsPopulate = readWantsPopulate(optionalFlags, *dbHandle);
	VtSlotRef vtSlot;
	if (hasExpectedVersion || wantsPopulate) {
		vtSlot = vtSlotFor(*dbHandle, DBSettings::getInstance().getVerificationTableRaw(), keySlice);
	}

	// No snapshot to order against: observe the slot before the read so the post-read CAS only
	// publishes when no write cycle intervened.
	const uint64_t vtObserved = vtSlot ? vtSlot.load() : 0;

	rocksdb::ReadOptions readOptions;
	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_latin1(
		env,
		"rocksdb-js.get",
		NAPI_AUTO_LENGTH,
		&name
	));

	auto state = new AsyncGetState<std::shared_ptr<DBHandle>>(env, *dbHandle, readOptions, std::move(key));
	state->completed.store(true, std::memory_order_relaxed);
	PendingAsyncState pending(env, state);
	state->vtSlot = vtSlot;
	state->vtObserved = vtObserved;
	state->hasExpectedVersion = hasExpectedVersion;
	state->expectedVersion = expectedVersion;
	state->wantsPopulate = wantsPopulate;
	state->vtPublish = (*dbHandle)->enableVerificationTable;
	NAPI_STATUS_THROWS(::napi_create_reference(env, resolve, 1, &state->resolveRef));
	NAPI_STATUS_THROWS(::napi_create_reference(env, reject, 1, &state->rejectRef));

	NAPI_STATUS_THROWS(::napi_create_async_work(
		env,       // node_env
		nullptr,   // async_resource
		name,      // async_resource_name
		[](napi_env doNotUse, void* data) { // execute
			auto state = reinterpret_cast<AsyncGetState<std::shared_ptr<DBHandle>>*>(data);
			// check if database is still open before proceeding
			runAsyncExecute(state, [state] {
				if (!state->handle || !state->handle->opened() || state->handle->isCancelled()) {
					state->status = rocksdb::Status::Aborted("Database closed during get operation");
				} else {
					state->status = state->handle->descriptor->db->Get(
						state->readOptions,
						state->handle->getColumnFamilyHandle(),
						state->key,
						&state->value
					);
					if (state->status.ok() && state->vtSlot) {
						vtCheckAsyncGet(
							state,
							state->handle->descriptor->db.get(),
							state->handle->getColumnFamilyHandle()
						);
					}
				}
			});
			// signal that execute handler is complete
			state->signalExecuteCompleted();
		},
		[](napi_env env, napi_status status, void* data) { // complete
			auto state = reinterpret_cast<AsyncGetState<std::shared_ptr<DBHandle>>*>(data);

			state->deleteAsyncWork();

			if (status != napi_cancelled) {
				runAsyncComplete(env, state, [env, state] { resolveGetResult(env, "Get failed", state); });
			}

			delete state;
		},
		state,     // data
		&state->asyncWork // -> result
	));

	// Balances the unregisterAsyncWork() that BaseAsyncState::signalExecuteCompleted()
	// performs at the end of the execute handler. Without it the count goes negative,
	// so close() does not wait for this read and the worker dereferences a descriptor
	// that close() has already reset.
	pending.release();
	state->completed.store(false, std::memory_order_relaxed);
	if (!admitAsyncWorkOrReject(env, (*dbHandle).get(), state, "Database is closing")) {
		napi_value returnStatus;
		NAPI_STATUS_THROWS(::napi_create_uint32(env, 1, &returnStatus));
		return returnStatus;
	}

	if (!queueAsyncWorkOrReject(env, state, "Failed to queue get work")) {
		napi_value returnStatus;
		NAPI_STATUS_THROWS(::napi_create_uint32(env, 1, &returnStatus));
		return returnStatus;
	}

	napi_value returnStatus;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, 1, &returnStatus));
	return returnStatus;
}

/**
 * Returns the most recent background error as a `BackgroundError` instance, or
 * `null` when none has occurred on this database. The value is purely historical
 * — it is not cleared by a successful `resume()`. A background error with
 * `writesDisabled === true` means RocksDB has stopped accepting writes; call
 * `resume()` once the underlying condition clears. See HarperFast/rocksdb-js#730.
 *
 * @example
 * ```typescript
 * const err = db.getLastError();
 * if (err?.writesDisabled) db.resume();
 * ```
 */
napi_value Database::GetLastError(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	std::string json = (*dbHandle)->descriptor->getLastError();
	if (json.empty()) {
		napi_value result;
		NAPI_STATUS_THROWS(::napi_get_null(env, &result));
		return result;
	}

	// Returns nullptr with a pending exception on failure (propagated to JS).
	return BackgroundError::New(env, json);
}

/**
 * Sets or clears the last background error (mirroring the Win32
 * `SetLastError`/`GetLastError` pair). Passing an object stores it as the last
 * error and emits the `'error'` event with the reconstructed `BackgroundError`;
 * passing `null`/`undefined` (or no argument) clears it, so a subsequent
 * `getLastError()` returns `null` and no event fires. Useful to reset the error
 * after handling/recovering it, and to inject one in tests. See
 * HarperFast/rocksdb-js#730.
 *
 * @example
 * ```typescript
 * db.setLastError(null); // reset after recovery
 * ```
 */
napi_value Database::SetLastError(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	napi_valuetype argType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &argType));

	if (argType == napi_undefined || argType == napi_null) {
		(*dbHandle)->descriptor->setLastError(""); // clear (silent)
		NAPI_RETURN_UNDEFINED();
	}

	if (argType != napi_object) {
		::napi_throw_type_error(env, nullptr, "setLastError expects an object or null");
		NAPI_RETURN_UNDEFINED();
	}

	// Serialize the object to the same JSON form OnBackgroundError stores, so it
	// round-trips through BackgroundError::New when read back / emitted.
	napi_value global;
	napi_value json;
	napi_value stringify;
	napi_value jsonString;
	NAPI_STATUS_THROWS(::napi_get_global(env, &global));
	NAPI_STATUS_THROWS(::napi_get_named_property(env, global, "JSON", &json));
	NAPI_STATUS_THROWS(::napi_get_named_property(env, json, "stringify", &stringify));
	NAPI_STATUS_THROWS(::napi_call_function(env, json, stringify, 1, &argv[0], &jsonString));

	size_t len = 0;
	NAPI_STATUS_THROWS(::napi_get_value_string_utf8(env, jsonString, nullptr, 0, &len));
	std::string jsonStr(len, '\0');
	NAPI_STATUS_THROWS(::napi_get_value_string_utf8(env, jsonString, &jsonStr[0], len + 1, nullptr));

	(*dbHandle)->descriptor->setLastError(std::move(jsonStr));
	NAPI_RETURN_UNDEFINED();
}

/**
 * Attempts to recover the database from a background error by calling RocksDB's
 * `DB::Resume()`. When a write fails at the filesystem level (e.g. a full disk),
 * RocksDB records a hard background error and stops accepting writes; the
 * database emits an `'error'` event and becomes effectively read-only until
 * recovery. Call this after the underlying condition has cleared (e.g. disk
 * space freed): on success writes are accepted again (and RocksDB can resume the
 * obsolete-file cleanup it was blocking); on failure the condition has not
 * actually cleared, and this throws with the RocksDB error while the database
 * stays read-only. A no-op on a healthy database. Runs synchronously — recovery
 * can re-flush memtables, so it may briefly block. See HarperFast/rocksdb-js#730.
 *
 * @example
 * ```typescript
 * // after freeing disk space:
 * db.resume();
 * ```
 */
napi_value Database::Resume(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	rocksdb::Status status = (*dbHandle)->descriptor->db->Resume();
	if (!status.ok()) {
		napi_value error;
		rocksdb_js::createRocksDBError(env, status, "Resume failed", error);
		::napi_throw(env, error);
		NAPI_RETURN_UNDEFINED();
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Returns the compression currently in effect for this database's column family,
 * read live from the open RocksDB via `GetOptions`, as an object
 * `{ algorithm, level? }`. `algorithm` is a friendly name (e.g. "lz4", "zstd",
 * "none"); `level` is included only when a non-default compression level is set.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * db.getCompression(); // { algorithm: 'zstd', level: 3 }
 * ```
 */
napi_value Database::GetCompression(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	rocksdb::Options opts = (*dbHandle)->descriptor->db->GetOptions((*dbHandle)->getColumnFamilyHandle());
	std::string name = compressionNameFromType(opts.compression);

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));

	napi_value algorithm;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, name.c_str(), NAPI_AUTO_LENGTH, &algorithm));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "algorithm", algorithm));

	// compression_opts.level defaults to kDefaultCompressionLevel (a sentinel
	// meaning "use the algorithm's own default"); only surface a level that was
	// explicitly configured.
	if (opts.compression_opts.level != rocksdb::CompressionOptions::kDefaultCompressionLevel) {
		napi_value level;
		NAPI_STATUS_THROWS(::napi_create_int32(env, opts.compression_opts.level, &level));
		NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "level", level));
	}

	return result;
}

napi_value Database::GetOpenSettingsForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	const auto& descriptor = (*dbHandle)->descriptor;
	const auto* tableOptions = descriptor->cfOptions.table_factory
		? descriptor->cfOptions.table_factory->GetOptions<rocksdb::BlockBasedTableOptions>()
		: nullptr;
	const auto sharedCache = DBSettings::getInstance().peekBlockCache();
	const bool sharedBlockCache = tableOptions && sharedCache && tableOptions->block_cache == sharedCache;

	napi_value result;
	napi_value value;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));
	NAPI_STATUS_THROWS(::napi_get_boolean(env, sharedBlockCache, &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "sharedBlockCache", value));
	NAPI_STATUS_THROWS(::napi_get_boolean(env, descriptor->attachedWriteBufferManager != nullptr, &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "writeBufferManager", value));
	NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(descriptor->cfOptions.arena_block_size), &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "arenaBlockSize", value));
	NAPI_STATUS_THROWS(::napi_get_boolean(env, descriptor->parallelValidation, &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "parallelValidation", value));
	NAPI_STATUS_THROWS(::napi_create_uint32(env, descriptor->occLockBuckets, &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "occLockBuckets", value));
	NAPI_STATUS_THROWS(::napi_get_boolean(env, descriptor->attachedWriteBufferManager && descriptor->attachedWriteBufferManager->cost_to_cache(), &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "writeBufferManagerCostToCache", value));
	NAPI_STATUS_THROWS(::napi_create_uint32(env, descriptor->commitWorker.maxThreads, &value));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "commitThreads", value));
	return result;
}

/**
 * Dynamically changes the compression algorithm (and optional level) in effect
 * for this database's column family, on an already-open database, without
 * closing/reopening anything.
 *
 * `compression_opts` is supplied via RocksDB's nested-option string syntax so
 * only `level` is touched; every other `CompressionOptions` sub-field remains
 * at its current live value. Omitting the level resets it to
 * `kDefaultCompressionLevel`, mirroring `applyCompression` in
 * `db_descriptor.cpp` (the open-time path).
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * db.setCompression('zstd', 19);
 * ```
 */
napi_value Database::SetCompression(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	// A concurrent close can otherwise invalidate the DB or column-family handle.
	ACQUIRE_OPERATIONS_LOCK();
	THROW_IF_READONLY((*dbHandle)->descriptor, "Set compression failed: ");

	NAPI_GET_STRING(argv[0], compressionName, "Compression algorithm is required");
	std::optional<rocksdb::CompressionType> type = compressionTypeFromName(compressionName);
	if (!type || !isCompressionSupported(*type)) {
		std::string errorMsg = "Unsupported compression algorithm: " + compressionName;
		::napi_throw_error(env, nullptr, errorMsg.c_str());
		return nullptr;
	}

	int level = rocksdb::CompressionOptions::kDefaultCompressionLevel;
	napi_valuetype levelType = napi_undefined;
	if (argc > 1) {
		NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &levelType));
	}
	if (levelType != napi_undefined && levelType != napi_null) {
		if (levelType != napi_number) {
			::napi_throw_error(env, nullptr, "compressionLevel must be a number");
			return nullptr;
		}
		double compressionLevel = 0;
		NAPI_STATUS_THROWS(::napi_get_value_double(env, argv[1], &compressionLevel));
		if (std::isnan(compressionLevel) || compressionLevel != std::trunc(compressionLevel) ||
			compressionLevel < -2147483648.0 || compressionLevel > 2147483647.0) {
			::napi_throw_error(env, nullptr, "compressionLevel must be a 32-bit integer");
			return nullptr;
		}
		level = static_cast<int>(compressionLevel);
	}

	rocksdb::ColumnFamilyHandle* cf = (*dbHandle)->getColumnFamilyHandle();
	rocksdb::Options current = (*dbHandle)->descriptor->db->GetOptions(cf);
	bool alreadyLive = current.compression == *type && current.blob_compression_type == *type &&
		current.compression_opts.level == level;
	if (alreadyLive && !(*dbHandle)->columnDescriptor->compressionPersistDirty.load()) {
		NAPI_RETURN_UNDEFINED();
	}

	std::string compressionTypeString;
	rocksdb::Status serializeStatus = rocksdb::GetStringFromCompressionType(&compressionTypeString, *type);
	if (!serializeStatus.ok()) {
		std::string errorMsg = "Failed to serialize compression type: " + serializeStatus.ToString();
		::napi_throw_error(env, nullptr, errorMsg.c_str());
		return nullptr;
	}

	std::unordered_map<std::string, std::string> newOptions;
	newOptions["compression"] = compressionTypeString;
	newOptions["blob_compression_type"] = compressionTypeString;
	newOptions["compression_opts"] = "level=" + std::to_string(level) + ";";

	rocksdb::Status status = (*dbHandle)->descriptor->db->SetOptions(cf, newOptions);
	if (!status.ok()) {
		// SetOptions can apply the live setting before failing to persist it.
		rocksdb::Options liveAfterFailure = (*dbHandle)->descriptor->db->GetOptions(cf);
		bool appliedInMemoryOnly = liveAfterFailure.compression == *type &&
			liveAfterFailure.blob_compression_type == *type &&
			liveAfterFailure.compression_opts.level == level;
		// Sticky, not overwritten: a call that never touched live options (e.g. this
		// request failed before SetOptions applied anything) must not clear a pending
		// retry flag an earlier failed persist already set, or the next identical
		// request takes the alreadyLive shortcut above and never retries the persist.
		if (appliedInMemoryOnly) {
			(*dbHandle)->columnDescriptor->compressionPersistDirty.store(true);
		}
		std::string msg = appliedInMemoryOnly
			? "Set compression failed to persist (the new compression is already active "
			  "in memory, but the on-disk OPTIONS file was not updated -- a cold reopen "
			  "of this column family will revert to the prior compression)"
			: "Set compression failed";
		napi_value error = nullptr;
		rocksdb_js::createRocksDBError(env, status, msg.c_str(), error);
		if (error != nullptr) {
			// Lets the JS wrapper resync its cached open-time compression option from
			// live state when the in-memory apply succeeded despite the throw, instead
			// of resubmitting a stale value on the next same-instance reopen.
			napi_value appliedInMemoryOnlyValue;
			if (::napi_get_boolean(env, appliedInMemoryOnly, &appliedInMemoryOnlyValue) == napi_ok) {
				::napi_set_named_property(env, error, "appliedInMemoryOnly", appliedInMemoryOnlyValue);
			}
			::napi_throw(env, error);
		}
		return nullptr;
	}
	(*dbHandle)->columnDescriptor->compressionPersistDirty.store(false);

	NAPI_RETURN_UNDEFINED();
}

/**
 * Returns the informational log settings currently in effect for this
 * database, read live from RocksDB via `GetDBOptions`, as
 * `{ maxLogFileSize, infoLogLevel }`. These are database-wide (`DBOptions`)
 * settings, not per-column-family, so no column-family handle is involved.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * db.getLogOptions(); // { maxLogFileSize: 16777216, infoLogLevel: 1 }
 * ```
 */
napi_value Database::GetLogOptions(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	// Guard against a concurrent destroy()/close on another handle for the same
	// (process-global) descriptor resetting descriptor->db mid-read.
	ACQUIRE_OPERATIONS_LOCK();

	// GetDBOptions() returns only the DB-wide options; GetOptions(cf) would copy
	// the full combined Options (CF table/blob settings, block-cache + comparator
	// shared_ptrs, etc.) just to read two DB-wide fields.
	rocksdb::DBOptions opts = (*dbHandle)->descriptor->db->GetDBOptions();

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));

	napi_value maxLogFileSize;
	NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(opts.max_log_file_size), &maxLogFileSize));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "maxLogFileSize", maxLogFileSize));

	napi_value infoLogLevel;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, static_cast<uint32_t>(opts.info_log_level), &infoLogLevel));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "infoLogLevel", infoLogLevel));

	return result;
}

/**
 * Gets the number of keys within a range or in the entire RocksDB database.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const total = db.getCount();
 * const range = db.getCount({ start: 'a', end: 'z' });
 * ```
 */
napi_value Database::GetCount(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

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

	uint64_t count = 0;

	napi_valuetype txnIdType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &txnIdType));

	if (txnIdType == napi_number) {
		uint64_t txnId;
		if (!rocksdb_js::readTransactionId(env, argv[1], txnId)) {
			return nullptr;
		}

		auto txnHandle = getOwnedTransaction(env, *(*dbHandle)->descriptor, txnId, "Get count failed");
		if (!txnHandle) {
			return nullptr;
		}
		try {
			const CountScan scan = txnHandle->getCount(itOptions, count, *dbHandle);
			if (scan != CountScan::Counted) {
				::napi_throw_error(env, nullptr, countScanRefusal(scan, /*transactional=*/true));
				NAPI_RETURN_UNDEFINED();
			}
		} catch (const std::exception& e) {
			::napi_throw_error(env, nullptr, e.what());
			NAPI_RETURN_UNDEFINED();
		}
	} else {
		try {
			std::unique_ptr<DBIteratorHandle> itHandle = std::make_unique<DBIteratorHandle>(*dbHandle, itOptions);
			const CountScan scan = itHandle->countRemaining(count);
			if (scan != CountScan::Counted) {
				::napi_throw_error(env, nullptr, countScanRefusal(scan, /*transactional=*/false));
				NAPI_RETURN_UNDEFINED();
			}
		} catch (const std::exception& e) {
			::napi_throw_error(env, nullptr, e.what());
			NAPI_RETURN_UNDEFINED();
		}
	}

	DEBUG_LOG("%p Database::GetCount count=%llu\n", dbHandle->get(), count);

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, count, &result));
	return result;
}

struct RangeEstimate {
	double count = 0;
	double memtableCount = 0;
	double sstCount = 0;
	double entriesPerBlock = 0;
	double liveFraction = 1;
	bool degraded = false;
};

/**
 * Estimates the number of live keys in `[start, end)` from RocksDB statistics
 * alone — no iteration:
 *
 * - memtable portion: `GetApproximateMemTableStats` returns an entry count
 *   directly (it counts all memtable entries, including tombstones and
 *   overwrites, so it can over-report a recently-deleted range).
 * - SST portion: the approximate file bytes covered by the range
 *   (`GetApproximateSizes`) converted to entries using the live-entry density
 *   of only the SSTs overlapping the range (`GetPropertiesOfTablesInRange`:
 *   `(num_entries - num_deletions) / file bytes`). Using range-local table
 *   properties keeps the density honest when entry sizes vary across the
 *   keyspace, and needs no cache/invalidation.
 *
 * Overlapping versions of a key in multiple levels are counted once per
 * level, so the estimate skews high on heavily-overwritten ranges until
 * compaction; resolution is bounded by SST data-block granularity, so tiny
 * ranges can over-report or report zero for present keys.
 */
static RangeEstimate estimateRangeCount(rocksdb::DB* db, rocksdb::ColumnFamilyHandle* cf, const rocksdb::Slice& start, const rocksdb::Slice& end) {
	rocksdb::Range range(start, end);
	RangeEstimate result;

	uint64_t memtableCount = 0;
	uint64_t memtableSize = 0;
	db->GetApproximateMemTableStats(cf, range, &memtableCount, &memtableSize);
	result.memtableCount = static_cast<double>(memtableCount);
	result.count = result.memtableCount;

	rocksdb::SizeApproximationOptions sizeOptions;
	sizeOptions.include_memtables = false;
	sizeOptions.files_size_error_margin = 0.1;
	uint64_t sstBytes = 0;
	rocksdb::Status status = db->GetApproximateSizes(sizeOptions, cf, &range, 1, &sstBytes);
	if (!status.ok()) {
		result.degraded = true;
		return result;
	}

	rocksdb::TablePropertiesCollection props;
	status = db->GetPropertiesOfTablesInRange(cf, &range, 1, &props);
	uint64_t entries = 0;
	uint64_t deletions = 0;
	uint64_t fileBytes = 0;
	uint64_t dataBlocks = 0;
	if (status.ok()) {
		for (const auto& prop : props) {
			if (!prop.second) {
				result.degraded = true;
				continue;
			}
			const rocksdb::TableProperties& p = *prop.second;
			entries += p.num_entries;
			deletions += p.num_deletions;
			// Approximate the on-disk file size covered by table properties;
			// GetApproximateSizes offsets span data + index + filter blocks,
			// so the density denominator must too.
			fileBytes += p.data_size + p.index_size + p.filter_size;
			dataBlocks += p.num_data_blocks;
		}
	} else {
		result.degraded = true;
	}
	if (entries <= deletions || fileBytes == 0) {
		// A nonzero byte estimate without density leaves the SST portion unknown.
		result.degraded = result.degraded || sstBytes != 0;
		return result;
	}
	if (sstBytes == 0) {
		result.degraded = true;
		return result;
	}

	double density = static_cast<double>(entries - deletions) / static_cast<double>(fileBytes);
	result.sstCount = static_cast<double>(sstBytes) * density;
	result.count += result.sstCount;
	result.entriesPerBlock = dataBlocks > 0
		? static_cast<double>(entries - deletions) / static_cast<double>(dataBlocks)
		: 0;
	result.liveFraction = static_cast<double>(entries - deletions) / static_cast<double>(entries);
	return result;
}

/**
 * Heuristic [0, 1] trust indicator for a range estimate — 1 only when exact.
 * Combines the estimate's resolution (SST portion is quantized to data-block
 * granularity, memtable counts to skip-list sampling granularity) with the
 * tombstone fraction of the overlapping SSTs (a proxy for overwrite/delete
 * skew the estimate cannot see).
 */
static double estimateConfidence(const RangeEstimate& est) {
	if (est.degraded) {
		return 0.1;
	}
	if (est.count <= 0) {
		return 0.95;
	}
	double sstResolution = std::max(est.entriesPerBlock, 1.0);
	double memtableResolution = 8;
	double resolution = (est.sstCount * sstResolution + est.memtableCount * memtableResolution) / est.count;
	double granularity = est.count / (est.count + resolution);
	return granularity * (0.5 + 0.5 * est.liveFraction);
}

/**
 * Estimates the number of keys within a range without iterating, returning
 * `{ count, confidence }`. Both keys are optional buffers; an open-ended side
 * is handled by subtracting the complementary range from the
 * whole-column-family `estimate-num-keys` (an empty slice is the *smallest*
 * key, so it must never be passed as an upper bound).
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const { count, confidence } = db.estimateCount(startBuffer, endBuffer);
 * ```
 */
napi_value Database::EstimateCount(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	rocksdb::DB* db = (*dbHandle)->descriptor->db.get();
	rocksdb::ColumnFamilyHandle* cf = (*dbHandle)->getColumnFamilyHandle();

	// N-API may return a null data pointer for a zero-length buffer.
	void* startData = nullptr;
	size_t startLength = 0;
	napi_valuetype startType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &startType));
	bool hasStart = startType != napi_undefined && startType != napi_null;
	if (hasStart) {
		NAPI_STATUS_THROWS(::napi_get_buffer_info(env, argv[0], &startData, &startLength));
	}

	void* endData = nullptr;
	size_t endLength = 0;
	napi_valuetype endType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &endType));
	bool hasEnd = endType != napi_undefined && endType != napi_null;
	if (hasEnd) {
		NAPI_STATUS_THROWS(::napi_get_buffer_info(env, argv[1], &endData, &endLength));
	}

	rocksdb::Slice startSlice(startLength ? static_cast<const char*>(startData) : "", startLength);
	rocksdb::Slice endSlice(endLength ? static_cast<const char*>(endData) : "", endLength);

	double estimate = 0;
	double confidence = 0;
	if (!hasEnd) {
		uint64_t totalKeys = 0;
		bool totalOk = db->GetIntProperty(cf, rocksdb::DB::Properties::kEstimateNumKeys, &totalKeys);
		double total = static_cast<double>(totalKeys);
		if (!totalOk) {
			estimate = 0;
			confidence = 0;
		} else if (!hasStart || startLength == 0 || totalKeys == 0) {
			estimate = total;
			confidence = totalKeys == 0 ? 0.95 : 0.9;
		} else {
			// No upper bound: estimate [start, ∞) as total minus [min, start).
			RangeEstimate complement = estimateRangeCount(db, cf, rocksdb::Slice(), startSlice);
			estimate = std::max(0.0, total - complement.count);
			double share = estimate / std::max(estimate + complement.count, 1.0);
			confidence = std::min(0.9, estimateConfidence(complement)) * share;
		}
	} else if (endLength == 0 || startSlice.compare(endSlice) >= 0) {
		// Empty end bound (below every key) or inverted/empty range:
		// GetApproximateSizes would underflow (end offset minus start offset
		// in uint64). Comparator is always bytewise (db_descriptor.cpp), so
		// Slice::compare matches key order. Empty by construction, so exact.
		estimate = 0;
		confidence = 1.0;
	} else {
		RangeEstimate rangeEstimate = estimateRangeCount(db, cf, startSlice, endSlice);
		estimate = rangeEstimate.count;
		confidence = estimateConfidence(rangeEstimate);
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));
	napi_value countValue;
	NAPI_STATUS_THROWS(::napi_create_double(env, std::round(estimate), &countValue));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "count", countValue));
	napi_value confidenceValue;
	NAPI_STATUS_THROWS(::napi_create_double(env, confidence, &confidenceValue));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "confidence", confidenceValue));
	return result;
}

napi_value Database::GetMonotonicTimestamp(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();

	double timestamp = rocksdb_js::getMonotonicTimestamp();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, timestamp, &result));
	return result;
}

/**
 * Gets the oldest unreleased snapshot unix timestamp.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const oldestSnapshotTimestamp = db.getOldestSnapshotTimestamp();
 * ```
 */
napi_value Database::GetOldestSnapshotTimestamp(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	uint64_t timestamp = 0;
	bool success = (*dbHandle)->descriptor->db->GetIntProperty(
		(*dbHandle)->getColumnFamilyHandle(),
		"rocksdb.oldest-snapshot-time",
		&timestamp
	);

	if (!success) {
		::napi_throw_error(env, nullptr, "Failed to get oldest snapshot timestamp");
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, timestamp, &result));
	return result;
}

/**
 * Gets a RocksDB database property as a string.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const levelStats = db.getDBProperty('rocksdb.levelstats');
 * ```
 */
napi_value Database::GetDBProperty(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	NAPI_GET_STRING(argv[0], propertyName, "Property name is required");

	std::string value;
	bool success = (*dbHandle)->descriptor->db->GetProperty(
		(*dbHandle)->getColumnFamilyHandle(),
		propertyName,
		&value
	);

	if (!success) {
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(
		env,
		value.c_str(),
		value.length(),
		&result
	));
	return result;
}

/**
 * Gets a RocksDB database property as an integer.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const blobFiles = db.getDBIntProperty('rocksdb.num-blob-files');
 * ```
 */
napi_value Database::GetDBIntProperty(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	NAPI_GET_STRING(argv[0], propertyName, "Property name is required");

	uint64_t value = 0;
	bool success = (*dbHandle)->descriptor->db->GetIntProperty(
		(*dbHandle)->getColumnFamilyHandle(),
		propertyName,
		&value
	);

	if (!success) {
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, value, &result));
	return result;
}

/**
 * Gets a RocksDB statistic.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const stat = db.getStat('rocksdb.block.cache.hit');
 */
napi_value Database::GetStat(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();
	NAPI_GET_STRING(argv[0], statName, "Stat name is required");
	return (*dbHandle)->getStat(env, statName);
}

/**
 * Gets the RocksDB statistics. Requires statistics to be enabled.
 *
 * @example
 * ```typescript
 * const db = NativeDatabase.open('path/to/db');
 * const stats = db.getStats();
 * ```
 */
napi_value Database::GetStats(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	bool all = false;
	NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[0], &all));

	return (*dbHandle)->getStats(env, all);
}

/**
 * Synchronously gets a value from the RocksDB database. The first argument, that specifies the key, can be a buffer or a number
 * indicating the length of the key that was written to the shared buffer.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const value = db.getSync('foo');
 * ```
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const b = Buffer.alloc(1024);
 * db.setDefaultKeyBuffer(b);
 * b.utf8Write('foo');
 * const value = db.getSync(3);
 * ```
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const txnId = 123;
 * const value = db.getSync('foo', txnId);
 * ```
 */
napi_value Database::GetSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(4);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();

	// we store this in key slice (no copying) because we are synchronously using the key
	rocksdb::Slice keySlice;
	if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*dbHandle)->defaultKeyBufferPtr, "Key must be a buffer")) {
		return nullptr;
	}
	int32_t flags;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[1], &flags));
	rocksdb::PinnableSlice value; // we can use a PinnableSlice here, so we can copy directly from the database cache to our buffer
	rocksdb::Status status;

	napi_valuetype txnIdType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &txnIdType));

	// Optional 4th arg: expectedVersion as a JS Number. When provided, we
	// consult the verification table for a fast-path "still fresh" answer
	// before reading. The Number's IEEE 754 bit pattern (host-endian uint64)
	// is the canonical form stored in the table; this matches what
	// VerificationTable::extractVersionFromValue produces from the BE float64
	// timestamp at offset 0 of every Harper record value.
	bool hasExpectedVersion = false;
	uint64_t expectedVersion = 0;
	if (argc >= 4) {
		hasExpectedVersion = parseExpectedVersion(env, argv[3], expectedVersion);
	}

	bool wantsPopulate = readWantsPopulate(flags, *dbHandle);

	// For transactional reads, establish the snapshot BEFORE loading
	// the VT slot. If we loaded the slot first, a complete write cycle
	// (lock → commit → settle) landing between the slot load and
	// ensureSnapshot() would let us pass the FRESH check for V_old while
	// pinning a snapshot that already sees V_new — a torn view. Establishing
	// the snapshot first ensures the write cycle's lock is visible in the VT
	// before our load, so any FRESH hit is consistent with the snapshot.
	// For non-transactional reads (no txnId) there is no snapshot to establish,
	// so the TOCTOU does not apply.
	std::shared_ptr<TransactionHandle> txnHandle;
	if (txnIdType == napi_number) {
		uint64_t txnId;
		if (!rocksdb_js::readTransactionId(env, argv[2], txnId)) {
			return nullptr;
		}
		txnHandle = getOwnedTransaction(env, *(*dbHandle)->descriptor, txnId, "Get sync failed");
		if (!txnHandle) {
			return nullptr;
		}
		txnHandle->ensureSnapshot();
	}

	VtSlotRef vtSlot;
	// Slot value observed up front (after snapshot is established). Reused for
	// both the fast-path check and the post-read conditional CAS, so the
	// populate only succeeds if nothing changed the slot across the read.
	uint64_t vtObserved = 0;
	if ((hasExpectedVersion || wantsPopulate) && !(txnHandle && txnHandle->readsBypassVerificationTable())) {
		vtSlot = vtSlotFor(*dbHandle, DBSettings::getInstance().getVerificationTable(), keySlice);
		if (vtSlot) vtObserved = vtSlot.load();
	}

	// Fast path: caller-supplied version matches the table — return FRESH
	// sentinel without touching RocksDB. Snapshot already established above.
	if (vtSlot && hasExpectedVersion && vtSlot.holds(vtObserved, expectedVersion)) {
		napi_value result;
		NAPI_STATUS_THROWS(::napi_create_int32(env, FRESH_VERSION_FLAG, &result));
		return result;
	}

	rocksdb::ReadOptions readOptions;
	if (flags & ONLY_IF_IN_MEMORY_CACHE_FLAG) {
		// this is used by get() so that the getSync() call will fail if the entry is not in the cache
		readOptions.read_tier = rocksdb::kBlockCacheTier;
	}

	// Tracks the snapshot the read observed (nullptr ⇒ latest committed state),
	// so the VT populate can tell whether the value just read is the latest.
	const rocksdb::Snapshot* readSnapshot = nullptr;
	if (txnHandle) {
		status = txnHandle->getSync(keySlice, value, readOptions, *dbHandle);
		readSnapshot = txnHandle->readSnapshot();
	} else {
		status = (*dbHandle)->descriptor->db->Get(
			readOptions,
			(*dbHandle)->getColumnFamilyHandle(),
			keySlice,
			&value
		);
	}

	if (status.IsNotFound()) {
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	if (status.IsIncomplete()) {
		// This means we only wanted values in memory, it was not found, so return a flag indicating that
		NAPI_STATUS_THROWS(::napi_create_int32(env, NOT_IN_MEMORY_CACHE_FLAG, &result));
		return result;
	}

	if (!status.ok()) {
		ROCKSDB_STATUS_CREATE_NAPI_ERROR(status, "Get failed");
		::napi_throw(env, error);
		return nullptr;
	}

	// Seed the slot, gated so it only becomes cacheable when the published
	// version is the single accessible value (see vtPopulateIfSettled). Passing
	// the value just read plus the read's snapshot lets the gate skip a redundant
	// latest-read when that value is provably the latest committed version.
	// A value whose version the producer marked non-unique is neither answered FRESH nor published
	// (VERSION_NOT_UNIQUE_FLAG); the caller gets the value it read instead.
	if (vtSlot && (wantsPopulate || hasExpectedVersion) && !VerificationTable::valueVersionIsNotUnique(value)) {
		uint64_t extracted = VerificationTable::extractVersionFromValue(value);
		const VtLatestCheck latest = vtCheckLatest(
			(*dbHandle)->descriptor->db.get(),
			(*dbHandle)->getColumnFamilyHandle(),
			keySlice,
			readSnapshot
		);
		if (!latest.notUnique) {
			// A latest read already resolved the version, so hand vtPopulateIfSettled that version as
			// the provably-latest one rather than have it repeat the Get.
			const uint64_t populateVersion = latest.read ? latest.latestVersion : extracted;
			const rocksdb::Snapshot* populateSnapshot = latest.read ? nullptr : readSnapshot;
			if (hasExpectedVersion && extracted == expectedVersion) {
				// Soft VT miss confirmed fresh: the value still carries the caller's
				// expected version, so the cached value is valid for this read.
				vtPopulateIfSettled(*dbHandle, vtSlot, keySlice, populateVersion, populateSnapshot, vtObserved);
				napi_value freshResult;
				NAPI_STATUS_THROWS(::napi_create_int32(env, FRESH_VERSION_FLAG, &freshResult));
				return freshResult;
			}
			vtPopulateIfSettled(*dbHandle, vtSlot, keySlice, populateVersion, populateSnapshot, vtObserved);
		}
	}

	if (!(flags & ALWAYS_CREATE_NEW_BUFFER_FLAG) && // this flag is used by getBinary() to force a new buffer to be created (that can safely live long-term)
		(*dbHandle)->defaultValueBufferPtr != nullptr &&
		value.size() <= (*dbHandle)->defaultValueBufferLength) {
		// if it fits in the default value buffer, copy the data and just return the length
		::memcpy((*dbHandle)->defaultValueBufferPtr, value.data(), value.size());
		NAPI_STATUS_THROWS(::napi_create_int32(env, value.size(), &result));
		return result;
	}

	// otherwise, create a new buffer and return it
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
 * Synchronously checks whether the verification table holds the given version
 * for the given key in this database+column-family. Used as a fast
 * cache-freshness check by callers that have a deserialized value cached in
 * a JS-isolate-local map along with the
 * version that produced it.
 *
 * @example
 * ```typescript
 * const fresh = db.verifyVersion(keyBuf, entry.version);
 * if (fresh) return cachedObject;
 * ```
 */
napi_value Database::VerifyVersion(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();

	rocksdb::Slice keySlice;
	if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*dbHandle)->defaultKeyBufferPtr, "Key must be a buffer")) {
		return nullptr;
	}

	napi_valuetype versionType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &versionType));
	if (versionType != napi_number) {
		::napi_throw_type_error(env, nullptr, "Version must be a number");
		return nullptr;
	}

	uint64_t version = 0;
	bool fresh = false;
	if (parseExpectedVersion(env, argv[1], version)) {
		const VtSlotRef slot = vtSlotFor(*dbHandle, DBSettings::getInstance().getVerificationTable(), keySlice);
		if (slot) {
			fresh = VerificationTable::verifyVersion(slot, version);
		}
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, fresh, &result));
	return result;
}

/**
 * Sets the verification-table slot for the given key to the given version,
 * unless the slot is currently lock-tagged. Useful for seeding the table
 * after a full read where the caller already knows the version. Has no
 * effect when the verification table is disabled.
 */
napi_value Database::PopulateVersion(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE_AND_OPEN();

	rocksdb::Slice keySlice;
	if (!rocksdb_js::getSliceFromArg(env, argv[0], keySlice, (*dbHandle)->defaultKeyBufferPtr, "Key must be a buffer")) {
		return nullptr;
	}

	napi_valuetype versionType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &versionType));
	if (versionType != napi_number) {
		::napi_throw_type_error(env, nullptr, "Version must be a number");
		return nullptr;
	}

	uint64_t version = 0;
	if (!parseExpectedVersion(env, argv[1], version)) {
		NAPI_RETURN_UNDEFINED();
	}

	const VtSlotRef slot = vtSlotFor(*dbHandle, DBSettings::getInstance().getVerificationTable(), keySlice);
	if (slot) {
		// Low-level explicit primitive: publish exactly the caller-supplied
		// version. The snapshot-isolation gating lives on the read/getSync
		// populate path (vtPopulateIfSettled); callers of this API assert the
		// version directly.
		VerificationTable::populateVersion(slot, version);
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Sets the default value buffer to be used for fast access. Creating new buffers (especially from C++/NAPI) is
 * *extremely* expensive, and by using a single shared buffer, we can avoid the overhead of buffer creation, and instead
 * copy directly from the database to the shared buffer. So this sets the value buffer that will be used for transferring
 * smaller values to and from JavaScript to C++. Note that we generally still use new buffers for larger values, as the
 * overhead of buffer creation is smaller compared to the cost of the copying of data.
 */
napi_value Database::SetDefaultValueBuffer(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE();

	if (argc == 0) {
		(*dbHandle)->defaultValueBufferPtr = nullptr;
		(*dbHandle)->defaultValueBufferLength = 0;
		NAPI_RETURN_UNDEFINED();
	}

	void* data;
	size_t length;
	NAPI_STATUS_THROWS(::napi_get_buffer_info(env, argv[0], &data, &length));

	(*dbHandle)->defaultValueBufferPtr = (char*)data;
	(*dbHandle)->defaultValueBufferLength = length;

	NAPI_RETURN_UNDEFINED();
}

/**
 * Sets the default key buffer to be used for fast access. Creating new buffers (especially from C++/NAPI) is
 * *extremely* expensive, and by using a single shared buffer, we can avoid the overhead of buffer creation, and instead
 * place keys directly in a shared buffer that can be reused. This sets the key buffer that is used for transferring
 * keys to and from JavaScript to C++.
 */
napi_value Database::SetDefaultKeyBuffer(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE();

	void* data;
	size_t length;
	NAPI_STATUS_THROWS(::napi_get_buffer_info(env, argv[0], &data, &length));

	(*dbHandle)->defaultKeyBufferPtr = (char*)data;
	(*dbHandle)->defaultKeyBufferLength = length;

	NAPI_RETURN_UNDEFINED();
}

/**
 * Sets the shared iterator state buffer. The buffer is a Uint32Array of length 2
 * used by the iterator's `Next()` to write key and value lengths back to
 * JavaScript without expensive NAPI property accesses or object creation.
 */
napi_value Database::SetIteratorState(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE();

	void* data;
	size_t length;
	NAPI_STATUS_THROWS(::napi_get_buffer_info(env, argv[0], &data, &length));

	(*dbHandle)->iteratorStatePtr = (char*)data;
	(*dbHandle)->iteratorStateLength = length;

	NAPI_RETURN_UNDEFINED();
}

/**
 * Gets or creates a buffer that an be shared across worker threads.
 */
napi_value Database::GetUserSharedBuffer(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(3);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();
	std::string keyStr(key + keyStart, keyEnd - keyStart);

	// if we have a callback, add it as a listener
	std::shared_ptr<ListenerCallback> listener;
	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &type));
	if (type != napi_undefined) {
		if (type == napi_function) {
			DEBUG_LOG("Database::GetUserSharedBuffer key start=%u end=%u:", keyStart, keyEnd);
			DEBUG_LOG_KEY_LN(keyStr);
			listener = (*dbHandle)->descriptor->addListener(env, keyStr, argv[2], *dbHandle);
		} else {
			::napi_throw_error(env, nullptr, "Callback must be a function");
			return nullptr;
		}
	}

	return (*dbHandle)->descriptor->getUserSharedBuffer(env, keyStr, *dbHandle, argv[1], std::move(listener));
}

/**
 * Checks if the database has a lock on the given key.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const hasLock = db.hasLock('foo');
 * ```
 */
napi_value Database::HasLock(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_DB_HANDLE_AND_OPEN();

	std::string keyStr(key + keyStart, keyEnd - keyStart);
	bool hasLock = (*dbHandle)->descriptor->lockExistsByKey(keyStr);

	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(
		env,
		hasLock,
		&result
	));
	return result;
}

/**
 * Checks if the RocksDB database is closing or quarantined.
 */
napi_value Database::IsClosing(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE();

	const bool closing = dbHandle != nullptr && *dbHandle && (*dbHandle)->descriptor &&
		(*dbHandle)->descriptor->isClosing();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, closing, &result));
	return result;
}

/**
 * Checks if the RocksDB database is open.
 */
napi_value Database::IsOpen(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE();

	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, (*dbHandle)->opened(), &result));
	return result;
}

/**
 * Lists all transaction logs in the database.
 */
napi_value Database::ListLogs(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_DB_HANDLE_AND_OPEN();
	return (*dbHandle)->descriptor->listTransactionLogStores(env);
}

static constexpr napi_type_tag RECORD_FILTER_TAG = {
	ROCKSDB_JS_RECORD_FILTER_TAG_LOWER,
	ROCKSDB_JS_RECORD_FILTER_TAG_UPPER
};

/**
 * A database is process-global and its compaction threads outlive the env
 * that supplied the filter, while Node unloads a worker's addons when the
 * worker exits. Pinning keeps `removable_after` callable after that.
 */
static bool pinRecordFilterModule(const RecordCompactionRules& rules) {
	struct Pinned final {
		std::mutex mutex;
		std::set<const void*> callbacks;
	};
	const void* callback = reinterpret_cast<const void*>(rules.removableAfter);
	try {
		// Never destroyed: a worker can still open a database while the process
		// runs static destructors (invariant 26).
		static Pinned* pinned = new Pinned();
		std::lock_guard<std::mutex> lock(pinned->mutex);
		// Each pin takes a loader reference, so a function is pinned once, and
		// recorded first so that a pin taken is never one the set forgot.
		auto [entry, inserted] = pinned->callbacks.insert(callback);
		if (inserted && !rocksdb_js::pinModuleContaining(callback)) {
			pinned->callbacks.erase(entry);
			return false;
		}
		return true;
	} catch (const std::exception&) {
		return false;
	}
}

/**
 * Reads `transactionLogPolicies`, the array the TS layer builds from `transactionLogOptions`: one
 * `{ name, clear }` or `{ name, retentionMs?, maxSize?, maxAgeThreshold? }` per log. Every number is
 * range-checked as a double before it is narrowed. Returns false with an exception pending.
 */
static bool readTransactionLogPolicies(
	napi_env env, napi_value options, std::map<std::string, rocksdb_js::TransactionLogPolicyRequest>& policies
) {
	auto fail = [env](const std::string& message) {
		::napi_throw_error(env, nullptr, message.c_str());
		return false;
	};
	napi_valuetype optionsType;
	if (::napi_typeof(env, options, &optionsType) != napi_ok || optionsType != napi_object) {
		return true;
	}
	bool has = false;
	napi_value list;
	napi_value listKey;
	if (::napi_create_string_utf8(env, "transactionLogPolicies", NAPI_AUTO_LENGTH, &listKey) != napi_ok ||
		::napi_has_own_property(env, options, listKey, &has) != napi_ok) {
		return fail("transactionLogOptions could not be read");
	}
	if (!has) {
		return true;
	}
	napi_valuetype listType;
	if (::napi_get_named_property(env, options, "transactionLogPolicies", &list) != napi_ok ||
		::napi_typeof(env, list, &listType) != napi_ok) {
		return fail("transactionLogOptions could not be read");
	}
	if (listType == napi_undefined || listType == napi_null) {
		return true;
	}
	bool isArray = false;
	uint32_t length = 0;
	if (::napi_is_array(env, list, &isArray) != napi_ok || !isArray ||
		::napi_get_array_length(env, list, &length) != napi_ok) {
		return fail("transactionLogOptions must be an object keyed by transaction log name");
	}
	// An own property only: a field left out keeps the log's recorded value, so an inherited one
	// must not count as named.
	auto readNumber = [env](napi_value entry, const char* field, std::optional<double>& result) {
		bool hasField = false;
		napi_value key;
		napi_value value;
		napi_valuetype type;
		if (::napi_create_string_utf8(env, field, NAPI_AUTO_LENGTH, &key) != napi_ok ||
			::napi_has_own_property(env, entry, key, &hasField) != napi_ok) {
			return false;
		}
		if (!hasField) {
			return true;
		}
		if (::napi_get_named_property(env, entry, field, &value) != napi_ok || ::napi_typeof(env, value, &type) != napi_ok) {
			return false;
		}
		if (type == napi_undefined || type == napi_null) {
			return true;
		}
		double number = 0;
		if (type != napi_number || ::napi_get_value_double(env, value, &number) != napi_ok) {
			return false;
		}
		result = number;
		return true;
	};
	for (uint32_t i = 0; i < length; i++) {
		napi_value index;
		napi_value entry;
		napi_valuetype entryType;
		bool ownElement = false;
		// A hole would read through the array's prototype.
		if (::napi_create_string_utf8(env, std::to_string(i).c_str(), NAPI_AUTO_LENGTH, &index) != napi_ok ||
			::napi_has_own_property(env, list, index, &ownElement) != napi_ok || !ownElement ||
			::napi_get_element(env, list, i, &entry) != napi_ok || ::napi_typeof(env, entry, &entryType) != napi_ok ||
			entryType != napi_object) {
			return fail("transactionLogOptions could not be read");
		}
		std::string name;
		bool clear = false;
		bool ownName = false;
		bool ownClear = false;
		napi_value nameKey;
		napi_value clearKey;
		if (::napi_create_string_utf8(env, "name", NAPI_AUTO_LENGTH, &nameKey) != napi_ok ||
			::napi_create_string_utf8(env, "clear", NAPI_AUTO_LENGTH, &clearKey) != napi_ok ||
			::napi_has_own_property(env, entry, nameKey, &ownName) != napi_ok ||
			::napi_has_own_property(env, entry, clearKey, &ownClear) != napi_ok || !ownName ||
			rocksdb_js::getProperty(env, entry, "name", name, /*required=*/true) != napi_ok ||
			(ownClear && rocksdb_js::getProperty(env, entry, "clear", clear) != napi_ok)) {
			return fail("transactionLogOptions could not be read");
		}
		const std::string label = "transactionLogOptions[\"" + name + "\"]";
		if (!rocksdb_js::TransactionLogStore::isDiscoverableName(name)) {
			return fail("transactionLogOptions names \"" + name +
				"\", which is not a transaction log name: it must be a single path component that does not start with \".\"");
		}
		if (policies.count(name)) {
			return fail(label + " is given more than once");
		}
		rocksdb_js::TransactionLogPolicyRequest request;
		request.clear = clear;
		std::optional<double> retention;
		std::optional<double> maxSize;
		std::optional<double> maxAgeThreshold;
		if (!readNumber(entry, "retentionMs", retention) || !readNumber(entry, "maxSize", maxSize) ||
			!readNumber(entry, "maxAgeThreshold", maxAgeThreshold)) {
			return fail(label + ": retention, maxSize and maxAgeThreshold must be numbers");
		}
		if (clear) {
			if (retention || maxSize || maxAgeThreshold) {
				return fail(label + " cannot both clear the policy and set one");
			}
			policies.emplace(name, request);
			continue;
		}
		if (retention) {
			if (!(*retention >= 1.0 && *retention <= static_cast<double>(rocksdb_js::TRANSACTION_LOG_MAX_RETENTION_MS)) ||
				*retention != std::trunc(*retention)) {
				return fail(label + ": retention must be a positive safe integer number of milliseconds");
			}
			request.retentionMs = static_cast<uint64_t>(*retention);
		}
		if (maxSize) {
			if (!(*maxSize >= static_cast<double>(TRANSACTION_LOG_ENTRY_HEADER_SIZE) && *maxSize <= 4294967295.0) ||
				*maxSize != std::trunc(*maxSize)) {
				return fail(label + ": maxSize must be an integer from " + std::to_string(TRANSACTION_LOG_ENTRY_HEADER_SIZE) +
					" to 4294967295 bytes");
			}
			request.maxFileSize = static_cast<uint32_t>(*maxSize);
		}
		if (maxAgeThreshold) {
			if (!(*maxAgeThreshold >= 0.0 && *maxAgeThreshold <= 1.0)) {
				return fail(label + ": maxAgeThreshold must be between 0.0 and 1.0");
			}
			request.maxAgeThreshold = static_cast<float>(*maxAgeThreshold);
		}
		if (!request.retentionMs && !request.maxFileSize && !request.maxAgeThreshold) {
			return fail(label + " must set retention, maxSize or maxAgeThreshold, or be null to clear the log's policy");
		}
		policies.emplace(name, request);
	}
	return true;
}

/**
 * Opens the RocksDB database. This must be called before any data methods are called.
 */
static napi_value openDatabase(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_DB_HANDLE();

	if ((*dbHandle)->opened()) {
		// already open
		NAPI_RETURN_UNDEFINED();
	}
	if ((*dbHandle)->opening) {
		::napi_throw_error(env, nullptr, "Cannot open the database while it is already opening");
		return nullptr;
	}
	if (!throwIfOperationInFlight(env, **dbHandle, "Cannot open the database during one of its own operations")) {
		return nullptr;
	}
	struct OpeningScope {
		DBHandle& handle;
		~OpeningScope() { this->handle.opening = false; }
	} openingScope{ **dbHandle };
	(*dbHandle)->opening = true;

	NAPI_GET_STRING(argv[0], path, "Database path is required");
	const napi_value options = argv[1];

	DBOptions dbHandleOptions;

	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "disableWAL", dbHandleOptions.disableWAL));
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "verificationTable", dbHandleOptions.verificationTable));
	{
		bool hasVerificationTable = false;
		NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "verificationTable", &hasVerificationTable));
		if (hasVerificationTable) {
			napi_value value;
			napi_valuetype valueType;
			NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "verificationTable", &value));
			NAPI_STATUS_THROWS(::napi_typeof(env, value, &valueType));
			dbHandleOptions.verificationTableExplicit = valueType == napi_boolean;
		}
	}

	// compression: a friendly algorithm name (e.g. "lz4", "zstd", "none"). The
	// TypeScript layer normalizes the string|object public option and validates
	// against the supported list before we get here; this is the defensive
	// backstop for a name that isn't recognized or isn't compiled in. When the
	// caller does not specify one, default to LZ4 where the build supports it
	// (otherwise leave RocksDB's own default). The default is not marked
	// explicit, so a plain reopen of an already-open column family does not
	// conflict with its live algorithm (see DBRegistry::OpenDB).
	std::string compressionName;
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "compression", compressionName));
	if (!compressionName.empty()) {
		std::optional<rocksdb::CompressionType> type = compressionTypeFromName(compressionName);
		if (!type || !isCompressionSupported(*type)) {
			std::string errorMsg = "Unsupported compression algorithm: " + compressionName;
			::napi_throw_error(env, nullptr, errorMsg.c_str());
			return nullptr;
		}
		dbHandleOptions.compression = *type;
		dbHandleOptions.compressionExplicit = true;

		// compressionLevel is optional, but a present value must be a valid 32-bit
		// integer. Distinguish "absent" (leave RocksDB's per-algorithm default)
		// from "present but wrong type" (throw) so a malformed level is never
		// silently ignored — the TS layer validates too; this is the backstop.
		bool hasLevel = false;
		NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "compressionLevel", &hasLevel));
		if (hasLevel) {
			napi_value levelValue;
			NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "compressionLevel", &levelValue));
			napi_valuetype levelType;
			NAPI_STATUS_THROWS(::napi_typeof(env, levelValue, &levelType));
			if (levelType != napi_undefined && levelType != napi_null) {
				if (levelType != napi_number) {
					::napi_throw_error(env, nullptr, "compressionLevel must be a number");
					return nullptr;
				}
				double compressionLevel = 0;
				NAPI_STATUS_THROWS(::napi_get_value_double(env, levelValue, &compressionLevel));
				if (std::isnan(compressionLevel) || compressionLevel != std::trunc(compressionLevel) ||
					compressionLevel < -2147483648.0 || compressionLevel > 2147483647.0) {
					::napi_throw_error(env, nullptr, "compressionLevel must be a 32-bit integer");
					return nullptr;
				}
				dbHandleOptions.compressionLevel = static_cast<int>(compressionLevel);
			}
		}
	} else if (isCompressionSupported(rocksdb::kLZ4Compression)) {
		dbHandleOptions.compression = rocksdb::kLZ4Compression;
	}

	NAPI_STATUS_THROWS(rocksdb_js::getProperty(
		env,
		options,
		"compressionForAllColumnFamilies",
		dbHandleOptions.compressionForAllColumnFamilies
	));
	if (dbHandleOptions.compressionForAllColumnFamilies && !dbHandleOptions.compressionExplicit) {
		::napi_throw_error(
			env,
			nullptr,
			"compressionForAllColumnFamilies requires an explicit compression option"
		);
		return nullptr;
	}

	// Repeats the TypeScript layer's checks for a caller of the binding itself,
	// and makes the ones only native code can: the type tag and the struct.
	{
		napi_value filter;
		napi_valuetype filterType;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "compactionFilter", &filter));
		NAPI_STATUS_THROWS(::napi_typeof(env, filter, &filterType));
		if (filterType == napi_object) {
			bool isArray = false;
			NAPI_STATUS_THROWS(::napi_is_array(env, filter, &isArray));
			if (isArray) {
				::napi_throw_type_error(env, nullptr, "compactionFilter must be an object");
				return nullptr;
			}

			const rocksdb_js_record_filter_v1* native = nullptr;
			bool readBlobValues = false;
			napi_value keys;
			uint32_t keyCount = 0;
			// Own keys only: nothing a prototype carries can name a filter.
			NAPI_STATUS_THROWS(::napi_get_all_property_names(
				env,
				filter,
				napi_key_own_only,
				static_cast<napi_key_filter>(napi_key_enumerable | napi_key_skip_symbols),
				napi_key_numbers_to_strings,
				&keys
			));
			NAPI_STATUS_THROWS(::napi_get_array_length(env, keys, &keyCount));
			for (uint32_t i = 0; i < keyCount; ++i) {
				napi_value key;
				napi_value value;
				napi_valuetype type;
				std::string name;
				NAPI_STATUS_THROWS(::napi_get_element(env, keys, i, &key));
				NAPI_STATUS_THROWS(rocksdb_js::getString(env, key, name));
				if (name != "native" && name != "readBlobValues") {
					::napi_throw_type_error(env, nullptr, ("Unknown compactionFilter option \"" + name + "\"").c_str());
					return nullptr;
				}
				NAPI_STATUS_THROWS(::napi_get_property(env, filter, key, &value));
				NAPI_STATUS_THROWS(::napi_typeof(env, value, &type));
				if (type == napi_undefined) {
					continue;
				}
				if (name == "readBlobValues") {
					if (type != napi_boolean) {
						::napi_throw_type_error(env, nullptr, "compactionFilter.readBlobValues must be a boolean");
						return nullptr;
					}
					NAPI_STATUS_THROWS(::napi_get_value_bool(env, value, &readBlobValues));
					continue;
				}

				bool tagged = false;
				void* data = nullptr;
				if (type == napi_external) {
					NAPI_STATUS_THROWS(::napi_check_object_type_tag(env, value, &RECORD_FILTER_TAG, &tagged));
				}
				if (!tagged) {
					::napi_throw_type_error(env, nullptr, "compactionFilter.native must be the record filter external its provider returned");
					return nullptr;
				}
				NAPI_STATUS_THROWS(::napi_get_value_external(env, value, &data));
				native = static_cast<const rocksdb_js_record_filter_v1*>(data);
				if (const char* rejection = recordFilterRejection(native)) {
					::napi_throw_type_error(env, nullptr, (std::string("compactionFilter.native ") + rejection).c_str());
					return nullptr;
				}
			}
			dbHandleOptions.compactionFilter = RecordCompactionRules(native, readBlobValues);
		} else if (filterType != napi_undefined && filterType != napi_null) {
			::napi_throw_type_error(env, nullptr, "compactionFilter must be an object");
			return nullptr;
		}
	}

	// statistics
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "enableStats", dbHandleOptions.enableStats));
	if (dbHandleOptions.enableStats) {
		if (dbHandleOptions.statsLevel < rocksdb::StatsLevel::kDisableAll || dbHandleOptions.statsLevel > rocksdb::StatsLevel::kAll) {
			std::string errorMsg = "Invalid stats level: " + std::to_string(dbHandleOptions.statsLevel);
			::napi_throw_error(env, nullptr, errorMsg.c_str());
			return nullptr;
		}
		NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "statsLevel", dbHandleOptions.statsLevel));
	}

	std::string modeName;
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "mode", modeName));
	if (modeName == "pessimistic") {
		dbHandleOptions.mode = DBMode::Pessimistic;
	}

	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "name", dbHandleOptions.name));
	{
		napi_value list;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "createColumnFamilies", &list));
		napi_valuetype listType;
		NAPI_STATUS_THROWS(::napi_typeof(env, list, &listType));
		if (listType != napi_undefined && listType != napi_null) {
			bool isArray = false;
			NAPI_STATUS_THROWS(::napi_is_array(env, list, &isArray));
			if (!isArray) {
				::napi_throw_type_error(env, nullptr, "createColumnFamilies must be an array of column family names");
				return nullptr;
			}
			uint32_t length = 0;
			NAPI_STATUS_THROWS(::napi_get_array_length(env, list, &length));
			for (uint32_t i = 0; i < length; ++i) {
				napi_value element;
				NAPI_STATUS_THROWS(::napi_get_element(env, list, i, &element));
				napi_valuetype elementType;
				NAPI_STATUS_THROWS(::napi_typeof(env, element, &elementType));
				std::string columnName;
				if (elementType == napi_string) {
					NAPI_STATUS_THROWS(rocksdb_js::getString(env, element, columnName));
				}
				if (columnName.empty()) {
					::napi_throw_type_error(env, nullptr, "createColumnFamilies must be an array of non-empty column family names");
					return nullptr;
				}
				dbHandleOptions.createColumnFamilies.push_back(std::move(columnName));
			}
		}
	}
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "noBlockCache", dbHandleOptions.noBlockCache));
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "readOnly", dbHandleOptions.readOnly));

	bool hasAdviseRandomOnOpen = false;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "adviseRandomOnOpen", &hasAdviseRandomOnOpen));
	if (hasAdviseRandomOnOpen) {
		napi_value adviseRandomOnOpenValue;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "adviseRandomOnOpen", &adviseRandomOnOpenValue));
		napi_valuetype adviseRandomOnOpenType;
		NAPI_STATUS_THROWS(::napi_typeof(env, adviseRandomOnOpenValue, &adviseRandomOnOpenType));
		if (adviseRandomOnOpenType != napi_undefined && adviseRandomOnOpenType != napi_null) {
			if (adviseRandomOnOpenType != napi_boolean) {
				::napi_throw_type_error(env, nullptr, "adviseRandomOnOpen must be a boolean");
				return nullptr;
			}
			bool adviseRandomOnOpen = true;
			NAPI_STATUS_THROWS(::napi_get_value_bool(env, adviseRandomOnOpenValue, &adviseRandomOnOpen));
			dbHandleOptions.adviseRandomOnOpen = adviseRandomOnOpen;
		}
	}

	// secondaryPath: a present, non-empty string switches the open to
	// DB::OpenAsSecondary (see DBOptions::secondaryPath). A present empty
	// string is rejected rather than silently treated as "not secondary".
	bool hasSecondaryPath = false;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "secondaryPath", &hasSecondaryPath));
	if (hasSecondaryPath) {
		napi_value secondaryPathValue;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "secondaryPath", &secondaryPathValue));
		napi_valuetype secondaryPathType;
		NAPI_STATUS_THROWS(::napi_typeof(env, secondaryPathValue, &secondaryPathType));
		if (secondaryPathType != napi_undefined && secondaryPathType != napi_null) {
			if (secondaryPathType != napi_string) {
				::napi_throw_error(env, nullptr, "secondaryPath must be a string");
				return nullptr;
			}
			NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "secondaryPath", dbHandleOptions.secondaryPath));
			if (dbHandleOptions.secondaryPath.empty()) {
				::napi_throw_error(env, nullptr, "secondaryPath must not be empty");
				return nullptr;
			}
			// Resolve once, here: the workspace is part of the registry key and
			// is what the in-process exclusivity scan, the nesting check and the
			// advisory lock file all key on, so two spellings of one directory
			// (relative vs absolute, a `..` hop, a symlinked parent) must not
			// read as two workspaces. The JS-side `db.secondaryPath` getter
			// still reports what the caller passed.
			dbHandleOptions.secondaryPath =
				rocksdb_js::resolveIdentityPath(dbHandleOptions.secondaryPath).string();
		}
	}
	if (!dbHandleOptions.secondaryPath.empty()) {
		// A secondary is read-only by construction. An explicit readOnly: false
		// is a contradiction to reject, not to silently override; absent or
		// true both normalize to true.
		if (!dbHandleOptions.readOnly) {
			bool hasReadOnly = false;
			NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "readOnly", &hasReadOnly));
			if (hasReadOnly) {
				napi_value readOnlyValue;
				NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "readOnly", &readOnlyValue));
				napi_valuetype readOnlyType;
				NAPI_STATUS_THROWS(::napi_typeof(env, readOnlyValue, &readOnlyType));
				if (readOnlyType == napi_boolean) {
					::napi_throw_error(env, nullptr, "A secondary open is read-only; secondaryPath cannot be combined with readOnly: false");
					return nullptr;
				}
			}
			dbHandleOptions.readOnly = true;
		}
	}

	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "parallelismThreads", dbHandleOptions.parallelismThreads));
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "writeBufferSize", dbHandleOptions.writeBufferSize));
	// Parse as double and validate BEFORE narrowing: napi_get_value_int32
	// truncates (-1.5 -> -1) and wraps modulo 2^32 (4294967295 -> -1), which
	// would silently turn invalid values into "unlimited".
	double maxOpenFilesValue = static_cast<double>(dbHandleOptions.maxOpenFiles);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "maxOpenFiles", maxOpenFilesValue));
	if (std::isnan(maxOpenFilesValue) || maxOpenFilesValue != std::trunc(maxOpenFilesValue) ||
		maxOpenFilesValue < -1.0 || maxOpenFilesValue > 2147483647.0) {
		::napi_throw_error(env, nullptr, "maxOpenFiles must be -1 (unlimited), 0 (auto), or a positive 32-bit integer");
		return nullptr;
	}
	dbHandleOptions.maxOpenFiles = static_cast<int32_t>(maxOpenFilesValue);
	if (!dbHandleOptions.secondaryPath.empty()) {
		// A secondary must hold every table/blob file open (max_open_files = -1)
		// — the held fds are what make the primary's deletions safe, so a
		// bounded table cache would reintroduce the missing-file race this mode
		// exists to avoid. Reject an explicit conflicting request rather than
		// silently ignore it; absent (or an explicit -1) opens unbounded.
		if (dbHandleOptions.maxOpenFiles != -1) {
			bool hasMaxOpenFiles = false;
			NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "maxOpenFiles", &hasMaxOpenFiles));
			if (hasMaxOpenFiles) {
				napi_value maxOpenFilesProp;
				NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "maxOpenFiles", &maxOpenFilesProp));
				napi_valuetype maxOpenFilesType;
				NAPI_STATUS_THROWS(::napi_typeof(env, maxOpenFilesProp, &maxOpenFilesType));
				if (maxOpenFilesType == napi_number) {
					::napi_throw_error(env, nullptr, "A secondary open requires maxOpenFiles: -1 (every table file is held open so the primary can safely delete files); omit the option or pass -1");
					return nullptr;
				}
			}
			dbHandleOptions.maxOpenFiles = -1;
		}
	}

	// Parse maxLogFileSize as a double and validate BEFORE narrowing to
	// uint64_t: getValue(uint64_t&) casts a negative int64 to a huge unsigned
	// value (-1 -> UINT64_MAX = effectively unbounded, defeating the bound) and
	// silently truncates fractionals. Absent leaves the struct's 16MB default
	// (non-explicit, so a plain reopen inherits the live value); 0 is allowed
	// (RocksDB's "single unbounded file" mode, explicitly opted in).
	bool hasMaxLogFileSize = false;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "maxLogFileSize", &hasMaxLogFileSize));
	double maxLogFileSizeValue = static_cast<double>(dbHandleOptions.maxLogFileSize);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "maxLogFileSize", maxLogFileSizeValue));
	if (std::isnan(maxLogFileSizeValue) || maxLogFileSizeValue != std::trunc(maxLogFileSizeValue) ||
		maxLogFileSizeValue < 0.0 || maxLogFileSizeValue > 9007199254740991.0) {
		::napi_throw_error(env, nullptr, "maxLogFileSize must be a non-negative integer no greater than Number.MAX_SAFE_INTEGER");
		return nullptr;
	}
	dbHandleOptions.maxLogFileSize = static_cast<uint64_t>(maxLogFileSizeValue);
	// A present null/undefined is not an explicit request (getProperty leaves the
	// default in that case), so only mark explicit when the value actually parsed
	// as a number.
	if (hasMaxLogFileSize) {
		napi_value maxLogFileSizeProp;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "maxLogFileSize", &maxLogFileSizeProp));
		napi_valuetype maxLogFileSizeType;
		NAPI_STATUS_THROWS(::napi_typeof(env, maxLogFileSizeProp, &maxLogFileSizeType));
		dbHandleOptions.maxLogFileSizeExplicit = maxLogFileSizeType == napi_number;
	}

	// infoLogLevel is optional; leaving it unset (std::nullopt) keeps RocksDB's
	// own info_log_level (see DBOptions::infoLogLevel). Parse a present value
	// wide and validate BEFORE narrowing to uint8_t: a raw narrow would wrap an
	// out-of-range value into a valid-looking level (e.g. 256 -> 0 = DEBUG) and
	// truncate fractionals. Must be an integer within the InfoLogLevel enum
	// range [DEBUG_LEVEL(0), HEADER_LEVEL(5)].
	bool hasInfoLogLevel = false;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, options, "infoLogLevel", &hasInfoLogLevel));
	if (hasInfoLogLevel) {
		napi_value infoLogLevelValue;
		NAPI_STATUS_THROWS(::napi_get_named_property(env, options, "infoLogLevel", &infoLogLevelValue));
		napi_valuetype infoLogLevelType;
		NAPI_STATUS_THROWS(::napi_typeof(env, infoLogLevelValue, &infoLogLevelType));
		if (infoLogLevelType != napi_undefined && infoLogLevelType != napi_null) {
			if (infoLogLevelType != napi_number) {
				::napi_throw_error(env, nullptr, "infoLogLevel must be a number");
				return nullptr;
			}
			double infoLogLevel = 0;
			NAPI_STATUS_THROWS(::napi_get_value_double(env, infoLogLevelValue, &infoLogLevel));
			if (std::isnan(infoLogLevel) || infoLogLevel != std::trunc(infoLogLevel) ||
				infoLogLevel < static_cast<double>(rocksdb::InfoLogLevel::DEBUG_LEVEL) ||
				infoLogLevel > static_cast<double>(rocksdb::InfoLogLevel::HEADER_LEVEL)) {
				::napi_throw_error(env, nullptr, "infoLogLevel must be an integer between 0 (debug) and 5 (header)");
				return nullptr;
			}
			dbHandleOptions.infoLogLevel = static_cast<uint8_t>(infoLogLevel);
		}
	}
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "maxWriteBufferNumber", dbHandleOptions.maxWriteBufferNumber));
	double dbWriteBufferSizeValue = static_cast<double>(dbHandleOptions.dbWriteBufferSize);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "dbWriteBufferSize", dbWriteBufferSizeValue));
	const double maxSafeSizeValue = std::min(
		9007199254740991.0,
		static_cast<double>(std::numeric_limits<size_t>::max())
	);
	if (!std::isfinite(dbWriteBufferSizeValue) || dbWriteBufferSizeValue != std::trunc(dbWriteBufferSizeValue) ||
		dbWriteBufferSizeValue < 0.0 || dbWriteBufferSizeValue > maxSafeSizeValue) {
		::napi_throw_error(env, nullptr, "dbWriteBufferSize must be a non-negative safe integer");
		return nullptr;
	}
	dbHandleOptions.dbWriteBufferSize = static_cast<uint64_t>(dbWriteBufferSizeValue);
	double arenaBlockSizeValue = static_cast<double>(dbHandleOptions.arenaBlockSize);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "arenaBlockSize", arenaBlockSizeValue));
	if (!std::isfinite(arenaBlockSizeValue) || arenaBlockSizeValue != std::trunc(arenaBlockSizeValue) ||
		arenaBlockSizeValue < 0.0 || arenaBlockSizeValue > maxSafeSizeValue) {
		::napi_throw_error(env, nullptr, "arenaBlockSize must be a non-negative safe integer");
		return nullptr;
	}
	dbHandleOptions.arenaBlockSize = static_cast<uint64_t>(arenaBlockSizeValue);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "bloomFilterBitsPerKey", dbHandleOptions.bloomFilterBitsPerKey));
	if (dbHandleOptions.bloomFilterBitsPerKey != 0.0 &&
		!(dbHandleOptions.bloomFilterBitsPerKey >= 1.0 && dbHandleOptions.bloomFilterBitsPerKey <= 100.0)) {
		::napi_throw_error(env, nullptr, "bloomFilterBitsPerKey must be 0 (no filter) or a number from 1 to 100");
		return nullptr;
	}
	std::optional<double> minBlobSizeValue;
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "minBlobSize", minBlobSizeValue));
	if (minBlobSizeValue) {
		if (!std::isfinite(*minBlobSizeValue) || *minBlobSizeValue != std::trunc(*minBlobSizeValue) ||
			*minBlobSizeValue < 0.0 || *minBlobSizeValue > 9007199254740991.0) {
			::napi_throw_error(env, nullptr, "minBlobSize must be a non-negative safe integer");
			return nullptr;
		}
		dbHandleOptions.minBlobSize = static_cast<uint64_t>(*minBlobSizeValue);
	}
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "maxWriteBufferSizeToMaintain", dbHandleOptions.maxWriteBufferSizeToMaintain));
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "transactionLogMaxAgeThreshold", dbHandleOptions.transactionLogMaxAgeThreshold));
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "transactionLogMaxSize", dbHandleOptions.transactionLogMaxSize));
	// Read as a double and checked before narrowing: a 32-bit read wraps at 49.7 days and turns NaN
	// into 0, which is "off". A fraction of a millisecond is dropped.
	double transactionLogRetentionValue = static_cast<double>(dbHandleOptions.transactionLogRetentionMs);
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "transactionLogRetentionMs", transactionLogRetentionValue));
	if (!(transactionLogRetentionValue >= 0.0 &&
			transactionLogRetentionValue <= static_cast<double>(TRANSACTION_LOG_MAX_RETENTION_MS))) {
		::napi_throw_error(env, nullptr,
			"transactionLogRetention must be a non-negative number of milliseconds no greater than Number.MAX_SAFE_INTEGER");
		return nullptr;
	}
	dbHandleOptions.transactionLogRetentionMs = static_cast<uint64_t>(transactionLogRetentionValue);
	if (!readTransactionLogPolicies(env, options, dbHandleOptions.transactionLogPolicies)) {
		return nullptr;
	}

	std::string transactionLogsPath = (std::filesystem::path(path) / "transaction_logs").string();
	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "transactionLogsPath", transactionLogsPath));
	dbHandleOptions.transactionLogsDisplayPath = transactionLogsPath;
	// Capture a custom path at the same open boundary as the database identity.
	// Re-resolving its relative/symlinked spelling later could split a commit's
	// RocksDB data from its transaction-log entry after chdir() or a symlink
	// repoint. Empty still disables transaction-log discovery.
	dbHandleOptions.transactionLogsPath = transactionLogsPath.empty()
		? std::string()
		: rocksdb_js::resolveIdentityPath(transactionLogsPath).string();

	NAPI_STATUS_THROWS(rocksdb_js::getProperty(env, options, "timestampFloorLog", dbHandleOptions.timestampFloorLog));
	// An undiscoverable log is absent to every later seed, and the absent-log
	// guard would then refuse its first use forever.
	if (!dbHandleOptions.timestampFloorLog.empty() &&
		!rocksdb_js::TransactionLogStore::isDiscoverableName(dbHandleOptions.timestampFloorLog)) {
		std::string errorMsg = "timestampFloorLog \"" + dbHandleOptions.timestampFloorLog +
			"\" must be a single path component that does not start with \".\"";
		::napi_throw_error(env, nullptr, errorMsg.c_str());
		return nullptr;
	}

	if (dbHandleOptions.transactionLogMaxAgeThreshold < 0.0f || dbHandleOptions.transactionLogMaxAgeThreshold > 1.0f) {
		::napi_throw_error(env, nullptr, "transactionLogMaxAgeThreshold must be between 0.0 and 1.0");
		return nullptr;
	}

	// A reader's mapping has a fixed capacity, so an unbounded segment cannot be read.
	// Reject the former "unlimited" value rather than silently start rotating and purging.
	if (dbHandleOptions.transactionLogMaxSize == 0) {
		::napi_throw_error(env, nullptr,
			"transactionLogMaxSize must be greater than 0; omit it to use the default (0 no longer means unlimited)");
		return nullptr;
	}

	if (dbHandleOptions.transactionLogMaxSize < TRANSACTION_LOG_ENTRY_HEADER_SIZE) {
		std::string errorMsg = "transactionLogMaxSize must be greater than " + std::to_string(TRANSACTION_LOG_ENTRY_HEADER_SIZE) + " bytes";
		::napi_throw_error(env, nullptr, errorMsg.c_str());
		return nullptr;
	}
	for (auto& [logName, request] : dbHandleOptions.transactionLogPolicies) {
		request.databasePolicy = TransactionLogPolicy{
			dbHandleOptions.transactionLogRetentionMs,
			dbHandleOptions.transactionLogMaxSize,
			dbHandleOptions.transactionLogMaxAgeThreshold,
		};
	}

	// After every option is validated, so an open refused for its options pins
	// nothing. A read-only or secondary open never compacts.
	if (dbHandleOptions.compactionFilter && !dbHandleOptions.compactionFilter->empty() && !dbHandleOptions.readOnly &&
		!pinRecordFilterModule(*dbHandleOptions.compactionFilter)) {
		::napi_throw_error(env, nullptr, "Could not keep the module that provides compactionFilter.native loaded");
		return nullptr;
	}

	try {
		if (dbHandleOptions.verificationTable) {
			// Writers record a write intent only in a table that already exists; one created later by a
			// read would let that read publish a version a write staged before it never invalidates.
			DBSettings::getInstance().getVerificationTable();
		}
		(*dbHandle)->open(path, dbHandleOptions);
	} catch (const rocksdb_js::DBException& e) {
		DEBUG_LOG("%p Database::Open Error: %s\n", dbHandle->get(), e.what());
		::napi_throw_error(env, e.code(), e.what());
		return nullptr;
	} catch (const std::exception& e) {
		DEBUG_LOG("%p Database::Open Error: %s\n", dbHandle->get(), e.what());
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}

	NAPI_RETURN_UNDEFINED();
}

napi_value Database::Open(napi_env env, napi_callback_info info) {
	// Parsing the options allocates; an exception must not cross the N-API boundary.
	try {
		return openDatabase(env, info);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	} catch (...) {
		::napi_throw_error(env, nullptr, "Database open failed with an unknown native error");
		return nullptr;
	}
}

/**
 * Purges transaction logs.
 */
napi_value Database::PurgeLogs(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_DB_HANDLE_AND_OPEN();
	THROW_IF_READONLY((*dbHandle)->descriptor, "Purge logs failed: ");

	// Options and results are converted outside the guard: a getter or setter
	// that closes this database would otherwise wait on its own guard.
	TransactionLogStoreRegistry::PurgeOptions options;
	NAPI_STATUS_THROWS(TransactionLogStoreRegistry::ReadPurgeOptions(env, argv[0], options));
	std::vector<TransactionLogStoreRegistry::PurgedLogFile> removed;
	{
		// Counted so finishClose() waits for an admitted purge before its flush
		// notifies the stores this purge may be destroying.
		ACQUIRE_OPERATIONS_LOCK();
		options.suppressAge = (*dbHandle)->transactionLogRetentionOff;
		removed = (*dbHandle)->descriptor->purgeTransactionLogs(options);
	}
	return TransactionLogStoreRegistry::PurgedLogFilesToJS(env, removed, options.includeEntryCounts);
}

/**
 * Puts a key-value pair into the RocksDB database.
 */
napi_value Database::PutSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(3);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	NAPI_GET_BUFFER(argv[1], value, nullptr);
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();
	// THROW_IF_READONLY((*dbHandle)->descriptor, "Put failed: ");

	rocksdb::Status status;

	napi_valuetype txnIdType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &txnIdType));

	rocksdb::Slice keySlice(key + keyStart, keyEnd - keyStart);
	rocksdb::Slice valueSlice(value + valueStart, valueEnd - valueStart);

	DEBUG_LOG("%p Database::PutSync key:", dbHandle->get());
	DEBUG_LOG_KEY_LN(keySlice);

	DEBUG_LOG("%p Database::PutSync value:", dbHandle->get());
	DEBUG_LOG_KEY_LN(valueSlice);

	if (txnIdType == napi_number) {
		uint64_t txnId;
		if (!rocksdb_js::readTransactionId(env, argv[2], txnId)) {
			return nullptr;
		}

		auto txnHandle = getOwnedTransaction(env, *(*dbHandle)->descriptor, txnId, "Put failed");
		if (!txnHandle) {
			return nullptr;
		}
		if (txnHandle->writesAbandoned.load(std::memory_order_relaxed)) {
			NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned; the transaction is read-only");
		}
		status = txnHandle->putSync(
			keySlice,
			valueSlice,
			*dbHandle
		);
	} else {
		// Lock the VT slot before the write and settle it after, so
		// readers see a lock (not a stale version) during the write window.
		// This mirrors the transactional path (putSync → lockVTSlot → commit →
		// releaseWriteIntent). Without pre-locking, a reader that observes the
		// old VT version just before the write and populates it just after the
		// write completes (but before any settle) could publish a stale value.
		VerificationTable* vt = (*dbHandle)->enableVerificationTable
			? DBSettings::getInstance().getVerificationTableRaw()
			: nullptr;
		std::atomic<uint64_t>* vtSlot = nullptr;
		LockTracker* vtTracker = nullptr;
		if (vt) {
			// Per-open epoch, not the descriptor pointer (reused across reopen).
			uint64_t dbId = (*dbHandle)->descriptor->vtEpoch;
			uint32_t cfId = (*dbHandle)->getColumnFamilyHandle()->GetID();
			vtSlot = vt->slotFor(dbId, cfId, keySlice);
			vtTracker = vt->lockSlotForWrite(vtSlot, dbId);
		}
		rocksdb::WriteOptions writeOptions;
		writeOptions.disableWAL = (*dbHandle)->disableWAL;
		writeOptions.ignore_missing_column_families = true;
		if (!(*dbHandle)->columnDescriptor->droppable ||
			!(*dbHandle)->columnDescriptor->lifetime.isRetired()) {
			status = (*dbHandle)->descriptor->db->Put(
				writeOptions,
				(*dbHandle)->getColumnFamilyHandle(),
				keySlice,
				valueSlice
			);
		}
		if (vt && vtSlot) {
			vt->releaseWriteIntent(vtSlot, vtTracker);
		}
	}

	if (!status.ok()) {
		napi_value error = nullptr;
		rocksdb_js::createRocksDBError(env, status, "Put failed", error);
		if (error != nullptr) {
			::napi_throw(env, error);
		}
		return nullptr;
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Removes a key from the RocksDB database.
 */
napi_value Database::RemoveSync(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_DB_HANDLE_AND_OPEN();
	ACQUIRE_OPERATIONS_LOCK();
	// THROW_IF_READONLY((*dbHandle)->descriptor, "Remove failed: ");

	rocksdb::Status status;

	napi_valuetype txnIdType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &txnIdType));

	rocksdb::Slice keySlice(key + keyStart, keyEnd - keyStart);

	if (txnIdType == napi_number) {
		uint64_t txnId;
		if (!rocksdb_js::readTransactionId(env, argv[1], txnId)) {
			return nullptr;
		}

		auto txnHandle = getOwnedTransaction(env, *(*dbHandle)->descriptor, txnId, "Remove sync failed");
		if (!txnHandle) {
			return nullptr;
		}
		if (txnHandle->writesAbandoned.load(std::memory_order_relaxed)) {
			NAPI_THROW_JS_ERROR("ERR_WRITES_ABANDONED", "Transaction writes were abandoned; the transaction is read-only");
		}
		status = txnHandle->removeSync(keySlice, *dbHandle);
	} else {
		// Same lock-before-write, settle-after pattern as PutSync above.
		VerificationTable* vt = (*dbHandle)->enableVerificationTable
			? DBSettings::getInstance().getVerificationTableRaw()
			: nullptr;
		std::atomic<uint64_t>* vtSlot = nullptr;
		LockTracker* vtTracker = nullptr;
		if (vt) {
			// Per-open epoch, not the descriptor pointer (reused across reopen).
			uint64_t dbId = (*dbHandle)->descriptor->vtEpoch;
			uint32_t cfId = (*dbHandle)->getColumnFamilyHandle()->GetID();
			vtSlot = vt->slotFor(dbId, cfId, keySlice);
			vtTracker = vt->lockSlotForWrite(vtSlot, dbId);
		}
		rocksdb::WriteOptions writeOptions;
		writeOptions.disableWAL = (*dbHandle)->disableWAL;
		writeOptions.ignore_missing_column_families = true;
		if (!(*dbHandle)->columnDescriptor->droppable ||
			!(*dbHandle)->columnDescriptor->lifetime.isRetired()) {
			status = (*dbHandle)->descriptor->db->Delete(
				writeOptions,
				(*dbHandle)->getColumnFamilyHandle(),
				keySlice
			);
		}
		if (vt && vtSlot) {
			vt->releaseWriteIntent(vtSlot, vtTracker);
		}
	}

	if (!status.ok()) {
		napi_value error = nullptr;
		rocksdb_js::createRocksDBError(env, status, "Remove failed", error);
		if (error != nullptr) {
			::napi_throw(env, error);
		}
		return nullptr;
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Tries to acquire a lock on the given key. If a callback is specified, queues
 * the callback to be called when the lock is released.
 *
 * @param key - The key to lock.
 * @param callback - The callback to call when the lock is released.
 *
 * @returns `true` if the lock was acquired, `false` otherwise.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const lockSuccess = db.tryLock('foo', () => {
 *   console.log('lock was released');
 * });
 * ```
 */
napi_value Database::TryLock(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_DB_HANDLE_AND_OPEN();

	napi_value result;
	std::string keyStr(key + keyStart, keyEnd - keyStart);
	bool isNewLock = false;

	(*dbHandle)->descriptor->lockEnqueueCallback(
		env,       // env
		keyStr,    // key
		argv[1],   // callback
		*dbHandle, // owner
		true,      // skipEnqueueIfExists
		nullptr,   // deferred
		&isNewLock // [out] isNewLock
	);

	NAPI_STATUS_THROWS(::napi_get_boolean(env, isNewLock, &result));
	return result;
}

/**
 * Releases a lock on the given key. If a callback was specified when the lock
 * was acquired, calls the callback.
 *
 * @param key - The key to unlock.
 *
 * @returns `true` if the lock was released, `false` otherwise.
 *
 * @example
 * ```typescript
 * const db = new NativeDatabase();
 * const lockSuccess = db.tryLock('foo', () => {
 *   console.log('lock was released');
 * });
 * db.unlock('foo'); // calls the callback, returns `true`
 * db.unlock('foo'); // returns `false` because the lock was already released
 * ```
 */
napi_value Database::Unlock(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");
	UNWRAP_DB_HANDLE_AND_OPEN();

	napi_value result;
	std::string keyStr(key + keyStart, keyEnd - keyStart);
	bool unlocked = (*dbHandle)->descriptor->lockReleaseByKey(keyStr);
	NAPI_STATUS_THROWS(::napi_get_boolean(env, unlocked, &result));
	return result;
}

/**
 * Get or create a transaction log.
 */
napi_value Database::UseLog(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	NAPI_GET_STRING(argv[0], name, "Name is required");
	UNWRAP_DB_HANDLE_AND_OPEN();

	return (*dbHandle)->useLog(env, jsThis, name);
}

/**
 * Mutually exclusive execution of a function across threads for a given key.
 */
napi_value Database::WithLock(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_BUFFER(argv[0], key, "Key is required");

	// Create a promise first, then check if database is open
	napi_deferred deferred;
	napi_value promise;
	NAPI_STATUS_THROWS(::napi_create_promise(env, &deferred, &promise));

	// Check if database is open
	std::shared_ptr<DBHandle>* dbHandle = nullptr;
	NAPI_STATUS_THROWS(::napi_unwrap(env, jsThis, reinterpret_cast<void**>(&dbHandle)));
	if (dbHandle == nullptr || !(*dbHandle)->opened()) {
		napi_value error;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, "Database not open", NAPI_AUTO_LENGTH, &error));
		NAPI_STATUS_THROWS(::napi_reject_deferred(env, deferred, error));
		return promise;
	}

	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &type));
	if (type != napi_function) {
		napi_value error;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, "Callback must be a function", NAPI_AUTO_LENGTH, &error));
		NAPI_STATUS_THROWS(::napi_reject_deferred(env, deferred, error));
		return promise;
	}

	std::string keyStr(key + keyStart, keyEnd - keyStart);
	(*dbHandle)->descriptor->lockCall(env, keyStr, argv[1], deferred, *dbHandle);

	return promise;
}

/**
 * Initializes the `NativeDatabase` JavaScript class.
 */
void Database::Init(napi_env env, napi_value exports) {
	napi_property_descriptor properties[] = {
		{ "addListener", nullptr, AddListener, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "backup", nullptr, guardAsyncEntry<Backup>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "backupStream", nullptr, guardAsyncEntry<BackupStream>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "catchUpWithPrimary", nullptr, guardAsyncEntry<CatchUpWithPrimary>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "catchUpWithPrimarySync", nullptr, CatchUpWithPrimarySync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "clear", nullptr, guardAsyncEntry<Clear>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "clearSync", nullptr, ClearSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "close", nullptr, Close, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "closing", nullptr, nullptr, IsClosing, nullptr, nullptr, napi_default, nullptr },
		{ "columns", nullptr, nullptr, Columns, nullptr, nullptr, napi_default, nullptr },
		{ "compact", nullptr, guardAsyncEntry<Compact>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "compactSync", nullptr, CompactSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "createCheckpoint", nullptr, guardAsyncEntry<CreateCheckpoint>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "destroy", nullptr, Destroy, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "drop", nullptr, Drop, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "dropSync", nullptr, DropSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "estimateCount", nullptr, EstimateCount, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "flush", nullptr, guardAsyncEntry<Flush>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "flushSync", nullptr, FlushSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "syncWal", nullptr, guardAsyncEntry<SyncWal>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "syncWalSync", nullptr, SyncWalSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "get", nullptr, guardAsyncEntry<Get>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getCompression", nullptr, GetCompression, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getOpenSettingsForTesting", nullptr, GetOpenSettingsForTesting, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getLastError", nullptr, GetLastError, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setLastError", nullptr, SetLastError, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getCount", nullptr, GetCount, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getDBIntProperty", nullptr, GetDBIntProperty, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getDBProperty", nullptr, GetDBProperty, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getLogOptions", nullptr, GetLogOptions, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getMany", nullptr, guardAsyncEntry<GetMany>, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getManySync", nullptr, GetManySync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getMonotonicTimestamp", nullptr, GetMonotonicTimestamp, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getOldestSnapshotTimestamp", nullptr, GetOldestSnapshotTimestamp, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getStat", nullptr, GetStat, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getStats", nullptr, GetStats, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getSync", nullptr, GetSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getUserSharedBuffer", nullptr, GetUserSharedBuffer, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "hasLock", nullptr, HasLock, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "identityPath", nullptr, nullptr, IdentityPath, nullptr, nullptr, napi_default, nullptr },
		{ "listeners", nullptr, Listeners, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "listLogs", nullptr, ListLogs, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "notify", nullptr, Notify, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "open", nullptr, Open, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "opened", nullptr, nullptr, IsOpen, nullptr, nullptr, napi_default, nullptr },
		{ "populateVersion", nullptr, PopulateVersion, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "purgeLogs", nullptr, PurgeLogs, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "putSync", nullptr, PutSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "removeListener", nullptr, RemoveListener, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "removeSync", nullptr, RemoveSync, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "resume", nullptr, Resume, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setCompression", nullptr, SetCompression, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setDefaultValueBuffer", nullptr, SetDefaultValueBuffer, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setDefaultKeyBuffer", nullptr, SetDefaultKeyBuffer, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setIteratorState", nullptr, SetIteratorState, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "tryLock", nullptr, TryLock, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "unlock", nullptr, Unlock, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "useLog", nullptr, UseLog, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "verifyVersion", nullptr, VerifyVersion, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "withLock", nullptr, WithLock, nullptr, nullptr, nullptr, napi_default, nullptr }
	};

	auto className = "Database";
	constexpr size_t len = sizeof("Database") - 1;

	napi_ref exportsRef;
	NAPI_STATUS_THROWS_VOID(::napi_create_reference(env, exports, 1, &exportsRef));

	napi_value ctor;
	NAPI_STATUS_THROWS_VOID(::napi_define_class(
		env,
		className,                           // className
		len,                                 // length of class name
		Database::Constructor,               // constructor
		reinterpret_cast<void*>(exportsRef), // constructor arg
		sizeof(properties) / sizeof(napi_property_descriptor), // number of properties
		properties,                          // properties array
		&ctor                                // [out] constructor
	));

	NAPI_STATUS_THROWS_VOID(::napi_set_named_property(env, exports, className, ctor));
}

} // namespace rocksdb_js
