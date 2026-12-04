#include "napi/binding.h"
#include "core/assert.h"
#include "rocksdb/utilities/optimistic_transaction_db.h"
#include "database/backup.h"
#include "database/database.h"
#include "database/db_stats.h"
#include "iterator/db_iterator.h"
#include "iterator/db_iterator_handle.h"
#include "database/db_registry.h"
#include "database/db_settings.h"
#include "napi/background_error.h"
#include "napi/global_events.h"
#include "napi/macros.h"
#include "rocksdb/db.h"
#include "rocksdb/statistics.h"
#include "transaction/transaction.h"
#include "transaction_log/transaction_log.h"
#include "transaction_log/transaction_log_file.h"
#include "transaction_log/transaction_log_store_registry.h"
#include "transaction_log/transaction_log_validation_napi.h"
#include "core/platform.h"
#include "core/file_lock.h"
#include "core/compression.h"
#include "core/test_seam.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>

namespace rocksdb_js {

#define EXPORT_CONSTANT(dest, constant) \
	napi_value constant##Value; \
	NAPI_STATUS_THROWS(::napi_create_uint32(env, constant, &constant##Value)); \
	NAPI_STATUS_THROWS(::napi_set_named_property(env, dest, #constant, constant##Value));

#define EXPORT_STATS_LEVEL(dest, key, value) \
	napi_value key##Value; \
	NAPI_STATUS_THROWS(::napi_create_uint32(env, value, &key##Value)); \
	NAPI_STATUS_THROWS(::napi_set_named_property(env, dest, #key, key##Value));

/**
 * Shutdown function to ensure that we write in-memory data from all databases.
 */
napi_value Shutdown(napi_env env, napi_callback_info info) {
	// A refusal is not a failed shutdown: it releases nothing, listeners included.
	try {
		DBRegistry::RefuseShutdownOnThisThread();
	} catch (const std::exception& exception) {
		::napi_throw_error(env, nullptr, exception.what());
		return nullptr;
	}
	auto& stats = DBStats::getInstance();
	const uint64_t watchdogShutdownGeneration = stats.beginWriteBufferManagerWatchdogShutdown();
	std::string error;
	try {
		DBRegistry::Shutdown();
	} catch (const std::exception& exception) {
		error = exception.what();
	} catch (...) {
		error = "Unknown native database shutdown failure";
	}
	// Release global listener threadsafe functions on every path, including a
	// failed shutdown -- otherwise they outlive this N-API environment. After
	// DBRegistry::Shutdown() so a quarantining close can still deliver
	// `database:closeFailed` to its listeners.
	GlobalEvents::Shutdown();
	if (const int delayMs = consumeWriteBufferManagerJoinDelayForTesting(); delayMs > 0) {
		std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
	}
	// Joined before the throw below: a failed shutdown must still not leave the
	// watchdog thread running.
	stats.joinWriteBufferManagerWatchdog(true, watchdogShutdownGeneration);
	if (!error.empty()) {
		::napi_throw_error(env, nullptr, error.c_str());
		return nullptr;
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_undefined(env, &result));
	return result;
}

// Nothing can catch an error where teardown runs.
template <typename Step>
static void runCleanupStep(const char* name, Step&& step) noexcept {
	try {
		step();
	} catch (const std::exception& error) {
		::fprintf(stderr, "rocksdb-js %s cleanup failed: %s\n", name, error.what());
	} catch (...) {
		::fprintf(stderr, "rocksdb-js %s cleanup failed: unknown native error\n", name);
	}
}

/**
 * Set when the main thread's exit shutdown starts. On Node's `process.exit()`
 * the main env's cleanup hook never runs, so `moduleRefCount` cannot reach zero,
 * and each worker hook repeats the shutdown for what that worker left behind.
 */
static std::atomic<bool> mainThreadExited{ false };

/**
 * The main thread's `exit` listener (`load-binding.ts`), on every exit that
 * emits `exit`. Node skips the main env's cleanup hook on `process.exit()`, so
 * this is that path's terminal owner (AGENTS.md invariant 26). Other envs can
 * still be running, so it releases only quarantined entries: one another thread
 * is still closing belongs to that closer.
 *
 * Returns false if data may be left unflushed, so the listener can fail the
 * exit code: under Bun no worker hook runs afterwards to finish it. A failed
 * `Shutdown()` alone does not count, since teardown's final flush may recover it.
 */
napi_value ShutdownOnExit(napi_env env, napi_callback_info info) {
	bool flushed = true;
	if (DBSettings::getInstance().getShutdownOnExit()) {
		mainThreadExited.store(true, std::memory_order_release);
		auto& stats = DBStats::getInstance();
		const uint64_t watchdogShutdownGeneration = stats.beginWriteBufferManagerWatchdogShutdown();
		runCleanupStep("open fence", []() { DBRegistry::FenceOpensForExit(); });
		runCleanupStep("database registry", []() { DBRegistry::Shutdown(true); });
		flushed = false;
		runCleanupStep("database registry teardown", [&]() { flushed = DBRegistry::Teardown(true); });
		runCleanupStep("global events", []() { GlobalEvents::Shutdown(); });
		runCleanupStep("write buffer manager watchdog", [&]() {
			stats.joinWriteBufferManagerWatchdog(false, watchdogShutdownGeneration);
		});
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, flushed, &result));
	return result;
}

/**
 * Test-only: arm the stranded-snapshot seam so the next `n` transaction commits fail with
 * TryAgain (rolled back, so no data is committed). Used by the ERR_TRY_AGAIN retry test; inert
 * unless called. See core/test_seam.h.
 */
napi_value ForceTryAgainForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	int32_t count = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &count));
	forceTryAgainCounter().store(count, std::memory_order_relaxed);
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_undefined(env, &result));
	return result;
}

napi_value DisablePrelogConflictCheckForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	bool disabled = false;
	NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[0], &disabled));
	prelogConflictCheckDisabled().store(disabled, std::memory_order_relaxed);
	NAPI_RETURN_UNDEFINED();
}

napi_value SetPrelogConflictCheckRetriesOnlyForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	bool retriesOnly = false;
	NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[0], &retriesOnly));
	prelogConflictCheckRetriesOnly().store(retriesOnly, std::memory_order_relaxed);
	NAPI_RETURN_UNDEFINED();
}

napi_value ForceDropFailureForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	int32_t mode = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &mode));
	forceDropFailureMode().store(mode, std::memory_order_relaxed);
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_undefined(env, &result));
	return result;
}

napi_value ForceDirectorySyncErrorForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	int32_t error = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &error));
	directorySyncErrnoForTesting.store(error, std::memory_order_relaxed);
	NAPI_RETURN_UNDEFINED();
}

napi_value SetTransactionDelayLatchForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	bool enabled = false;
	NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[0], &enabled));
	transactionDelayLatch().set(enabled);
	NAPI_RETURN_UNDEFINED();
}

napi_value IsTransactionDelayLatchedForTesting(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, transactionDelayLatch().entered.load(std::memory_order_acquire), &result));
	return result;
}

napi_value SetTransactionStagingDelayForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	int32_t countdown = 0;
	int32_t delayMs = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &countdown));
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[1], &delayMs));
	setTransactionStagingDelayForTesting(std::max(countdown, 0), std::max(delayMs, 0));
	NAPI_RETURN_UNDEFINED();
}

napi_value IsTransactionStagingDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(
		env,
		transactionStagingDelayActive().load(std::memory_order_acquire),
		&result
	));
	return result;
}

napi_value SetTransactionReadDelayForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	int32_t delayMs = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &delayMs));
	setTransactionReadDelayForTesting(std::max(delayMs, 0));
	NAPI_RETURN_UNDEFINED();
}

napi_value IsTransactionReadDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, transactionReadDelayActive().load(std::memory_order_acquire), &result));
	return result;
}

napi_value IsTransactionCloseDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, txnCloseDelayActive().load(std::memory_order_acquire), &result));
	return result;
}

napi_value IsTransactionCloseDrainingForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, txnCloseDrainWaiting().load(std::memory_order_acquire) > 0, &result));
	return result;
}

napi_value IsTransactionCloseAwaitedByShutdownForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, isTransactionCloseAwaited(), &result));
	return result;
}

napi_value IsDropBeforeNativeDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, dropBeforeNativeDelayActive().load(std::memory_order_acquire), &result));
	return result;
}

napi_value IsFlushDropLatchParkedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, flushDropLatchState().load(std::memory_order_acquire) == FlushDropLatchParked, &result));
	return result;
}

napi_value IsFlushDropLatchReleasedByDropForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, flushDropLatchState().load(std::memory_order_acquire) == FlushDropLatchDropped, &result));
	return result;
}

napi_value IsFlushCompletedDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(
		env,
		flushCompletedDelayActive().load(std::memory_order_acquire) > 0,
		&result
	));
	return result;
}

napi_value IsTransactionCommitExecuteDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(
		env,
		transactionCommitExecuteDelayActive().load(std::memory_order_acquire),
		&result
	));
	return result;
}

napi_value SetTransactionCommitAdmissionDelayForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	int32_t delayMs = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &delayMs));
	bool afterRegistration = false;
	napi_valuetype phaseType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[1], &phaseType));
	if (phaseType != napi_undefined) {
		NAPI_STATUS_THROWS(::napi_get_value_bool(env, argv[1], &afterRegistration));
	}
	setTransactionCommitAdmissionDelayForTesting(std::clamp(delayMs, 0, 60000), afterRegistration);
	NAPI_RETURN_UNDEFINED();
}

napi_value IsTransactionCommitAdmissionDelayedForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(
		env,
		transactionCommitAdmissionDelayActive().load(std::memory_order_acquire),
		&result
	));
	return result;
}

napi_value SetWriteBufferManagerJoinDelayForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	int32_t countdown = 0;
	int32_t delayMs = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &countdown));
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[1], &delayMs));
	setWriteBufferManagerJoinDelayForTesting(std::max(countdown, 0), std::max(delayMs, 0));
	NAPI_RETURN_UNDEFINED();
}

napi_value ForceAsyncExceptionForTesting(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	int32_t stage = 0;
	int32_t count = 0;
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[0], &stage));
	NAPI_STATUS_THROWS(::napi_get_value_int32(env, argv[1], &count));
	setAsyncExceptionForTesting(stage, std::max(count, 0));
	NAPI_RETURN_UNDEFINED();
}

/**
 * Every `*ForTesting` setter is exported from this table so `ResetTestSwitchesForTesting` cannot
 * miss it: the switches are process-global, and Vitest runs many test files in one process.
 */
struct TestSwitch {
	const char* name;
	napi_callback set;
	// Returns whether the switch held anything but its default.
	bool (*restoreDefault)();
};

static const TestSwitch testSwitches[] = {
	{ "setTransactionDelayLatchForTesting", SetTransactionDelayLatchForTesting, []() {
		 const bool changed = transactionDelayLatch().enabled.load(std::memory_order_acquire);
		 transactionDelayLatch().set(false);
		 return changed;
	 } },
	{ "forceTryAgainForTesting", ForceTryAgainForTesting, []() {
		 return forceTryAgainCounter().exchange(0, std::memory_order_relaxed) != 0;
	 } },
	{ "disablePrelogConflictCheckForTesting", DisablePrelogConflictCheckForTesting, []() {
		 const bool initial = prelogConflictCheckDisabledDefault().load(std::memory_order_relaxed);
		 return prelogConflictCheckDisabled().exchange(initial, std::memory_order_relaxed) != initial;
	 } },
	{ "setPrelogConflictCheckRetriesOnlyForTesting", SetPrelogConflictCheckRetriesOnlyForTesting, []() {
		 const bool initial = prelogConflictCheckRetriesOnlyDefault().load(std::memory_order_relaxed);
		 return prelogConflictCheckRetriesOnly().exchange(initial, std::memory_order_relaxed) != initial;
	 } },
	{ "forceDropFailureForTesting", ForceDropFailureForTesting, []() {
		 return forceDropFailureMode().exchange(0, std::memory_order_relaxed) != 0;
	 } },
	{ "forceDirectorySyncErrorForTesting", ForceDirectorySyncErrorForTesting, []() {
		 return directorySyncErrnoForTesting.exchange(0, std::memory_order_relaxed) != 0;
	 } },
	{ "setTransactionStagingDelayForTesting", SetTransactionStagingDelayForTesting, []() {
		 const bool changed = transactionStagingDelayCountdown().load(std::memory_order_relaxed) != 0 ||
			 transactionStagingDelayMs().load(std::memory_order_relaxed) != 0 ||
			 transactionStagingDelayActive().load(std::memory_order_acquire);
		 setTransactionStagingDelayForTesting(0, 0);
		 return changed;
	 } },
	{ "setTransactionReadDelayForTesting", SetTransactionReadDelayForTesting, []() {
		 const bool changed = transactionReadDelayMs().load(std::memory_order_relaxed) != 0 ||
			 transactionReadDelayActive().load(std::memory_order_acquire);
		 setTransactionReadDelayForTesting(0);
		 return changed;
	 } },
	{ "setTransactionCommitAdmissionDelayForTesting", SetTransactionCommitAdmissionDelayForTesting, []() {
		 const bool changed = transactionCommitAdmissionDelayMs().load(std::memory_order_relaxed) != 0 ||
			 transactionCommitAdmissionDelayRegistered().load(std::memory_order_relaxed) ||
			 transactionCommitAdmissionDelayActive().load(std::memory_order_acquire);
		 setTransactionCommitAdmissionDelayForTesting(0);
		 return changed;
	 } },
	{ "setWriteBufferManagerJoinDelayForTesting", SetWriteBufferManagerJoinDelayForTesting, []() {
		 const bool changed = writeBufferManagerJoinDelayCountdown().load(std::memory_order_relaxed) != 0 ||
			 writeBufferManagerJoinDelayMs().load(std::memory_order_relaxed) != 0;
		 setWriteBufferManagerJoinDelayForTesting(0, 0);
		 return changed;
	 } },
	{ "forceAsyncExceptionForTesting", ForceAsyncExceptionForTesting, []() {
		 const bool changed = asyncExceptionStage().load(std::memory_order_relaxed) != 0 ||
			 asyncExceptionCount().load(std::memory_order_relaxed) != 0;
		 setAsyncExceptionForTesting(0, 0);
		 return changed;
	 } },
};

napi_value ResetTestSwitchesForTesting(napi_env env, napi_callback_info info) {
	// Restore all of them before any N-API call that could fail part-way.
	std::array<const char*, std::size(testSwitches)> changed;
	uint32_t changedCount = 0;
	for (const auto& testSwitch : testSwitches) {
		if (testSwitch.restoreDefault()) {
			changed[changedCount++] = testSwitch.name;
		}
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_array_with_length(env, changedCount, &result));
	for (uint32_t i = 0; i < changedCount; ++i) {
		napi_value name;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, changed[i], NAPI_AUTO_LENGTH, &name));
		NAPI_STATUS_THROWS(::napi_set_element(env, result, i, name));
	}
	return result;
}

/**
 * Returns the current thread id.
 */
napi_value CurrentThreadId(napi_env env, napi_callback_info info) {
	napi_value result;
	auto threadId = getThreadId();
	NAPI_STATUS_THROWS(::napi_create_int64(env, threadId, &result));
	return result;
}

napi_value SteadyClockNow(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, getSteadyClockNow(), &result));
	return result;
}

napi_value RaiseTimestampFloor(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &type));
	if (type != napi_number) {
		::napi_throw_type_error(env, nullptr, "Timestamp floor must be a number");
		return nullptr;
	}
	double floor = 0;
	NAPI_STATUS_THROWS(::napi_get_value_double(env, argv[0], &floor));
	const double wallClock = getWallClockTimestamp();
	const double plausibleBound = wallClock + MAX_CLOCK_FLOOR_SKEW_MS;
	if (const char* rejection = timestampFloorRejection(floor, plausibleBound)) {
		char message[192];
		// A host clock that booted unsynchronized also lands here; naming it keeps
		// a valid persisted floor from being mistaken for a corrupt one.
		if (floor > plausibleBound) {
			std::snprintf(message, sizeof(message), "Timestamp floor %.17g %s (wall clock %.3f)", floor, rejection, wallClock);
		} else {
			std::snprintf(message, sizeof(message), "Timestamp floor %.17g %s", floor, rejection);
		}
		::napi_throw_range_error(env, nullptr, message);
		return nullptr;
	}
	// The next timestamp is never below the wall clock either, so a floor behind
	// it changes nothing a caller can observe even when it moves the ratchet.
	const bool raised = raiseMonotonicTimestampFloor(floor, plausibleBound) && floor >= wallClock;
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, raised, &result));
	return result;
}

/**
 * Takes a file lock by opening and locking the given file (see
 * `tryAcquireFileLock`) — exclusive by default, shared when the optional second
 * argument is truthy. Returns an opaque non-zero token to pass to
 * `fileLockRelease`, or `0` if a conflicting holder currently has the lock.
 * Throws on a hard error.
 */
napi_value TryFileLock(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	NAPI_GET_STRING(argv[0], file, "Expected file path");

	bool shared = false;
	napi_value sharedValue;
	NAPI_STATUS_THROWS(::napi_coerce_to_bool(env, argv[1], &sharedValue));
	NAPI_STATUS_THROWS(::napi_get_value_bool(env, sharedValue, &shared));

	try {
		uint32_t token = tryAcquireFileLock(file, shared);
		napi_value result;
		NAPI_STATUS_THROWS(::napi_create_uint32(env, token, &result));
		return result;
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
}

/**
 * Releases a file lock previously returned by `tryFileLock`
 * by closing its handle. A no-op for token `0` or an unknown token.
 */
napi_value FileLockRelease(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	uint32_t token;
	NAPI_STATUS_THROWS(::napi_get_value_uint32(env, argv[0], &token));
	releaseFileLock(token);
	NAPI_RETURN_UNDEFINED();
}

/**
 * Advises the kernel that the file-backed pages of every mapped transaction log
 * are cold (MADV_COLD), so they are reclaimed first under memory pressure. Meant
 * to be called periodically from a single host-driven timer (see
 * TransactionLogStoreRegistry::CoolTransactionLogs). Returns { maps, bytes }.
 */
napi_value CoolTransactionLogs(napi_env env, napi_callback_info info) {
	TransactionLogCoolResult cooled = TransactionLogStoreRegistry::CoolTransactionLogs();

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));

	napi_value maps;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, cooled.maps, &maps));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "maps", maps));

	napi_value bytes;
	NAPI_STATUS_THROWS(::napi_create_int64(env, static_cast<int64_t>(cooled.bytes), &bytes));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "bytes", bytes));

	return result;
}

/**
 * Returns the number of live transaction-log memory maps across the process.
 * Used by tests to verify that releasing a (frozen) log's external buffer
 * actually unmaps the mapping rather than leaving it retained.
 */
napi_value GetTransactionLogMapCount(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, MemoryMap::liveCount.load(std::memory_order_relaxed), &result));
	return result;
}

napi_value GetTransactionDrainWaits(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, static_cast<int64_t>(transactionDrainWaits().load(std::memory_order_relaxed)), &result));
	return result;
}

napi_value GetTransactionLogMapBufferCreateFailures(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, static_cast<int64_t>(memoryMapBufferCreateFailures().load(std::memory_order_relaxed)), &result));
	return result;
}

napi_value SupportsSharedTransactionLogMaps(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, TransactionLog::SupportsSharedMemoryMaps(), &result));
	return result;
}

/**
 * Returns the number of coordinated-retry wake callbacks registered on
 * verification-table locks across the process. Used by tests to verify that a
 * park which ends without a wake leaves no registration behind.
 */
napi_value LockWakeCallbackCount(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_int64(env, LockTracker::registeredWakeCallbacks(), &result));
	return result;
}

napi_value IteratorPoolStatsFn(napi_env env, napi_callback_info info) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));
	const std::pair<const char*, uint64_t> counters[] = {
		{ "created", iteratorPoolStats.created },
		{ "reused", iteratorPoolStats.reused },
	};
	for (const auto& [name, value] : counters) {
		napi_value jsValue;
		NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(value), &jsValue));
		NAPI_STATUS_THROWS(::napi_set_named_property(env, result, name, jsValue));
	}
	return result;
}

/**
 * The number of active `rocksdb-js` modules.
 *
 * There can be multiple instances of this module in the same Node.js process
 * (main thread + worker threads) and we only want to cleanup after the last
 * instance exits.
 */
static std::atomic<int32_t> moduleRefCount{ 0 };

NAPI_MODULE_INIT() {
	initializeTestSeams();
#ifdef DEBUG
	// disable buffering for stderr to ensure messages are written immediately
	::setvbuf(stderr, nullptr, _IONBF, 0);
#endif

	napi_value version;
	napi_create_string_utf8(env, rocksdb::GetRocksVersionAsString().c_str(), NAPI_AUTO_LENGTH, &version);
	napi_set_named_property(env, exports, "version", version);

	// supportedCompression: friendly names of the compression algorithms compiled
	// into this RocksDB build. Static for the binary (see supportedCompressionNames).
	const std::vector<std::string>& compressionNames = supportedCompressionNames();
	napi_value supportedCompression;
	NAPI_STATUS_THROWS(::napi_create_array_with_length(env, compressionNames.size(), &supportedCompression));
	for (size_t i = 0; i < compressionNames.size(); ++i) {
		napi_value name;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, compressionNames[i].c_str(), NAPI_AUTO_LENGTH, &name));
		NAPI_STATUS_THROWS(::napi_set_element(env, supportedCompression, static_cast<uint32_t>(i), name));
	}
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "supportedCompression", supportedCompression));

	// Read by scripts/test-binding.mjs to refuse a fatal prebuild; not part of the package API.
	napi_value fatalAsserts;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, ROCKSDB_JS_ASSERTS_ARE_FATAL, &fatalAsserts));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "fatalAsserts", fatalAsserts));

	int32_t refCount = ++moduleRefCount;
	DEBUG_LOG("Binding::Init Module ref count: %d\n", refCount);

	// initialize the registries
	rocksdb_js::DBRegistry::Init(env, exports);
	rocksdb_js::TransactionLogStoreRegistry::Init();

	// registry cleanup
	// The C++ statics in this .node binary are shared across every Node env
	// that loads it (main thread + worker_threads). Each env's cleanup hook
	// fires when *that* env is being torn down — not when the whole process
	// exits. We need to drop the dying env's listeners from every emitter
	// that outlives the env — the global singleton and every per-DBDescriptor
	// emitter in the DBRegistry (DBDescriptors are shared across envs that
	// open the same path, so a worker's listeners can sit on a descriptor the
	// main thread still notifies on). A surviving env's notify() would
	// otherwise dereference dangling tsfn pointers. Full Shutdown only runs
	// when this was the last env.
	NAPI_STATUS_THROWS(::napi_add_env_cleanup_hook(env, [](void* data) {
		napi_env dyingEnv = static_cast<napi_env>(data);
		// Close transactions owned by this env's handles before anything else:
		// a pending transaction left open when a worker exits must not outlive
		// its env in the shared descriptor (HarperFast/rocksdb-js#741). Runs on
		// the dying env's own thread while the env is still valid.
		rocksdb_js::DBRegistry::CloseTransactionsByEnv(dyingEnv);

		rocksdb_js::GlobalEvents::getInstance().removeListenersByEnv(dyingEnv);
		rocksdb_js::DBRegistry::RemoveListenersByEnv(dyingEnv);
		// Release this env's DBHandle transaction-log refs before Node frees
		// them, so a later foreign close() cannot touch them through a
		// recycled `std::thread::id` (AGENTS.md invariant 18).
		rocksdb_js::DBRegistry::ReleaseLogRefsByEnv(dyingEnv);
		// Release this env's commit-completion tsfns before Node frees the env's
		// tsfns, so the shared commit thread stops marshalling into a torn-down
		// env (mirrors the listener cleanup above).
		rocksdb_js::DBRegistry::ReleaseCommitCompletionsByEnv(dyingEnv);
		// Same reasoning for a coordinated-retry commit parked on a VT lock:
		// cancel this env's pending park timeouts before Node frees their
		// tsfns, so the descriptor's park-timeout thread never fires into a
		// torn-down env.
		rocksdb_js::DBRegistry::ReleaseParkTimeoutsByEnv(dyingEnv);
		// And this env's queued unlock callbacks: a lock another env holds would
		// otherwise call them after Node freed their tsfns (rocksdb-js#848).
		rocksdb_js::DBRegistry::ReleaseLockCallbacksByEnv(dyingEnv);
		// The steps above pinned every descriptor; a last-handle close on another
		// thread that landed meanwhile skipped its purge.
		rocksdb_js::DBRegistry::PurgeUnreferenced();

		int32_t newRefCount = --moduleRefCount;
		if (newRefCount == 0) {
			DEBUG_LOG("Binding::Init Cleaning up last instance, shutting down all databases\n");
			auto& stats = rocksdb_js::DBStats::getInstance();
			const uint64_t watchdogShutdownGeneration = stats.beginWriteBufferManagerWatchdogShutdown();
			rocksdb_js::runCleanupStep("database registry", []() { rocksdb_js::DBRegistry::Shutdown(); });
			// Shutdown() leaves a descriptor whose close-time flush failed
			// quarantined in the registry so shutdown()/destroy() can retry it.
			// The process is exiting, so there is no later retry -- and a
			// descriptor that survives to the registry singleton's static
			// destructor closes its rocksdb::DB from an atexit handler, after
			// RocksDB's own statics are gone, which aborts. Release whatever is
			// left here, while that is still safe.
			rocksdb_js::runCleanupStep("database registry teardown", []() { rocksdb_js::DBRegistry::Teardown(); });
			rocksdb_js::runCleanupStep("transaction logs", []() { rocksdb_js::TransactionLogStoreRegistry::Shutdown(); });
			rocksdb_js::runCleanupStep("global events", []() { rocksdb_js::GlobalEvents::Shutdown(); });
			stats.joinWriteBufferManagerWatchdog(false, watchdogShutdownGeneration);
			DEBUG_LOG("Binding::Init env cleanup done\n");
		} else if (newRefCount < 0) {
			DEBUG_LOG("Binding::Init WARNING: Module ref count went negative!\n");
		} else if (rocksdb_js::mainThreadExited.load(std::memory_order_acquire)) {
			rocksdb_js::runCleanupStep("database registry", []() { rocksdb_js::DBRegistry::Shutdown(); });
			rocksdb_js::runCleanupStep("database registry teardown", []() { rocksdb_js::DBRegistry::Teardown(true); });
		} else {
			DEBUG_LOG("Binding::Init Skipping cleanup, %d remaining instances\n", newRefCount);
		} }, env));

	// BackgroundError class + per-env addon data (must precede any DB open so the
	// 'error' event and getLastError() can build instances).
	rocksdb_js::BackgroundError::Init(env, exports);

	// database
	rocksdb_js::Database::Init(env, exports);

	// backup management functions (restore/list/delete/purge/verify)
	rocksdb_js::initBackupExports(env, exports);

	// transaction
	rocksdb_js::Transaction::Init(env, exports);

	// transaction log
	rocksdb_js::TransactionLog::Init(env, exports);

	// transaction log store validation (module-level, no open database needed)
	rocksdb_js::initTransactionLogValidationExports(env, exports);

	// db iterator
	rocksdb_js::DBIterator::Init(env, exports);

	// db settings
	rocksdb_js::DBSettings::Init(env, exports);
	rocksdb_js::DBStats::Init(env, exports);

	// global event emitter (addListener / removeListener / listenerCount)
	rocksdb_js::GlobalEvents::Init(env, exports);

	// shutdown function
	napi_value shutdownFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "shutdown", NAPI_AUTO_LENGTH, Shutdown, nullptr, &shutdownFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "shutdown", shutdownFn));

	napi_value shutdownOnExitFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "shutdownOnExit", NAPI_AUTO_LENGTH, ShutdownOnExit, nullptr, &shutdownOnExitFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "shutdownOnExit", shutdownOnExitFn));

	for (const auto& testSwitch : testSwitches) {
		napi_value setFn;
		NAPI_STATUS_THROWS(::napi_create_function(env, testSwitch.name, NAPI_AUTO_LENGTH, testSwitch.set, nullptr, &setFn));
		NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, testSwitch.name, setFn));
	}
	napi_value resetTestSwitchesFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "resetTestSwitchesForTesting", NAPI_AUTO_LENGTH, ResetTestSwitchesForTesting, nullptr, &resetTestSwitchesFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "resetTestSwitchesForTesting", resetTestSwitchesFn));

	napi_value isTransactionStagingDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(
		env,
		"isTransactionStagingDelayedForTesting",
		NAPI_AUTO_LENGTH,
		IsTransactionStagingDelayedForTesting,
		nullptr,
		&isTransactionStagingDelayedFn
	));
	NAPI_STATUS_THROWS(::napi_set_named_property(
		env,
		exports,
		"isTransactionStagingDelayedForTesting",
		isTransactionStagingDelayedFn
	));

	napi_value isTransactionDelayLatchedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isTransactionDelayLatchedForTesting", NAPI_AUTO_LENGTH, IsTransactionDelayLatchedForTesting, nullptr, &isTransactionDelayLatchedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isTransactionDelayLatchedForTesting", isTransactionDelayLatchedFn));

	napi_value isTransactionReadDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(
		env,
		"isTransactionReadDelayedForTesting",
		NAPI_AUTO_LENGTH,
		IsTransactionReadDelayedForTesting,
		nullptr,
		&isTransactionReadDelayedFn
	));
	NAPI_STATUS_THROWS(::napi_set_named_property(
		env,
		exports,
		"isTransactionReadDelayedForTesting",
		isTransactionReadDelayedFn
	));

	napi_value isTransactionCommitExecuteDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(
		env,
		"isTransactionCommitExecuteDelayedForTesting",
		NAPI_AUTO_LENGTH,
		IsTransactionCommitExecuteDelayedForTesting,
		nullptr,
		&isTransactionCommitExecuteDelayedFn
	));
	NAPI_STATUS_THROWS(::napi_set_named_property(
		env,
		exports,
		"isTransactionCommitExecuteDelayedForTesting",
		isTransactionCommitExecuteDelayedFn
	));

	napi_value isTransactionCloseDrainingFn;
	NAPI_STATUS_THROWS(::napi_create_function(
		env,
		"isTransactionCloseDrainingForTesting",
		NAPI_AUTO_LENGTH,
		IsTransactionCloseDrainingForTesting,
		nullptr,
		&isTransactionCloseDrainingFn
	));
	NAPI_STATUS_THROWS(::napi_set_named_property(
		env,
		exports,
		"isTransactionCloseDrainingForTesting",
		isTransactionCloseDrainingFn
	));

	napi_value isTransactionCloseDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(
		env,
		"isTransactionCloseDelayedForTesting",
		NAPI_AUTO_LENGTH,
		IsTransactionCloseDelayedForTesting,
		nullptr,
		&isTransactionCloseDelayedFn
	));
	NAPI_STATUS_THROWS(::napi_set_named_property(
		env,
		exports,
		"isTransactionCloseDelayedForTesting",
		isTransactionCloseDelayedFn
	));

	napi_value isTransactionCloseAwaitedByShutdownFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isTransactionCloseAwaitedByShutdownForTesting", NAPI_AUTO_LENGTH, IsTransactionCloseAwaitedByShutdownForTesting, nullptr, &isTransactionCloseAwaitedByShutdownFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isTransactionCloseAwaitedByShutdownForTesting", isTransactionCloseAwaitedByShutdownFn));

	napi_value isDropBeforeNativeDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isDropBeforeNativeDelayedForTesting", NAPI_AUTO_LENGTH, IsDropBeforeNativeDelayedForTesting, nullptr, &isDropBeforeNativeDelayedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isDropBeforeNativeDelayedForTesting", isDropBeforeNativeDelayedFn));

	napi_value isFlushDropLatchParkedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isFlushDropLatchParkedForTesting", NAPI_AUTO_LENGTH, IsFlushDropLatchParkedForTesting, nullptr, &isFlushDropLatchParkedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isFlushDropLatchParkedForTesting", isFlushDropLatchParkedFn));

	napi_value isFlushDropLatchReleasedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isFlushDropLatchReleasedByDropForTesting", NAPI_AUTO_LENGTH, IsFlushDropLatchReleasedByDropForTesting, nullptr, &isFlushDropLatchReleasedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isFlushDropLatchReleasedByDropForTesting", isFlushDropLatchReleasedFn));

	napi_value isFlushCompletedDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isFlushCompletedDelayedForTesting", NAPI_AUTO_LENGTH, IsFlushCompletedDelayedForTesting, nullptr, &isFlushCompletedDelayedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isFlushCompletedDelayedForTesting", isFlushCompletedDelayedFn));

	napi_value isCommitAdmissionDelayedFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "isTransactionCommitAdmissionDelayedForTesting", NAPI_AUTO_LENGTH, IsTransactionCommitAdmissionDelayedForTesting, nullptr, &isCommitAdmissionDelayedFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "isTransactionCommitAdmissionDelayedForTesting", isCommitAdmissionDelayedFn));

	// currentThreadId function
	napi_value currentThreadIdFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "currentThreadId", NAPI_AUTO_LENGTH, CurrentThreadId, nullptr, &currentThreadIdFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "currentThreadId", currentThreadIdFn));

	napi_value steadyClockNowFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "steadyClockNow", NAPI_AUTO_LENGTH, SteadyClockNow, nullptr, &steadyClockNowFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "steadyClockNow", steadyClockNowFn));

	napi_value raiseTimestampFloorFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "raiseTimestampFloor", NAPI_AUTO_LENGTH, RaiseTimestampFloor, nullptr, &raiseTimestampFloorFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "raiseTimestampFloor", raiseTimestampFloorFn));

	// file lock functions (see src/backup.ts)
	napi_value tryFileLockFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "tryFileLock", NAPI_AUTO_LENGTH, TryFileLock, nullptr, &tryFileLockFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "tryFileLock", tryFileLockFn));

	napi_value fileLockReleaseFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "fileLockRelease", NAPI_AUTO_LENGTH, FileLockRelease, nullptr, &fileLockReleaseFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "fileLockRelease", fileLockReleaseFn));

	// coolTransactionLogs function
	napi_value coolTransactionLogsFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "coolTransactionLogs", NAPI_AUTO_LENGTH, CoolTransactionLogs, nullptr, &coolTransactionLogsFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "coolTransactionLogs", coolTransactionLogsFn));

	// getTransactionLogMapCount function (test/diagnostics)
	napi_value getTransactionLogMapCountFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "getTransactionLogMapCount", NAPI_AUTO_LENGTH, GetTransactionLogMapCount, nullptr, &getTransactionLogMapCountFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "getTransactionLogMapCount", getTransactionLogMapCountFn));

	napi_value getTransactionLogMapBufferCreateFailuresFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "getTransactionLogMapBufferCreateFailures", NAPI_AUTO_LENGTH, GetTransactionLogMapBufferCreateFailures, nullptr, &getTransactionLogMapBufferCreateFailuresFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "getTransactionLogMapBufferCreateFailures", getTransactionLogMapBufferCreateFailuresFn));

	napi_value getTransactionDrainWaitsFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "getTransactionDrainWaits", NAPI_AUTO_LENGTH, GetTransactionDrainWaits, nullptr, &getTransactionDrainWaitsFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "getTransactionDrainWaits", getTransactionDrainWaitsFn));

	// supportsSharedTransactionLogMaps function (test/diagnostics)
	napi_value supportsSharedTransactionLogMapsFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "supportsSharedTransactionLogMaps", NAPI_AUTO_LENGTH, SupportsSharedTransactionLogMaps, nullptr, &supportsSharedTransactionLogMapsFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "supportsSharedTransactionLogMaps", supportsSharedTransactionLogMapsFn));

	// lockWakeCallbackCount function (test/diagnostics)
	napi_value lockWakeCallbackCountFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "lockWakeCallbackCount", NAPI_AUTO_LENGTH, LockWakeCallbackCount, nullptr, &lockWakeCallbackCountFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "lockWakeCallbackCount", lockWakeCallbackCountFn));

	napi_value iteratorPoolStatsFn;
	NAPI_STATUS_THROWS(::napi_create_function(env, "iteratorPoolStats", NAPI_AUTO_LENGTH, IteratorPoolStatsFn, nullptr, &iteratorPoolStatsFn));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "iteratorPoolStats", iteratorPoolStatsFn));
	napi_value iteratorPoolEnabledValue;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, iteratorPoolEnabled(), &iteratorPoolEnabledValue));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "iteratorPoolEnabled", iteratorPoolEnabledValue));

	// constants
	napi_value constants;
	napi_create_object(env, &constants);
	EXPORT_CONSTANT(constants, TRANSACTION_LOG_TOKEN)
	EXPORT_CONSTANT(constants, TRANSACTION_LOG_FILE_HEADER_SIZE)
	EXPORT_CONSTANT(constants, TRANSACTION_LOG_ENTRY_HEADER_SIZE)
	EXPORT_CONSTANT(constants, TRANSACTION_LOG_ENTRY_LAST_FLAG)
	EXPORT_CONSTANT(constants, TRANSACTION_LOG_ENTRY_ABORTED_FLAG)
#ifdef ROCKSDB_HAS_CHECK_OPTIMISTIC_TRANSACTION_FOR_CONFLICTS
	const uint32_t PRELOG_CONFLICT_CHECK = 1;
#else
	const uint32_t PRELOG_CONFLICT_CHECK = 0;
#endif
	EXPORT_CONSTANT(constants, PRELOG_CONFLICT_CHECK)
	EXPORT_CONSTANT(constants, ONLY_IF_IN_MEMORY_CACHE_FLAG)
	EXPORT_CONSTANT(constants, NOT_IN_MEMORY_CACHE_FLAG)
	EXPORT_CONSTANT(constants, ALWAYS_CREATE_NEW_BUFFER_FLAG)
	EXPORT_CONSTANT(constants, POPULATE_VERSION_FLAG)
	EXPORT_CONSTANT(constants, FRESH_VERSION_FLAG)
	EXPORT_CONSTANT(constants, VERSION_NOT_UNIQUE_FLAG)
	EXPORT_CONSTANT(constants, RECORD_EXPIRATION_FLAG)
	EXPORT_CONSTANT(constants, RECORD_TOMBSTONE_FLAG)
	EXPORT_CONSTANT(constants, RETRY_NOW_VALUE)
	EXPORT_CONSTANT(constants, ITERATOR_REVERSE_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_INCLUSIVE_END_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_EXCLUSIVE_START_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_INCLUDE_VALUES_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_NEEDS_STABLE_VALUE_BUFFER_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_CONTEXT_IS_TRANSACTION_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_HAS_TRANSACTION_ID_FLAG)
	EXPORT_CONSTANT(constants, ITERATOR_RESULT_DONE)
	EXPORT_CONSTANT(constants, ITERATOR_RESULT_FAST)
	EXPORT_CONSTANT(constants, ITERATOR_RESULT_RELEASED)
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "constants", constants));

	// stats
	napi_value statsObj;
	napi_create_object(env, &statsObj);

	// stats level
	napi_value statsLevel;
	napi_create_object(env, &statsLevel);
	EXPORT_STATS_LEVEL(statsLevel, DisableAll, rocksdb::StatsLevel::kDisableAll)
	EXPORT_STATS_LEVEL(statsLevel, ExceptTickers, rocksdb::StatsLevel::kExceptTickers)
	EXPORT_STATS_LEVEL(statsLevel, ExceptHistogramOrTimers, rocksdb::StatsLevel::kExceptHistogramOrTimers)
	EXPORT_STATS_LEVEL(statsLevel, ExceptTimers, rocksdb::StatsLevel::kExceptTimers)
	EXPORT_STATS_LEVEL(statsLevel, ExceptDetailedTimers, rocksdb::StatsLevel::kExceptDetailedTimers)
	EXPORT_STATS_LEVEL(statsLevel, ExceptTimeForMutex, rocksdb::StatsLevel::kExceptTimeForMutex)
	EXPORT_STATS_LEVEL(statsLevel, All, rocksdb::StatsLevel::kAll)
	NAPI_STATUS_THROWS(::napi_set_named_property(env, statsObj, "StatsLevel", statsLevel));

	// Stat names are documented in docs/stats.md rather than enumerated here.
	NAPI_STATUS_THROWS(::napi_set_named_property(env, exports, "stats", statsObj));

	return exports;
}

} // namespace rocksdb_js
