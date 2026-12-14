#include "database/db_handle.h"
#include "database/db_descriptor.h"
#include "transaction_log/transaction_log.h"
#include "transaction_log_handle.h"
#include "napi/macros.h"
#include "core/finalize_hint.h"
#include "core/platform.h"
#include "core/test_seam.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include <chrono>
#include <cmath>
#include <thread>
#include <type_traits>
#include <stdlib.h>
#include <fcntl.h>
#ifdef _WIN32
#include <windows.h>
#else
#include <dlfcn.h>
#endif

#define UNWRAP_TRANSACTION_LOG_HANDLE(fnName) \
	std::shared_ptr<TransactionLogHandle>* txnLogHandle = nullptr; \
	do { \
		NAPI_STATUS_THROWS(::napi_unwrap(env, jsThis, reinterpret_cast<void**>(&txnLogHandle))); \
		if (!txnLogHandle || !(*txnLogHandle)) { \
			::napi_throw_error(env, nullptr, fnName " failed: TransactionLog has already been closed"); \
			return nullptr; \
		} \
	} while (0)

namespace rocksdb_js {

namespace {

constexpr const char* READABLE_EXTENT_HANDLE = "__rocksdbJsReadableExtentHandle";
constexpr napi_type_tag READABLE_EXTENT_BUFFER_TAG = {
	0x47f781f409ad4e13,
	0x8b8399c4a9e6f252,
};

// Tags every object the TransactionLog constructor wraps, so `equals()` can
// tell a log from an object some other class wrapped before unwrapping it:
// `napi_unwrap` returns whatever pointer the object carries, of any type.
constexpr napi_type_tag TRANSACTION_LOG_TAG = {
	0x2d6c3f9e8a41b7c5,
	0x9e07a4d15b38f612,
};

std::shared_ptr<TransactionLogHandle>* unwrapTaggedTransactionLog(napi_env env, napi_value value) {
	napi_valuetype type;
	if (::napi_typeof(env, value, &type) != napi_ok || type != napi_object) {
		return nullptr;
	}
	bool isTransactionLog = false;
	if (::napi_check_object_type_tag(env, value, &TRANSACTION_LOG_TAG, &isTransactionLog) != napi_ok ||
		!isTransactionLog) {
		return nullptr;
	}
	void* data = nullptr;
	if (::napi_unwrap(env, value, &data) != napi_ok) {
		return nullptr;
	}
	auto* txnLogHandle = static_cast<std::shared_ptr<TransactionLogHandle>*>(data);
	return txnLogHandle && *txnLogHandle ? txnLogHandle : nullptr;
}

napi_value GetReadableExtent(napi_env env, napi_callback_info info) {
	size_t argc = 0;
	napi_value jsThis;
	NAPI_STATUS_THROWS(::napi_get_cb_info(env, info, &argc, nullptr, &jsThis, nullptr));
	bool isReadableExtentBuffer = false;
	napi_status tagStatus = ::napi_check_object_type_tag(
		env, jsThis, &READABLE_EXTENT_BUFFER_TAG, &isReadableExtentBuffer
	);
	if (tagStatus != napi_ok || !isReadableExtentBuffer) {
		::napi_throw_type_error(env, nullptr, "readableExtent getter called on an incompatible receiver");
		return nullptr;
	}
	napi_value externalHandle;
	NAPI_STATUS_THROWS(::napi_get_named_property(env, jsThis, READABLE_EXTENT_HANDLE, &externalHandle));
	void* data = nullptr;
	NAPI_STATUS_THROWS(::napi_get_value_external(env, externalHandle, &data));
	auto* memoryMapHandle = static_cast<std::shared_ptr<MemoryMap>*>(data);
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_uint32(
		env,
		(*memoryMapHandle)->readableExtent.load(std::memory_order_acquire),
		&result
	));
	return result;
}

/** `node_api_noenv_finalize`: unlike `napi_finalize` it takes no env, since it can run on any thread. */
using NoEnvFinalize = void(NAPI_CDECL*)(void* data, void* hint);
using CreateExternalSharedArrayBuffer = napi_status(NAPI_CDECL*)(
	napi_env env,
	void* external_data,
	size_t byte_length,
	NoEnvFinalize finalize_cb,
	void* finalize_hint,
	napi_value* result
);

using MemoryMapHint = SharedFinalizeHint<MemoryMap>;

template <typename T>
napi_status settleFinalizeHint(SharedFinalizeHint<T>* hint, napi_status createStatus) {
	if (createStatus == napi_ok) {
		hint->created();
	} else {
		hint->failed();
		if constexpr (std::is_same_v<T, MemoryMap>) {
			memoryMapBufferCreateFailures().fetch_add(1, std::memory_order_relaxed);
		}
	}
	return createStatus;
}

void NAPI_CDECL releaseSharedMemoryMap(void* data, void* hint) {
	DEBUG_LOG("TransactionLog::GetMemoryMapOfFile SharedArrayBuffer released hint=%p\n", hint);
	MemoryMapHint::finalize(hint);
}

/**
 * Pins this addon in memory. A shared backing store can outlive the env that created it (another
 * thread can hold it), and Node unloads a worker's addons when the worker exits, which would leave
 * the backing store's deleter pointing at unmapped code.
 */
bool pinAddon() {
#ifdef _WIN32
	HMODULE module = nullptr;
	return ::GetModuleHandleExW(
			   GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_PIN,
			   reinterpret_cast<LPCWSTR>(&pinAddon),
			   &module
		   ) != 0;
#else
	Dl_info info;
	if (::dladdr(reinterpret_cast<void*>(&pinAddon), &info) == 0 || info.dli_fname == nullptr) {
		return false;
	}
	return ::dlopen(info.dli_fname, RTLD_LAZY | RTLD_NOLOAD | RTLD_NODELETE) != nullptr;
#endif
}

/**
 * `node_api_create_external_sharedarraybuffer` is experimental N-API, so it is looked up at runtime
 * rather than linked: a missing import fails the Windows DLL load, and aborts on first call elsewhere.
 */
CreateExternalSharedArrayBuffer resolveCreateExternalSharedArrayBuffer() {
	static const CreateExternalSharedArrayBuffer fn = []() -> CreateExternalSharedArrayBuffer {
		constexpr const char* name = "node_api_create_external_sharedarraybuffer";
#ifdef _WIN32
		CreateExternalSharedArrayBuffer found = nullptr;
		for (const wchar_t* host : { static_cast<const wchar_t*>(nullptr), L"libnode.dll", L"node.dll" }) {
			HMODULE module = ::GetModuleHandleW(host);
			if (module && (found = reinterpret_cast<CreateExternalSharedArrayBuffer>(::GetProcAddress(module, name)))) {
				break;
			}
		}
#else
		auto found = reinterpret_cast<CreateExternalSharedArrayBuffer>(::dlsym(RTLD_DEFAULT, name));
#endif
		return found && pinAddon() ? found : nullptr;
	}();
	return fn;
}

napi_status createMemoryMapBuffer(
	napi_env env,
	const std::shared_ptr<MemoryMap>& memoryMap,
	napi_value* result
) {
	if (auto createShared = resolveCreateExternalSharedArrayBuffer()) {
		auto* hint = new MemoryMapHint(memoryMap);
		napi_value sharedArrayBuffer;
		if (settleFinalizeHint(hint, createShared(env, memoryMap->map, memoryMap->fileSize, releaseSharedMemoryMap, hint, &sharedArrayBuffer)) == napi_ok) {
			// The SharedArrayBuffer owns the mapping now; if wrapping it fails, GC releases it.
			napi_value global, bufferClass, from;
			NAPI_STATUS_RETURN(::napi_get_global(env, &global));
			NAPI_STATUS_RETURN(::napi_get_named_property(env, global, "Buffer", &bufferClass));
			NAPI_STATUS_RETURN(::napi_get_named_property(env, bufferClass, "from", &from));
			return ::napi_call_function(env, bufferClass, from, 1, &sharedArrayBuffer, result);
		}
	}
	auto* hint = new MemoryMapHint(memoryMap);
	return settleFinalizeHint(hint, ::napi_create_external_buffer(env, memoryMap->fileSize, memoryMap->map, [](napi_env env, void* data, void* hint) {
			DEBUG_LOG("TransactionLog::GetMemoryMapOfFile External buffer GC'd hint=%p\n", hint);
			MemoryMapHint::finalize(hint); }, hint, result));
}

} // namespace

bool TransactionLog::SupportsSharedMemoryMaps() {
	return resolveCreateExternalSharedArrayBuffer() != nullptr;
}

/**
 * Constructor for the `NativeTransactionLog` class.
 *
 * @param env - The NAPI environment.
 * @param info - The callback info.
 * @returns The new `NativeTransactionLog` object.
 *
 * @example
 * ```typescript
 * const db = RocksDatabase.open('/tmp/testdb');
 *
 * // create a log that is NOT bound to a transaction; transaction id must be passed into
 * // `txnLog.addEntry()`
 * const log = db.useLog('test');
 * await db.transaction(async (txn) => {
 *   log.addEntry(Buffer.from('hello'), txn.id);
 * });
 *
 * // create a log that is bound to a transaction; transaction id is set automatically
 * await db.transaction(async (txn) => {
 *   const txnLog = txn.useLog('test');
 *   txnLog.addEntry(Buffer.from('hello'));
 * });
 * ```
 */
napi_value TransactionLog::Constructor(napi_env env, napi_callback_info info) {
	NAPI_CONSTRUCTOR_ARGV_WITH_DATA("TransactionLog", 3);

	napi_ref exportsRef = reinterpret_cast<napi_ref>(data);
	NAPI_GET_DB_HANDLE(argv[0], exportsRef, dbHandle, "Invalid argument, expected Database instance");
	// A closed handle has no descriptor for the handle constructor to read.
	if (!(*dbHandle)->opened()) {
		::napi_throw_error(env, nullptr, "Database not open");
		return nullptr;
	}

	NAPI_GET_STRING(argv[1], name, "Transaction log store name is required");

	// optional 3rd arg: transactionId (set when created via txn.useLog())
	uint64_t transactionId = 0;
	napi_valuetype thirdArgType;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[2], &thirdArgType));
	if (thirdArgType == napi_number && !rocksdb_js::readTransactionId(env, argv[2], transactionId)) {
		return nullptr;
	}

	// Constructing the handle resolves the store, which throws a DBException —
	// std::exception, not std::runtime_error. An escaped C++ exception aborts
	// the process from an N-API callback.
	std::shared_ptr<TransactionLogHandle>* txnLogHandle;
	try {
		txnLogHandle = new std::shared_ptr<TransactionLogHandle>(
			std::make_shared<TransactionLogHandle>(*dbHandle, name, (*dbHandle)->descriptor->readOnly)
		);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	(*txnLogHandle)->transactionId = transactionId;

	// A read-only registration never creates or lazily loads a store, so an
	// unresolved store here means the log does
	// not exist for this handle — fail now with a clear error rather than hand
	// back a handle whose reads would break on a null store.
	if ((*dbHandle)->descriptor->readOnly && (*txnLogHandle)->store.expired()) {
		(*txnLogHandle)->close();
		txnLogHandle->reset();
		delete txnLogHandle;
		std::string errorMsg = "Transaction log \"" + name + "\" not found";
		::napi_throw_error(env, nullptr, errorMsg.c_str());
		return nullptr;
	}

	DEBUG_LOG("TransactionLog::Constructor Creating NativeTransactionLog TransactionLogHandle=%p\n", txnLogHandle->get());

	NAPI_STATUS_THROWS(::napi_wrap(
		env,
		jsThis,
		reinterpret_cast<void*>(txnLogHandle),
		[](napi_env env, void* data, void* hint) {
			DEBUG_LOG("TransactionLog::Constructor NativeTransactionLog GC'd txnLogHandle=%p\n", data);
			auto* txnLogHandle = static_cast<std::shared_ptr<TransactionLogHandle>*>(data);
			if (txnLogHandle) {
				(*txnLogHandle)->close();
				txnLogHandle->reset();
				delete txnLogHandle;
			}
		},
		nullptr, // finalize_hint
		nullptr  // result
	));
	NAPI_STATUS_THROWS(::napi_type_tag_object(env, jsThis, &TRANSACTION_LOG_TAG));

	return jsThis;
}

/**
 * Whether `other` is a TransactionLog for the same logical log: the same
 * database identity and log name. Separate wrappers of one log compare equal,
 * whichever database handle created them and whether or not it is still open.
 * Equality does not distinguish a log destroyed and recreated under the same
 * name (HarperFast/rocksdb-js#1023). A value that is not a TransactionLog
 * compares unequal; a receiver that is not one throws a TypeError.
 *
 * @example
 * ```typescript
 * db.useLog('foo').equals(otherDb.useLog('foo'));
 * ```
 */
napi_value TransactionLog::Equals(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	auto* self = unwrapTaggedTransactionLog(env, jsThis);
	if (!self) {
		::napi_throw_type_error(env, nullptr, "TransactionLog.equals called on an incompatible receiver");
		return nullptr;
	}
	auto* other = unwrapTaggedTransactionLog(env, argv[0]);
	const bool equal = other && !(*self)->identityPath.empty() &&
		(*self)->identityPath == (*other)->identityPath &&
		(*self)->logName == (*other)->logName;
	napi_value result;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, equal, &result));
	return result;
}

/**
 * Adds an entry to the transaction log. The data is copied.
 *
 * @example
 * ```typescript
 * const log = db.useLog('foo');
 * log.addEntry(Buffer.from('hello'), txn.id);
 * log.addEntry(Buffer.from('world'), txn.id, true);
 * ```
 */
napi_value TransactionLog::AddEntry(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_TRANSACTION_LOG_HANDLE("AddEntry");
	THROW_IF_READONLY(*txnLogHandle, "");

	bool isBuffer;
	bool isArrayBuffer;
	NAPI_STATUS_THROWS_ERROR(::napi_is_buffer(env, argv[0], &isBuffer), "Failed to check if log entry data is a Buffer");
	NAPI_STATUS_THROWS_ERROR(::napi_is_arraybuffer(env, argv[0], &isArrayBuffer), "Failed to check if log entry data is an ArrayBuffer");
	if (!isBuffer && !isArrayBuffer) {
		::napi_throw_type_error(env, nullptr, "Invalid log entry, expected a Buffer or ArrayBuffer");
		return nullptr;
	}

	char* data = nullptr;
	size_t size = 0;
	NAPI_STATUS_THROWS_ERROR(::napi_get_buffer_info(env, argv[0], reinterpret_cast<void**>(&data), &size),
		"Failed to get log entry data buffer info");
	if (data == nullptr) {
		::napi_throw_type_error(env, nullptr, "Invalid log entry data, expected a Buffer or ArrayBuffer");
		return nullptr;
	}

	uint64_t transactionId = (*txnLogHandle)->transactionId;
	napi_valuetype type;
	NAPI_STATUS_THROWS_ERROR(::napi_typeof(env, argv[1], &type), "Failed to get log entry transaction id type");
	if (type != napi_undefined) {
		if (type != napi_number) {
			::napi_throw_type_error(env, nullptr, "Invalid argument, transaction id must be a non-negative integer");
			return nullptr;
		}
		if (!rocksdb_js::readTransactionId(env, argv[1], transactionId)) {
			return nullptr;
		}
	} else if (transactionId == 0) {
		::napi_throw_type_error(env, nullptr, "Missing argument, transaction id is required");
		return nullptr;
	}

	try {
		(*txnLogHandle)->addEntry(env, transactionId, data, static_cast<uint32_t>(size));
	} catch (const rocksdb_js::DBException& e) {
		::napi_throw_error(env, e.code(), e.what());
		return nullptr;
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}

	NAPI_RETURN_UNDEFINED();
}

/**
 * Get the size of a sequenced log file.
 */
napi_value TransactionLog::GetLogFileSize(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_LOG_HANDLE("GetLogFileSize");
	uint32_t sequenceNumber = 0;
	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &type));
	if (type == napi_number) {
		NAPI_STATUS_THROWS(::napi_get_value_uint32(env, argv[0], &sequenceNumber));
		if (sequenceNumber == 0) {
			::napi_throw_type_error(env, nullptr, "Expected sequence number to be a positive integer greater than 0");
		}
	} else if (type != napi_undefined) {
		::napi_throw_type_error(env, nullptr, "Expected sequence number to be a number");
	} // if type == napi_undefined, leave sequenceNumber as 0, get all log files

	uint64_t fileSize;
	try {
		fileSize = (*txnLogHandle)->getLogFileSize(sequenceNumber);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, (double)fileSize, &result));
	return result;
}

/**
 * The lowest registered log sequence number greater than the argument, or 0 when
 * there is none. Lets a reader advancing past a purged run land on the next
 * segment that actually exists rather than the bottom of the newest contiguous
 * run, which is what `_findPosition(0)` reports.
 */
napi_value TransactionLog::NextLogId(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_LOG_HANDLE("NextLogId");
	uint32_t sequenceNumber = 0;
	NAPI_STATUS_THROWS(::napi_get_value_uint32(env, argv[0], &sequenceNumber));

	uint32_t nextSequenceNumber;
	try {
		nextSequenceNumber = (*txnLogHandle)->nextSequenceAfter(sequenceNumber);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, nextSequenceNumber, &result));
	return result;
}

/**
 * Return a buffer with the status of the sequenced log file.
 */
napi_value TransactionLog::GetLastCommittedPosition(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetLastCommittedPosition");
	auto lastCommittedPosition = (*txnLogHandle)->getLastCommittedPosition().lock();

	if (!lastCommittedPosition) {
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	auto* hint = new SharedFinalizeHint<LogPosition>(lastCommittedPosition);
	NAPI_STATUS_THROWS(settleFinalizeHint(hint, ::napi_create_external_buffer(env, LOG_POSITION_SIZE, hint->get(), [](napi_env env, void* data, void* hint) { SharedFinalizeHint<LogPosition>::finalize(hint); }, hint, &result)));
	return result;
}

/**
 * Gets the range of the transaction log.
 */
napi_value TransactionLog::GetMemoryMapOfFile(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_LOG_HANDLE("GetMemoryMapOfFile");
	uint32_t sequenceNumber = 0;
	NAPI_STATUS_THROWS(::napi_get_value_uint32(env, argv[0], &sequenceNumber));

	std::shared_ptr<MemoryMap> memoryMap;
	try {
		memoryMap = (*txnLogHandle)->getMemoryMap(sequenceNumber);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	if (!memoryMap) {
		// if memory map is not found (if given a sequence number to a file that doesn't exist), return undefined
		NAPI_RETURN_UNDEFINED();
	}

	if (int delayMs = memoryMapBufferDelayMsFlag().load(std::memory_order_relaxed); delayMs > 0) {
		std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
	}

	// The mapping buffer's finalize hint holds a reference until its backing store is released. For a
	// frozen log the log file keeps only a weak handle, so the buffers are the sole owners and the
	// mapping is unmapped when JS GCs the last of them.
	napi_value result;
	NAPI_STATUS_THROWS(createMemoryMapBuffer(env, memoryMap, &result));
	NAPI_STATUS_THROWS(::napi_type_tag_object(env, result, &READABLE_EXTENT_BUFFER_TAG));

	// A separate shared handle keeps an extracted getter safe after the buffer's
	// finalizer has released its own mapping reference.
	auto readableExtentHandle = std::make_unique<std::shared_ptr<MemoryMap>>(memoryMap);
	napi_value readableExtentExternal;
	NAPI_STATUS_THROWS(::napi_create_external(
		env,
		readableExtentHandle.get(),
		[](napi_env env, void* data, void* hint) {
			delete static_cast<std::shared_ptr<MemoryMap>*>(data);
		},
		nullptr,
		&readableExtentExternal
	));
	readableExtentHandle.release();
	napi_property_descriptor readableExtentProperties[] = {
		{ READABLE_EXTENT_HANDLE, nullptr, nullptr, nullptr,
			nullptr, readableExtentExternal, napi_default, nullptr },
		{ "readableExtent", nullptr, nullptr, GetReadableExtent,
			nullptr, nullptr, napi_default, nullptr },
	};
	NAPI_STATUS_THROWS(::napi_define_properties(
		env, result,
		sizeof(readableExtentProperties) / sizeof(napi_property_descriptor),
		readableExtentProperties
	));

	// at this point, the transaction log file and the mapping buffer have a ref to the memory map

	return result;
}

/**
 * Find the position in the transaction logs with a transaction equal to or greater than the provided timestamp.
 */
napi_value TransactionLog::FindPosition(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_LOG_HANDLE("FindPosition");
	double timestamp = 0;
	NAPI_STATUS_THROWS(::napi_get_value_double(env, argv[0], &timestamp));
	// findPosition() opens lazily-registered segments, and open() throws on a
	// bad header — a C++ exception escaping an N-API callback aborts the process.
	LogPosition position = { 0, 0 };
	try {
		position = (*txnLogHandle)->findPosition(timestamp);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, position.fullPosition, &result));
	return result;
}

/**
 * `_findPosition` for an exact-start lookup. Also writes `[stop, tail, segmentRemovals]` into the
 * Float64Array passed second: the reader may jump from `stop` to `tail` because no entry between
 * them has a timestamp at or below the target (both 0 when nothing can be skipped).
 */
napi_value TransactionLog::FindExactStart(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(2);
	UNWRAP_TRANSACTION_LOG_HANDLE("FindExactStart");
	double timestamp = 0;
	NAPI_STATUS_THROWS(::napi_get_value_double(env, argv[0], &timestamp));
	napi_typedarray_type type = napi_int8_array;
	size_t length = 0;
	void* data = nullptr;
	if (::napi_get_typedarray_info(env, argv[1], &type, &length, &data, nullptr, nullptr) != napi_ok ||
		type != napi_float64_array || length < 3 || data == nullptr) {
		::napi_throw_type_error(env, nullptr, "Expected a Float64Array of at least 3 elements");
		return nullptr;
	}
	LogPosition position = { 0, 0 };
	ExactStartSpan span;
	try {
		position = (*txnLogHandle)->findPosition(timestamp, &span);
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	double* out = static_cast<double*>(data);
	out[0] = span.stop.fullPosition;
	out[1] = span.tail.fullPosition;
	out[2] = static_cast<double>(span.segmentRemovals);
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, position.fullPosition, &result));
	return result;
}

/**
 * The count of removed segments to compare against the one `_findExactStart` reported, read under
 * this log's store lock so a purge in progress is wholly before or after it; -1 when the store is
 * gone, which never matches.
 */
napi_value TransactionLog::SegmentRemovals(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("SegmentRemovals");
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, (*txnLogHandle)->segmentRemovals(), &result));
	return result;
}

/**
 * Get the last flushed position from the txn.state file.
 */
napi_value TransactionLog::GetLastFlushed(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetLastFlushed");
	LogPosition position = (*txnLogHandle)->getLastFlushed();
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_double(env, position.fullPosition, &result));
	return result;
}

/**
 * Get the name of the transaction log store for this log.
 */
napi_value TransactionLog::GetName(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetName");
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, (*txnLogHandle)->logName.c_str(), (*txnLogHandle)->logName.size(), &result));
	return result;
}

/**
 * Get the path to the transaction log store for this log.
 */
napi_value TransactionLog::GetPath(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetPath");
	auto store = (*txnLogHandle)->store.lock();
	if (store) {
		const auto path = store->displayPath.string();
		napi_value result;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, path.c_str(), path.size(), &result));
		return result;
	}
	NAPI_RETURN_UNDEFINED();
}

// Sets a numeric property on `obj`. All transaction log stat values are exposed
// as JS numbers (doubles), which is what JS uses internally anyway and avoids
// any 2^53-boundary surprises with large byte counters.
#define SET_STAT(obj, key, value) \
	do { \
		napi_value _statValue; \
		NAPI_STATUS_THROWS(::napi_create_double(env, static_cast<double>(value), &_statValue)); \
		NAPI_STATUS_THROWS(::napi_set_named_property(env, obj, key, _statValue)); \
	} while (0)

// Builds a `{ sequence, offset }` object for a log position.
static napi_value buildPositionObject(napi_env env, const LogPosition& position) {
	napi_value obj;
	NAPI_STATUS_THROWS(::napi_create_object(env, &obj));
	SET_STAT(obj, "sequence", position.logSequenceNumber);
	SET_STAT(obj, "offset", position.positionInLogFile);
	return obj;
}

/**
 * Returns `{ endPosition, transaction }`: the committed head and the last transaction a query
 * returns before it. See TransactionLogStore::getLastCommitted() for the locks it takes.
 */
napi_value TransactionLog::GetLastCommitted(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetLastCommitted");

	LastCommitted committed;
	try {
		if (!(*txnLogHandle)->getLastCommitted(committed)) {
			NAPI_RETURN_UNDEFINED();
		}
	} catch (const std::exception& e) {
		// seeding the head reads txn.state
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "endPosition", buildPositionObject(env, committed.end)));
	napi_value transaction;
	if (committed.transaction) {
		NAPI_STATUS_THROWS(::napi_create_object(env, &transaction));
		NAPI_STATUS_THROWS(::napi_set_named_property(env, transaction, "startPosition", buildPositionObject(env, committed.transaction.start)));
		SET_STAT(transaction, "timestamp", committed.transaction.timestamp);
	} else {
		NAPI_STATUS_THROWS(::napi_get_undefined(env, &transaction));
	}
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "transaction", transaction));
	return result;
}

/**
 * Returns a detailed statistics snapshot for this transaction log store,
 * including memory (memory-map + overlay) usage, file/transaction gauges,
 * purge/retention gauges, and lifetime counters.
 */
napi_value TransactionLog::GetStats(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetStats");

	TransactionLogStoreStats s;
	if (!(*txnLogHandle)->collectStats(s)) {
		// database closed / store unresolvable
		NAPI_RETURN_UNDEFINED();
	}

	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));

	napi_value name;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, s.name.c_str(), s.name.size(), &name));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "name", name));
	napi_value path;
	NAPI_STATUS_THROWS(::napi_create_string_utf8(env, s.path.c_str(), s.path.size(), &path));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "path", path));

	SET_STAT(result, "fileCount", s.fileCount);
	SET_STAT(result, "currentSequenceNumber", s.currentSequenceNumber);
	SET_STAT(result, "oldestSequenceNumber", s.oldestSequenceNumber);
	SET_STAT(result, "totalSizeBytes", s.totalSizeBytes);
	SET_STAT(result, "currentFileSize", s.currentFileSize);
	SET_STAT(result, "pendingTransactions", s.pendingTransactions);
	SET_STAT(result, "uncommittedTransactions", s.uncommittedTransactions);
	SET_STAT(result, "replayGapBytes", s.replayGapBytes);

	// memory
	napi_value memory;
	NAPI_STATUS_THROWS(::napi_create_object(env, &memory));
	SET_STAT(memory, "mappedBytes", s.mappedBytes);
	SET_STAT(memory, "overlayBytes", s.overlayBytes);
	SET_STAT(memory, "activeMaps", s.activeMaps);
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "memory", memory));

	// positions
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "nextLogPosition", buildPositionObject(env, s.nextLogPosition)));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "lastFlushedPosition", buildPositionObject(env, s.lastFlushedPosition)));
	if (s.hasLastCommittedPosition) {
		NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "lastCommittedPosition", buildPositionObject(env, s.lastCommittedPosition)));
	} else {
		napi_value nullValue;
		NAPI_STATUS_THROWS(::napi_get_null(env, &nullValue));
		NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "lastCommittedPosition", nullValue));
	}
	if (s.lastCommittedTransaction) {
		napi_value transaction = buildPositionObject(env, s.lastCommittedTransaction.start);
		SET_STAT(transaction, "timestamp", s.lastCommittedTransaction.timestamp);
		NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "lastCommittedTransaction", transaction));
	}

	// purge / retention gauges
	napi_value purge;
	NAPI_STATUS_THROWS(::napi_create_object(env, &purge));
	SET_STAT(purge, "oldestFileAgeMs", s.oldestFileAgeMs);
	SET_STAT(purge, "purgeableFiles", s.purgeableFiles);
	SET_STAT(purge, "retainedUnflushedFiles", s.retainedUnflushedFiles);
	SET_STAT(purge, "retentionPins", s.retentionPins);
	SET_STAT(purge, "lastPurgeMs", s.lastPurgeMs);
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "purge", purge));

	// lifetime totals
	napi_value totals;
	NAPI_STATUS_THROWS(::napi_create_object(env, &totals));
	SET_STAT(totals, "transactionsWritten", s.transactionsWritten);
	SET_STAT(totals, "entriesWritten", s.entriesWritten);
	SET_STAT(totals, "bytesWritten", s.bytesWritten);
	SET_STAT(totals, "rotations", s.rotations);
	SET_STAT(totals, "filesPurged", s.filesPurged);
	SET_STAT(totals, "bytesPurged", s.bytesPurged);
	SET_STAT(totals, "purgeRuns", s.purgeRuns);
	SET_STAT(totals, "databaseFlushes", s.databaseFlushes);
	SET_STAT(totals, "writeFailures", s.writeFailures);
	SET_STAT(totals, "abortsMarked", s.abortsMarked);
	SET_STAT(totals, "abortMarkFailures", s.abortMarkFailures);
	SET_STAT(totals, "watermarkPinnedUs", s.watermarkPinnedUs);
	SET_STAT(totals, "pinnedTransactions", s.pinnedTransactions);
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "totals", totals));

	// config
	napi_value config;
	NAPI_STATUS_THROWS(::napi_create_object(env, &config));
	SET_STAT(config, "maxFileSize", s.maxFileSize);
	SET_STAT(config, "retentionMs", s.retentionMs);
	SET_STAT(config, "maxAgeThreshold", s.maxAgeThreshold);
	napi_value policyRecorded;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, s.policyRecorded, &policyRecorded));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, config, "policyRecorded", policyRecorded));
	napi_value retentionHold;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, s.retentionHold, &retentionHold));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, config, "retentionHold", retentionHold));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "config", config));

	return result;
}

static napi_value createPurgeWatermark(napi_env env, const TransactionLogStore::PurgeWatermark& watermark) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_object(env, &result));
	napi_value known;
	NAPI_STATUS_THROWS(::napi_get_boolean(env, watermark.known, &known));
	NAPI_STATUS_THROWS(::napi_set_named_property(env, result, "known", known));
	if (watermark.known) {
		SET_STAT(result, "purgedThrough", watermark.purgedThrough);
	}
	return result;
}

napi_value TransactionLog::GetPurgeWatermark(napi_env env, napi_callback_info info) {
	NAPI_METHOD();
	UNWRAP_TRANSACTION_LOG_HANDLE("GetPurgeWatermark");
	return createPurgeWatermark(env, (*txnLogHandle)->getPurgeWatermark());
}

/**
 * Makes an unknown purge watermark known at a baseline the caller vouches for, when the log can prove
 * every deletion since its record began was recorded.
 *
 * @example
 * ```typescript
 * const log = db.useLog('foo');
 * const watermark = log.setPurgeBaseline(boundOfDeletionsBeforeTheRecord);
 * ```
 */
napi_value TransactionLog::SetPurgeBaseline(napi_env env, napi_callback_info info) {
	NAPI_METHOD_ARGV(1);
	UNWRAP_TRANSACTION_LOG_HANDLE("SetPurgeBaseline");
	THROW_IF_READONLY(*txnLogHandle, "");

	napi_valuetype type;
	NAPI_STATUS_THROWS(::napi_typeof(env, argv[0], &type));
	double baseline = 0;
	if (type == napi_number) {
		NAPI_STATUS_THROWS(::napi_get_value_double(env, argv[0], &baseline));
	}
	if (type != napi_number || !std::isfinite(baseline) || baseline < 0) {
		::napi_throw_type_error(env, nullptr, "Purge baseline must be a finite number at or above 0");
		return nullptr;
	}

	TransactionLogStore::PurgeWatermark watermark;
	try {
		watermark = (*txnLogHandle)->setPurgeBaseline(baseline);
	} catch (const rocksdb_js::DBException& e) {
		::napi_throw_error(env, e.code(), e.what());
		return nullptr;
	} catch (const std::exception& e) {
		::napi_throw_error(env, nullptr, e.what());
		return nullptr;
	}
	return createPurgeWatermark(env, watermark);
}

/**
 * Initializes the `NativeTransactionLog` JavaScript class.
 */
void TransactionLog::Init(napi_env env, napi_value exports) {
	napi_property_descriptor properties[] = {
		{ "addEntry", nullptr, AddEntry, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "equals", nullptr, Equals, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getLogFileSize", nullptr, GetLogFileSize, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "path", nullptr, nullptr, GetPath, nullptr, nullptr, napi_default, nullptr },
		{ "name", nullptr, nullptr, GetName, nullptr, nullptr, napi_default, nullptr },
		{ "getLastCommitted", nullptr, GetLastCommitted, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getStats", nullptr, GetStats, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "getPurgeWatermark", nullptr, GetPurgeWatermark, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "setPurgeBaseline", nullptr, SetPurgeBaseline, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_findPosition", nullptr, FindPosition, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_findExactStart", nullptr, FindExactStart, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_segmentRemovals", nullptr, SegmentRemovals, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_nextLogId", nullptr, NextLogId, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_getLastCommittedPosition", nullptr, GetLastCommittedPosition, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_getMemoryMapOfFile", nullptr, GetMemoryMapOfFile, nullptr, nullptr, nullptr, napi_default, nullptr },
		{ "_getLastFlushed", nullptr, GetLastFlushed, nullptr, nullptr, nullptr, napi_default, nullptr }
	};

	auto className = "TransactionLog";
	constexpr size_t len = sizeof("TransactionLog") - 1;

	napi_ref exportsRef;
	NAPI_STATUS_THROWS_VOID(::napi_create_reference(env, exports, 1, &exportsRef));

	napi_value ctor;
	NAPI_STATUS_THROWS_VOID(::napi_define_class(
		env,
		className,                   // className
		len,                         // length of class name
		TransactionLog::Constructor, // constructor
		(void*)exportsRef,           // constructor arg
		sizeof(properties) / sizeof(napi_property_descriptor), // number of properties
		properties,                  // properties array
		&ctor                        // [out] constructor
	));

	NAPI_STATUS_THROWS_VOID(::napi_set_named_property(env, exports, className, ctor));
}

} // namespace rocksdb_js
