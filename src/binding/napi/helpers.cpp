#include <chrono>
#include <cmath>
#include <cinttypes>
#include <cstdarg>
#include <ctime>
#include <functional>
#include <limits>
#include <node_api.h>
#include <string>
#include <sstream>
#include <thread>
#include <unordered_set>
#include "core/debug.h"
#include "core/exception.h"
#include "napi/async.h"
#include "napi/helpers.h"
#include "napi/macros.h"
#include "rocksdb/utilities/options_util.h"

namespace rocksdb_js {

void debugLogNapiValue(napi_env env, napi_value value, uint16_t indent, bool isObject) {
	napi_valuetype type;
	if (indent > 5 || ::napi_typeof(env, value, &type) != napi_ok) {
		return;
	}

	if (!isObject) {
		for (uint16_t i = 0; i < indent; i++) {
			fprintf(stderr, "  ");
		}
	}

	switch (type) {
		case napi_undefined: fprintf(stderr, "undefined"); break;
		case napi_null: fprintf(stderr, "null"); break;
		case napi_boolean: {
			bool result;
			NAPI_STATUS_THROWS_VOID(::napi_get_value_bool(env, value, &result));
			if (result) {
				fprintf(stderr, "true");
			} else {
				fprintf(stderr, "false");
			}
			break;
		}
		case napi_number: {
			double result;
			NAPI_STATUS_THROWS_VOID(::napi_get_value_double(env, value, &result));
			fprintf(stderr, "%f", result);
			break;
		}
		case napi_string: {
			char buffer[1024];
			size_t result;
			NAPI_STATUS_THROWS_VOID(::napi_get_value_string_utf8(env, value, buffer, sizeof(buffer), &result));
			fprintf(stderr, "\"%s\"", buffer);
			break;
		}
		case napi_function:
		case napi_symbol: {
			napi_value toStringFn;
			NAPI_STATUS_THROWS_VOID(::napi_get_named_property(env, value, "toString", &toStringFn));

			napi_value resultValue;
			NAPI_STATUS_THROWS_VOID(::napi_call_function(env, value, toStringFn, 0, nullptr, &resultValue));

			char buffer[128];
			size_t result;
			NAPI_STATUS_THROWS_VOID(::napi_get_value_string_utf8(env, resultValue, buffer, sizeof(buffer), &result));

			fprintf(stderr, "%s", buffer);
			break;
		}
		case napi_object: {
			bool isArray;
			NAPI_STATUS_THROWS_VOID(::napi_is_array(env, value, &isArray));
			if (isArray) {
				uint32_t length;
				NAPI_STATUS_THROWS_VOID(::napi_get_array_length(env, value, &length));

				fprintf(stderr, "[");
				if (length > 0) {
					fprintf(stderr, "\n");
					for (uint32_t i = 0; i < length; i++) {
						napi_value element;
						NAPI_STATUS_THROWS_VOID(::napi_get_element(env, value, i, &element));
						debugLogNapiValue(env, element, indent + 1);
						if (i < length - 1) {
							fprintf(stderr, ", // %u\n", i);
						} else {
							fprintf(stderr, "  // %u\n", i);
						}
					}
				}
				fprintf(stderr, "]");
			} else {
				napi_value properties;
				NAPI_STATUS_THROWS_VOID(::napi_get_property_names(env, value, &properties));
				uint32_t length;
				NAPI_STATUS_THROWS_VOID(::napi_get_array_length(env, properties, &length));

				fprintf(stderr, "{");
				if (length > 0) {
					fprintf(stderr, "\n");
					for (uint32_t i = 0; i < length; i++) {
						napi_value propertyName;
						NAPI_STATUS_THROWS_VOID(::napi_get_element(env, properties, i, &propertyName));

						char nameBuffer[1024];
						size_t nameLength;
						NAPI_STATUS_THROWS_VOID(::napi_get_value_string_utf8(env, propertyName, nameBuffer, sizeof(nameBuffer), &nameLength));

						napi_value propertyValue;
						NAPI_STATUS_THROWS_VOID(::napi_get_property(env, value, propertyName, &propertyValue));

						for (uint16_t j = 0; j < indent; j++) {
							fprintf(stderr, "  ");
						}
						fprintf(stderr, "  %s: ", nameBuffer);
						debugLogNapiValue(env, propertyValue, indent + 1, true);
						if (i < length - 1) {
							fprintf(stderr, ",");
						}
						fprintf(stderr, "\n");
					}
				}

				for (uint16_t i = 0; i < indent; i++) {
					fprintf(stderr, "  ");
				}
				fprintf(stderr, "}");
			}
			break;
		}
		case napi_external: fprintf(stderr, "[external]"); break;
		case napi_bigint: {
			int64_t result;
			bool lossless;
			NAPI_STATUS_THROWS_VOID(::napi_get_value_bigint_int64(env, value, &result, &lossless));
			if (lossless) {
				fprintf(stderr, "%" PRId64, result);
			} else {
				fprintf(stderr, "%" PRId64 " (lossy)", result);
			}
			break;
		}
		default: fprintf(stderr, "[unknown]");
	}

	if (!isObject) {
		fprintf(stderr, "\n");
	}
}

napi_status getKeyFromProperty(
	napi_env env,
	napi_value obj,
	const char* prop,
	const char* errorMsg,
	const char*& keyStr,
	uint32_t& start,
	uint32_t& end
) {
	napi_value value;
	NAPI_STATUS_THROWS_RVAL(::napi_get_named_property(env, obj, prop, &value), napi_invalid_arg);

	bool has = false;
	NAPI_STATUS_THROWS_RVAL(::napi_has_named_property(env, obj, prop, &has), napi_invalid_arg);
	if (!has) {
		return napi_ok;
	}

	napi_valuetype valueType;
	NAPI_STATUS_THROWS_RVAL(::napi_typeof(env, value, &valueType), napi_invalid_arg);
	if (valueType == napi_undefined) {
		return napi_ok;
	}

	bool isBuffer;
	NAPI_STATUS_THROWS_RVAL(::napi_is_buffer(env, value, &isBuffer), napi_invalid_arg);
	if (!isBuffer) {
		::napi_throw_error(env, nullptr, errorMsg);
		return napi_invalid_arg;
	}

	size_t length = 0;
	keyStr = rocksdb_js::getNapiBufferFromArg(env, value, start, end, length, errorMsg);

	return napi_ok;
}

std::string getNapiExtendedError(napi_env env, napi_status& status, const char* errorMsg) {
	if (errorMsg) {
		return std::string(errorMsg);
	}

	const napi_extended_error_info* error;
	if (::napi_get_last_error_info(env, &error) == napi_ok && error->error_message) {
		return std::string(error->error_message);
	}

	const char* errorStr = "unknown error";
	switch (status) {
		case napi_ok: errorStr = "No error"; break;
		case napi_invalid_arg: errorStr = "Invalid argument"; break;
		case napi_object_expected: errorStr = "An object was expected"; break;
		case napi_string_expected: errorStr = "A string was expected"; break;
		case napi_name_expected: errorStr = "A string or symbol was expected"; break;
		case napi_function_expected: errorStr = "A function was expected"; break;
		case napi_number_expected: errorStr = "A number was expected"; break;
		case napi_boolean_expected: errorStr = "A boolean was expected"; break;
		case napi_array_expected: errorStr = "An array was expected"; break;
		case napi_generic_failure: errorStr = "Unknown failure"; break;
		case napi_pending_exception: errorStr = "An exception is pending"; break;
		case napi_cancelled: errorStr = "The async work item was cancelled"; break;
		case napi_escape_called_twice: errorStr = "napi_escape_handle already called on scope"; break;
		case napi_handle_scope_mismatch: errorStr = "Invalid handle scope usage"; break;
		case napi_callback_scope_mismatch: errorStr = "Invalid callback scope usage"; break;
		case napi_queue_full: errorStr = "Thread-safe function queue is full"; break;
		case napi_closing: errorStr = "Thread-safe function handle is closing"; break;
		case napi_bigint_expected: errorStr = "A bigint was expected"; break;
		case napi_date_expected: errorStr = "A date was expected"; break;
		case napi_arraybuffer_expected: errorStr = "An arraybuffer was expected"; break;
		case napi_detachable_arraybuffer_expected: errorStr = "A detachable arraybuffer was expected"; break;
		case napi_would_deadlock: errorStr = "Main thread would deadlock"; break;
		case napi_no_external_buffers_allowed: errorStr = "External buffers are not allowed"; break;
		case napi_cannot_run_js: errorStr = "Cannot run JavaScript"; break;
	}
	return std::string(errorStr);
}

rocksdb::Status createRocksDBColumnFamilies(
	const std::shared_ptr<rocksdb::DB> db,
	const std::vector<std::string>& names,
	const rocksdb::ColumnFamilyOptions& cfOptions,
	bool batch,
	std::vector<std::shared_ptr<rocksdb::ColumnFamilyHandle>>& created
) {
	created.reserve(created.size() + names.size());
	if (batch) {
		std::vector<std::unique_ptr<rocksdb::ColumnFamilyHandle>> owned;
		owned.reserve(names.size());
		std::vector<rocksdb::ColumnFamilyHandle*> handles;
		handles.reserve(names.size());
		rocksdb::Status status;
		try {
			status = db->CreateColumnFamilies(cfOptions, names, &handles);
		} catch (...) {
			for (rocksdb::ColumnFamilyHandle* handle : handles) {
				delete handle;
			}
			throw;
		}
		for (rocksdb::ColumnFamilyHandle* handle : handles) {
			if (handle) {
				owned.emplace_back(handle);
			}
		}
		// A shared_ptr that fails to allocate leaves its unique_ptr owning the handle.
		for (std::unique_ptr<rocksdb::ColumnFamilyHandle>& handle : owned) {
			created.emplace_back(std::move(handle));
		}
		return status;
	}
	for (const std::string& name : names) {
		rocksdb::ColumnFamilyHandle* handle = nullptr;
		rocksdb::Status status;
		try {
			status = db->CreateColumnFamily(cfOptions, name, &handle);
		} catch (...) {
			if (handle) {
				db->DestroyColumnFamilyHandle(handle);
			}
			throw;
		}
		if (!status.ok()) {
			if (handle) {
				db->DestroyColumnFamilyHandle(handle);
			}
			return status;
		}
		created.emplace_back(handle);
	}
	return rocksdb::Status::OK();
}

rocksdb::Status saveOptionsFile(const std::shared_ptr<rocksdb::DB>& db) {
	rocksdb::ColumnFamilyHandle* column = db->DefaultColumnFamily();
	rocksdb::Status status = db->SetOptions(column, { { "report_bg_io_stats", "true" } });
	// A failed write still installs the value, and restoring it is then a second save.
	if (!status.ok() && !db->GetOptions(column).report_bg_io_stats) {
		return status;
	}
	return db->SetOptions(column, { { "report_bg_io_stats", "false" } });
}

std::vector<std::string> columnFamiliesToCreate(
	const std::string& name,
	const std::vector<std::string>& extras,
	const std::function<bool(const std::string&)>& isMissing
) {
	std::vector<std::string> names;
	if (isMissing(name)) {
		names.push_back(name);
	}
	if (extras.empty()) {
		return names;
	}
	std::unordered_set<std::string> seen{ name };
	for (const std::string& extra : extras) {
		if (seen.insert(extra).second && isMissing(extra)) {
			names.push_back(extra);
		}
	}
	return names;
}

static const char* errorCodeStrings[] = {
	"ERR_UNKNOWN",
	"ERR_NOT_FOUND",
	"ERR_CORRUPTION",
	"ERR_NOT_SUPPORTED",
	"ERR_INVALID_ARGUMENT",
	"ERR_IO_ERROR",
	"ERR_MERGE_IN_PROGRESS",
	"ERR_INCOMPLETE",
	"ERR_SHUTDOWN_IN_PROGRESS",
	"ERR_TIMED_OUT",
	"ERR_ABORTED",
	"ERR_BUSY",
	"ERR_EXPIRED",
	"ERR_TRY_AGAIN",
	"ERR_COMPACTION_TOO_LARGE",
	"ERR_COLUMN_FAMILY_DROPPED"
};

// Some runtimes replace a pending exception, so synthesize one only when none is set.
static void takeFailedCallException(napi_env env, napi_status status, napi_value& error) {
	// Read the extended error before any other N-API call resets the last-error info.
	std::string errorStr = getNapiExtendedError(env, status, nullptr);
	bool pending = false;
	::napi_is_exception_pending(env, &pending);
	if (!pending) {
		::napi_throw_error(env, nullptr, errorStr.c_str());
	}
	::napi_get_and_clear_last_exception(env, &error);
}

#define NAPI_STATUS_TAKES_ERROR(call) \
	do { \
		napi_status napiStatus_ = (call); \
		if (napiStatus_ != napi_ok) { \
			takeFailedCallException(env, napiStatus_, error); \
			return; \
		} \
	} while (0)

void createRocksDBError(napi_env env, rocksdb::Status status, const char* msg, napi_value& error) {
	assertJavaScriptMayRun();
	ROCKSDB_STATUS_FORMAT_ERROR(status, msg);

	napi_value global;
	napi_value objectCtor;
	napi_value objectCreateFn;
	napi_value errorCtor;
	napi_value errorProto;
	napi_value errorCode;
	napi_value errorMsg;

	NAPI_STATUS_TAKES_ERROR(::napi_get_global(env, &global));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, global, "Object", &objectCtor));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, objectCtor, "create", &objectCreateFn));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, global, "Error", &errorCtor));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, errorCtor, "prototype", &errorProto));

	const char* codeStr;
	switch (status.code()) {
		case rocksdb::Status::Code::kNotFound: codeStr = errorCodeStrings[1]; break;
		case rocksdb::Status::Code::kCorruption: codeStr = errorCodeStrings[2]; break;
		case rocksdb::Status::Code::kNotSupported: codeStr = errorCodeStrings[3]; break;
		case rocksdb::Status::Code::kInvalidArgument: codeStr = errorCodeStrings[4]; break;
		case rocksdb::Status::Code::kIOError: codeStr = errorCodeStrings[5]; break;
		case rocksdb::Status::Code::kMergeInProgress: codeStr = errorCodeStrings[6]; break;
		case rocksdb::Status::Code::kIncomplete: codeStr = errorCodeStrings[7]; break;
		case rocksdb::Status::Code::kShutdownInProgress: codeStr = errorCodeStrings[8]; break;
		case rocksdb::Status::Code::kTimedOut: codeStr = errorCodeStrings[9]; break;
		case rocksdb::Status::Code::kAborted: codeStr = errorCodeStrings[10]; break;
		case rocksdb::Status::Code::kBusy: codeStr = errorCodeStrings[11]; break;
		case rocksdb::Status::Code::kExpired: codeStr = errorCodeStrings[12]; break;
		case rocksdb::Status::Code::kTryAgain: codeStr = errorCodeStrings[13]; break;
		case rocksdb::Status::Code::kCompactionTooLarge: codeStr = errorCodeStrings[14]; break;
		case rocksdb::Status::Code::kColumnFamilyDropped: codeStr = errorCodeStrings[15]; break;
		default: codeStr = errorCodeStrings[0]; break;
	}
	NAPI_STATUS_TAKES_ERROR(::napi_create_string_utf8(env, codeStr, NAPI_AUTO_LENGTH, &errorCode));

	NAPI_STATUS_TAKES_ERROR(::napi_create_string_utf8(env, errorStr.c_str(), errorStr.size(), &errorMsg));

	napi_value createArgs[1] = { errorProto };
	NAPI_STATUS_TAKES_ERROR(::napi_call_function(env, objectCtor, objectCreateFn, 1, createArgs, &error));
	NAPI_STATUS_TAKES_ERROR(::napi_set_named_property(env, error, "code", errorCode));
	NAPI_STATUS_TAKES_ERROR(::napi_set_named_property(env, error, "message", errorMsg));
}

void createJSError(napi_env env, const char* code, const char* message, napi_value& error) {
	assertJavaScriptMayRun();
	napi_value global;
	napi_value objectCtor;
	napi_value objectCreateFn;
	napi_value errorCtor;
	napi_value errorProto;
	napi_value errorCode;
	napi_value errorMsg;

	NAPI_STATUS_TAKES_ERROR(::napi_get_global(env, &global));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, global, "Object", &objectCtor));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, objectCtor, "create", &objectCreateFn));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, global, "Error", &errorCtor));
	NAPI_STATUS_TAKES_ERROR(::napi_get_named_property(env, errorCtor, "prototype", &errorProto));

	NAPI_STATUS_TAKES_ERROR(::napi_create_string_utf8(env, code, NAPI_AUTO_LENGTH, &errorCode));
	NAPI_STATUS_TAKES_ERROR(::napi_create_string_utf8(env, message, NAPI_AUTO_LENGTH, &errorMsg));

	napi_value createArgs[1] = { errorProto };
	NAPI_STATUS_TAKES_ERROR(::napi_call_function(env, objectCtor, objectCreateFn, 1, createArgs, &error));
	NAPI_STATUS_TAKES_ERROR(::napi_set_named_property(env, error, "code", errorCode));
	NAPI_STATUS_TAKES_ERROR(::napi_set_named_property(env, error, "message", errorMsg));
}

const char* getNapiBufferFromArg(
	napi_env env,
	napi_value arg,
	uint32_t& start,
	uint32_t& end,
	size_t& length,
	const char* errorMsg
) {
	char* data = nullptr;

	start = 0;
	end = 0;
	length = 0;

	bool isBuffer;
	NAPI_STATUS_THROWS(::napi_is_buffer(env, arg, &isBuffer));
	if (!isBuffer) {
		::napi_throw_error(env, nullptr, errorMsg);
		return nullptr;
	}

	NAPI_STATUS_THROWS(::napi_get_buffer_info(env, arg, reinterpret_cast<void**>(&data), &length));

	bool hasStart;
	napi_value startValue;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, arg, "start", &hasStart));
	if (hasStart) {
		NAPI_STATUS_THROWS(::napi_get_named_property(env, arg, "start", &startValue));
		NAPI_STATUS_THROWS(::napi_get_value_uint32(env, startValue, &start));
	}

	bool hasEnd;
	napi_value endValue;
	NAPI_STATUS_THROWS(::napi_has_named_property(env, arg, "end", &hasEnd));
	if (hasEnd) {
		NAPI_STATUS_THROWS(::napi_get_named_property(env, arg, "end", &endValue));
		NAPI_STATUS_THROWS(::napi_get_value_uint32(env, endValue, &end));
	} else {
		end = length;
	}

	RANGE_CHECK(start > end, "Buffer start greater than end (start=" << start << ", end=" << end << ")", nullptr);
	RANGE_CHECK(start > length, "Buffer start greater than length (start=" << start << ", length=" << length << ")", nullptr);
	RANGE_CHECK(end > length, "Buffer end greater than length (end=" << end << ", length=" << length << ")", nullptr);

	if (data == nullptr) {
		return "";
	}

	return data;
}

bool getSliceFromArg(napi_env env, napi_value arg, rocksdb::Slice& result, char* defaultBuffer, const char* errorMsg) {
	int32_t length;
	char* data;
	// The arg is either a number (a length into the shared default key buffer) or
	// a Buffer (its own data). Branch on the explicit type rather than on whether
	// napi_get_value_int32 fails for a Buffer: that error behaviour is not
	// portable — Node returns napi_number_expected for a Buffer, but Deno (and Bun
	// on Windows) coerce the Buffer to a number and return napi_ok, which would
	// silently take the default-buffer branch with a bogus length and read the
	// wrong key.
	napi_valuetype argType;
	NAPI_STATUS_THROWS_RVAL(::napi_typeof(env, arg, &argType), false);
	if (argType == napi_number) {
		NAPI_STATUS_THROWS_RVAL(::napi_get_value_int32(env, arg, &length), false);
		data = defaultBuffer;
	} else {
		bool isBuffer;
		NAPI_STATUS_THROWS_RVAL(::napi_is_buffer(env, arg, &isBuffer), false);
		if (!isBuffer) {
			::napi_throw_error(env, nullptr, errorMsg);
			return false;
		}
		size_t bufferLength;
		NAPI_STATUS_THROWS_RVAL(::napi_get_buffer_info(env, arg, reinterpret_cast<void**>(&data), &bufferLength), false);
		length = static_cast<int32_t>(bufferLength);
	}
	result = rocksdb::Slice(data, length);
	return true;
}

bool readTransactionId(napi_env env, napi_value value, uint64_t& transactionId) {
	double raw;
	if (::napi_get_value_double(env, value, &raw) != napi_ok) {
		::napi_throw_type_error(env, nullptr, "Invalid argument, transaction id must be a non-negative integer");
		return false;
	}
	// Past MAX_SAFE_INTEGER doubles stop representing consecutive integers, so
	// two ids could collide in the registry.
	if (raw != std::trunc(raw) || raw < 0.0 || raw > 9007199254740991.0) {
		::napi_throw_type_error(env, nullptr, "Invalid argument, transaction id must be a non-negative integer no greater than Number.MAX_SAFE_INTEGER");
		return false;
	}
	transactionId = static_cast<uint64_t>(raw);
	return true;
}

} // namespace rocksdb_js
