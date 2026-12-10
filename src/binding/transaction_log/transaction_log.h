#ifndef __TRANSACTION_LOG_H__
#define __TRANSACTION_LOG_H__

#include <node_api.h>

namespace rocksdb_js {

/**
 * The `NativeTransactionLog` JavaScript class implementation.
 */
struct TransactionLog final {
	static napi_value Constructor(napi_env env, napi_callback_info info);
	static napi_value AddEntry(napi_env env, napi_callback_info info);
	static napi_value Equals(napi_env env, napi_callback_info info);
	static napi_value FindPosition(napi_env env, napi_callback_info info);
	static napi_value FindExactStart(napi_env env, napi_callback_info info);
	static napi_value SegmentRemovals(napi_env env, napi_callback_info info);
	static napi_value GetLastCommittedPosition(napi_env env, napi_callback_info info);
	static napi_value GetLastCommitted(napi_env env, napi_callback_info info);
	static napi_value GetLastFlushed(napi_env env, napi_callback_info info);
	static napi_value GetLogFileSize(napi_env env, napi_callback_info info);
	static napi_value NextLogId(napi_env env, napi_callback_info info);
	static napi_value GetMemoryMapOfFile(napi_env env, napi_callback_info info);
	static napi_value GetName(napi_env env, napi_callback_info info);
	static napi_value GetPath(napi_env env, napi_callback_info info);
	static napi_value GetStats(napi_env env, napi_callback_info info);
	static napi_value GetPurgeWatermark(napi_env env, napi_callback_info info);
	static napi_value SetPurgeBaseline(napi_env env, napi_callback_info info);

	static bool SupportsSharedMemoryMaps();

	static void Init(napi_env env, napi_value exports);
};

} // namespace rocksdb_js

#endif
