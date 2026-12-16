#include <node_api.h>
#include <math.h>
#include <string.h>
#include "rocksdb_js_record_filter.h"

/*
 * A provider the dynamic loader really unloads when the last env using it exits. That takes plain
 * C: macOS keeps any image with thread-local storage mapped, and glibc keeps one that defines
 * unique symbols, as C++ templates do. Its filter removes every key that starts with "dead".
 */
static double removable_after(void* ctx, const uint8_t* key, size_t key_len, const uint8_t* value, size_t value_len) {
	const char* prefix = (const char*)ctx;
	const size_t prefix_len = strlen(prefix);
	(void)value;
	(void)value_len;
	return key_len >= prefix_len && memcmp(key, prefix, prefix_len) == 0 ? 0 : INFINITY;
}

static rocksdb_js_record_filter_v1 dead_keys = { ROCKSDB_JS_RECORD_FILTER_ABI_VERSION, 0, "dead", removable_after };

static napi_value filter(napi_env env, napi_callback_info info) {
	static const napi_type_tag tag = { ROCKSDB_JS_RECORD_FILTER_TAG_LOWER, ROCKSDB_JS_RECORD_FILTER_TAG_UPPER };
	napi_value result;
	(void)info;
	if (napi_create_external(env, &dead_keys, NULL, NULL, &result) != napi_ok ||
		napi_type_tag_object(env, result, &tag) != napi_ok) {
		napi_throw_error(env, NULL, "Could not create the record filter external");
		return NULL;
	}
	return result;
}

NAPI_MODULE_INIT() {
	napi_value fn;
	if (napi_create_function(env, "filter", NAPI_AUTO_LENGTH, filter, NULL, &fn) == napi_ok) {
		napi_set_named_property(env, exports, "filter", fn);
	}
	return exports;
}
