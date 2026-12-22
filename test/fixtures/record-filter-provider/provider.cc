#include <node_api.h>
#include <atomic>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include "header_rules.h"

extern "C" {
#include "rocksdb_js_record_filter.h"
}

namespace {

constexpr napi_type_tag RECORD_FILTER_TAG = {
	ROCKSDB_JS_RECORD_FILTER_TAG_LOWER,
	ROCKSDB_JS_RECORD_FILTER_TAG_UPPER
};

enum class Mode {
	Header,
	Constant,
	KeyPrefix
};

struct ProviderFilter {
	rocksdb_js_record_filter_v1 filter{};
	Mode mode = Mode::Header;
	header_rules rules{};
	// What Constant returns for every value, and KeyPrefix for a key with the prefix.
	double deadline = 0;
	std::string keyPrefix;

	std::atomic<uint64_t> calls{ 0 };
	std::atomic<uint64_t> collected{ 0 };
	std::atomic<uint64_t> emptyValues{ 0 };
	std::atomic<int> inFlight{ 0 };
	std::atomic<int> maxConcurrent{ 0 };
	std::mutex threadsMutex;
	std::set<std::thread::id> threads;
};

double removableAfter(void* ctx, const uint8_t* key, size_t keyLength, const uint8_t* value, size_t valueLength) {
	auto* filter = static_cast<ProviderFilter*>(ctx);

	thread_local const ProviderFilter* countedFor = nullptr;
	if (countedFor != filter) {
		countedFor = filter;
		std::lock_guard<std::mutex> lock(filter->threadsMutex);
		filter->threads.insert(std::this_thread::get_id());
	}
	filter->calls.fetch_add(1, std::memory_order_relaxed);
	if (valueLength == 0) {
		filter->emptyValues.fetch_add(1, std::memory_order_relaxed);
	}
	const int concurrent = filter->inFlight.fetch_add(1) + 1;
	int seen = filter->maxConcurrent.load(std::memory_order_relaxed);
	while (concurrent > seen && !filter->maxConcurrent.compare_exchange_weak(seen, concurrent, std::memory_order_relaxed)) {
	}

	double result = std::numeric_limits<double>::infinity();
	switch (filter->mode) {
		case Mode::Header:
			result = header_rules_removable_after(&filter->rules, value, valueLength);
			break;
		case Mode::Constant:
			result = filter->deadline;
			break;
		case Mode::KeyPrefix:
			if (keyLength >= filter->keyPrefix.size() &&
				std::memcmp(key, filter->keyPrefix.data(), filter->keyPrefix.size()) == 0) {
				result = filter->deadline;
			}
			break;
	}

	filter->inFlight.fetch_sub(1);
	return result;
}

// Never destroyed: a compaction thread can still be calling removableAfter() while the process exits.
std::mutex& registryMutex() {
	static auto* mutex = new std::mutex();
	return *mutex;
}

std::map<std::string, ProviderFilter*>& registry() {
	static auto* filters = new std::map<std::string, ProviderFilter*>();
	return *filters;
}

bool readString(napi_env env, napi_value value, std::string& out) {
	size_t length = 0;
	if (napi_get_value_string_utf8(env, value, nullptr, 0, &length) != napi_ok) {
		return false;
	}
	out.resize(length);
	return napi_get_value_string_utf8(env, value, out.data(), length + 1, &length) == napi_ok;
}

bool readProperty(napi_env env, napi_value object, const char* name, napi_value& value) {
	napi_valuetype type;
	return napi_get_named_property(env, object, name, &value) == napi_ok &&
		napi_typeof(env, value, &type) == napi_ok && type != napi_undefined;
}

void readNumber(napi_env env, napi_value object, const char* name, double& out) {
	napi_value value;
	if (readProperty(env, object, name, value)) {
		napi_get_value_double(env, value, &out);
	}
}

void readFlag(napi_env env, napi_value object, const char* name, int& out) {
	napi_value value;
	bool flag = false;
	if (readProperty(env, object, name, value) && napi_get_value_bool(env, value, &flag) == napi_ok) {
		out = flag ? 1 : 0;
	}
}

void applyOptions(napi_env env, napi_value options, ProviderFilter& filter) {
	napi_value value;
	std::string mode;
	if (readProperty(env, options, "mode", value) && readString(env, value, mode)) {
		filter.mode = mode == "constant" ? Mode::Constant : mode == "keyPrefix" ? Mode::KeyPrefix : Mode::Header;
	}
	readFlag(env, options, "expiration", filter.rules.expiration);
	readNumber(env, options, "expirationGraceMs", filter.rules.expiration_grace_ms);
	readFlag(env, options, "tombstone", filter.rules.tombstone);
	readNumber(env, options, "tombstoneRetentionMs", filter.rules.tombstone_retention_ms);
	double number = 0;
	readNumber(env, options, "excludeFlags", number);
	filter.rules.exclude_flags = static_cast<uint32_t>(number);
	readNumber(env, options, "deadline", filter.deadline);
	if (readProperty(env, options, "keyPrefix", value)) {
		void* data = nullptr;
		size_t length = 0;
		if (napi_get_buffer_info(env, value, &data, &length) == napi_ok) {
			filter.keyPrefix.assign(static_cast<const char*>(data), length);
		}
	}
}

void countCollected(napi_env, void*, void* hint) {
	static_cast<ProviderFilter*>(hint)->collected.fetch_add(1);
}

napi_value taggedExternal(napi_env env, void* data, const napi_type_tag* tag, ProviderFilter* counted = nullptr) {
	napi_value result;
	if (napi_create_external(env, data, counted ? countCollected : nullptr, counted, &result) != napi_ok ||
		(tag != nullptr && napi_type_tag_object(env, result, tag) != napi_ok)) {
		napi_throw_error(env, nullptr, "Could not create the record filter external");
		return nullptr;
	}
	return result;
}

/**
 * filter(id, options?): the filter interned under `id` for the whole process, created from
 * `options` on first use. Every call returns a new external for the same struct.
 */
napi_value filter(napi_env env, napi_callback_info info) {
	size_t argc = 2;
	napi_value argv[2];
	std::string id;
	if (napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr) != napi_ok || argc < 1 || !readString(env, argv[0], id)) {
		napi_throw_type_error(env, nullptr, "filter(id, options?) needs a string id");
		return nullptr;
	}

	ProviderFilter* interned;
	{
		std::lock_guard<std::mutex> lock(registryMutex());
		ProviderFilter*& slot = registry()[id];
		if (slot == nullptr) {
			slot = new ProviderFilter();
			slot->filter.abi_version = ROCKSDB_JS_RECORD_FILTER_ABI_VERSION;
			slot->filter.reserved = 0;
			slot->filter.ctx = slot;
			slot->filter.removable_after = removableAfter;
			napi_valuetype type = napi_undefined;
			if (argc > 1 && napi_typeof(env, argv[1], &type) == napi_ok && type == napi_object) {
				applyOptions(env, argv[1], *slot);
			}
		}
		interned = slot;
	}
	return taggedExternal(env, &interned->filter, &RECORD_FILTER_TAG, interned);
}

/**
 * The filter behind an external from filter(), or behind an id, which creates no external.
 */
ProviderFilter* unwrap(napi_env env, napi_callback_info info) {
	size_t argc = 1;
	napi_value argv[1];
	void* data = nullptr;
	bool tagged = false;
	napi_valuetype type = napi_undefined;
	std::string id;
	if (napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr) == napi_ok && argc > 0 &&
		napi_typeof(env, argv[0], &type) == napi_ok && type == napi_string && readString(env, argv[0], id)) {
		std::lock_guard<std::mutex> lock(registryMutex());
		const auto found = registry().find(id);
		if (found != registry().end()) {
			return found->second;
		}
	}
	if (type != napi_external ||
		napi_check_object_type_tag(env, argv[0], &RECORD_FILTER_TAG, &tagged) != napi_ok || !tagged ||
		napi_get_value_external(env, argv[0], &data) != napi_ok || data == nullptr) {
		napi_throw_type_error(env, nullptr, "Expected a record filter from filter(), or its id");
		return nullptr;
	}
	return static_cast<ProviderFilter*>(static_cast<rocksdb_js_record_filter_v1*>(data)->ctx);
}

void setNumber(napi_env env, napi_value object, const char* name, double value) {
	napi_value number;
	if (napi_create_double(env, value, &number) == napi_ok) {
		napi_set_named_property(env, object, name, number);
	}
}

napi_value stats(napi_env env, napi_callback_info info) {
	ProviderFilter* filter = unwrap(env, info);
	if (filter == nullptr) {
		return nullptr;
	}
	napi_value result;
	if (napi_create_object(env, &result) != napi_ok) {
		return nullptr;
	}
	size_t threads;
	{
		std::lock_guard<std::mutex> lock(filter->threadsMutex);
		threads = filter->threads.size();
	}
	setNumber(env, result, "calls", static_cast<double>(filter->calls.load()));
	setNumber(env, result, "collected", static_cast<double>(filter->collected.load()));
	setNumber(env, result, "emptyValues", static_cast<double>(filter->emptyValues.load()));
	setNumber(env, result, "maxConcurrent", filter->maxConcurrent.load());
	setNumber(env, result, "threads", static_cast<double>(threads));
	return result;
}

/**
 * malformed(kind): a value rocksdb-js must refuse as `compactionFilter.native`.
 */
napi_value malformed(napi_env env, napi_callback_info info) {
	size_t argc = 1;
	napi_value argv[1];
	std::string kind;
	if (napi_get_cb_info(env, info, &argc, argv, nullptr, nullptr) != napi_ok || argc < 1 || !readString(env, argv[0], kind)) {
		napi_throw_type_error(env, nullptr, "malformed(kind) needs a string");
		return nullptr;
	}

	auto* record = new rocksdb_js_record_filter_v1{ ROCKSDB_JS_RECORD_FILTER_ABI_VERSION, 0, nullptr, removableAfter };
	record->ctx = new ProviderFilter();
	static_cast<ProviderFilter*>(record->ctx)->mode = Mode::Constant;

	if (kind == "untagged") {
		return taggedExternal(env, record, nullptr);
	}
	if (kind == "wrongTag") {
		const napi_type_tag other = { ROCKSDB_JS_RECORD_FILTER_TAG_LOWER ^ 1, ROCKSDB_JS_RECORD_FILTER_TAG_UPPER };
		return taggedExternal(env, record, &other);
	}
	if (kind == "taggedObject") {
		napi_value object;
		if (napi_create_object(env, &object) != napi_ok || napi_type_tag_object(env, object, &RECORD_FILTER_TAG) != napi_ok) {
			napi_throw_error(env, nullptr, "Could not create the tagged object");
			return nullptr;
		}
		return object;
	}
	if (kind == "nullPointer") {
		return taggedExternal(env, nullptr, &RECORD_FILTER_TAG);
	}
	if (kind == "abiVersion") {
		record->abi_version = ROCKSDB_JS_RECORD_FILTER_ABI_VERSION + 1;
	} else if (kind == "reserved") {
		record->reserved = 1;
	} else if (kind == "noRemovableAfter") {
		record->removable_after = nullptr;
	} else {
		napi_throw_type_error(env, nullptr, "Unknown malformed() kind");
		return nullptr;
	}
	return taggedExternal(env, record, &RECORD_FILTER_TAG);
}

} // namespace

NAPI_MODULE_INIT() {
	const napi_property_descriptor properties[] = {
		{ "filter", nullptr, filter, nullptr, nullptr, nullptr, napi_enumerable, nullptr },
		{ "stats", nullptr, stats, nullptr, nullptr, nullptr, napi_enumerable, nullptr },
		{ "malformed", nullptr, malformed, nullptr, nullptr, nullptr, napi_enumerable, nullptr },
	};
	napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
	return exports;
}
