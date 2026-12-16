#include "header_rules.h"
#include <math.h>
#include <string.h>
#include "rocksdb_js_record_filter.h"

/* Compiled as C: the contract header must stay valid C, with this layout. */
typedef char record_filter_size_check[(sizeof(rocksdb_js_record_filter_v1) == 8 + 2 * sizeof(void*)) ? 1 : -1];
typedef char record_filter_ctx_check[(offsetof(rocksdb_js_record_filter_v1, ctx) == 8) ? 1 : -1];
typedef char record_filter_callback_check[(offsetof(rocksdb_js_record_filter_v1, removable_after) == 8 + sizeof(void*)) ? 1 : -1];

#define METADATA_OFFSET 8
#define EXPIRATION_OFFSET 12
#define HEADER_SIZE 12
#define EXPIRATION_HEADER_SIZE 20
#define TOMBSTONE_BODY 0xC0

static double load_big_endian_double(const uint8_t* bytes) {
	uint64_t bits = 0;
	double value;
	size_t i;
	for (i = 0; i < 8; ++i) {
		bits = (bits << 8) | bytes[i];
	}
	memcpy(&value, &bits, sizeof(value));
	return value;
}

double header_rules_removable_after(const header_rules* rules, const uint8_t* value, size_t value_len) {
	uint32_t flags;
	double version;
	if (value_len < HEADER_SIZE || value[METADATA_OFFSET] != HEADER_TAG) {
		return INFINITY;
	}
	flags = ((uint32_t)value[METADATA_OFFSET + 1] << 16) | ((uint32_t)value[METADATA_OFFSET + 2] << 8) |
		value[METADATA_OFFSET + 3];
	if ((flags & rules->exclude_flags) != 0) {
		return INFINITY;
	}
	version = load_big_endian_double(value);
	if (!isfinite(version) || version <= 0) {
		return INFINITY;
	}

	if (flags & HEADER_TOMBSTONE_FLAG) {
		const size_t header_size = (flags & HEADER_EXPIRATION_FLAG) ? EXPIRATION_HEADER_SIZE : HEADER_SIZE;
		if (!rules->tombstone || value_len <= header_size || value[value_len - 1] != TOMBSTONE_BODY) {
			return INFINITY;
		}
		if (flags & HEADER_EXPIRATION_FLAG) {
			const double expires_at = load_big_endian_double(value + EXPIRATION_OFFSET);
			if (!isfinite(expires_at) || expires_at < 0) {
				return INFINITY;
			}
		}
		return version + rules->tombstone_retention_ms;
	}

	if (flags & HEADER_EXPIRATION_FLAG) {
		double expires_at;
		if (!rules->expiration || value_len < EXPIRATION_HEADER_SIZE) {
			return INFINITY;
		}
		expires_at = load_big_endian_double(value + EXPIRATION_OFFSET);
		if (!isfinite(expires_at) || expires_at < 0) {
			return INFINITY;
		}
		return expires_at + rules->expiration_grace_ms;
	}

	return INFINITY;
}
