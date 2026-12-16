// rocksdb_js_record_filter.h
#include <stddef.h>
#include <stdint.h>
#define ROCKSDB_JS_RECORD_FILTER_ABI_VERSION 1
typedef struct rocksdb_js_record_filter_v1 {
  uint32_t abi_version;  /* = 1 */
  uint32_t reserved;     /* = 0 */
  void* ctx;             /* the provider's rules */
  /* Returns the time, in milliseconds since the Unix epoch, after which the value may be removed.
     rocksdb-js removes the value if and only if the result is finite and less than the cutoff it
     computes per compaction (min(now, oldest snapshot time)). NaN and +/-infinity keep the value;
     return +INFINITY to keep. Called on RocksDB compaction threads, concurrently: it must be pure
     and thread-safe, and must not call Node-API, V8 or any JS. */
  double (*removable_after)(void* ctx, const uint8_t* key, size_t key_len,
                            const uint8_t* value, size_t value_len);
} rocksdb_js_record_filter_v1;
/* Node-API type tag on the JS external that carries a rocksdb_js_record_filter_v1* (napi_type_tag_object). */
#define ROCKSDB_JS_RECORD_FILTER_TAG_LOWER 0xc5b4cc2dfb36d72dULL
#define ROCKSDB_JS_RECORD_FILTER_TAG_UPPER 0x6f28493c71883458ULL
