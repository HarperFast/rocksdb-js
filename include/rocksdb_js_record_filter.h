/* The wire contract between @harperfast/rocksdb-js and a record-filter provider: another Node-API
   addon, which carries its own copy of these declarations. Neither addon links against the other:
   the address of a rocksdb_js_record_filter_v1 crosses at runtime inside a tagged JS external, and
   only raw bytes cross the call, since each addon may link its own RocksDB and C++ runtime. Change
   the declarations only in step with every provider. A C++ includer wraps this in extern "C". */
#ifndef ROCKSDB_JS_RECORD_FILTER_H
#define ROCKSDB_JS_RECORD_FILTER_H

#include <stddef.h>
#include <stdint.h>

#define ROCKSDB_JS_RECORD_FILTER_ABI_VERSION 1

typedef struct rocksdb_js_record_filter_v1 {
  uint32_t abi_version; /* = 1 */
  uint32_t reserved;    /* = 0 */
  void* ctx;            /* the provider's rules */
  /* Returns the time, in milliseconds since the Unix epoch, after which the value may be removed.
     rocksdb-js removes the value if and only if the result is finite and less than its cutoff,
     min(now, oldest snapshot time), which it fixes each time RocksDB creates a compaction filter.
     NaN and +/-infinity keep the value; return +INFINITY to keep. Called on RocksDB compaction
     threads, concurrently: it must be thread-safe and free of side effects, and must not block or
     call Node-API, V8 or any JS. */
  double (*removable_after)(void* ctx, const uint8_t* key, size_t key_len, const uint8_t* value,
                            size_t value_len);
} rocksdb_js_record_filter_v1;

/* Node-API type tag on the JS external that carries a rocksdb_js_record_filter_v1*
   (napi_type_tag_object). The struct is immutable once created, and it and its ctx stay valid for
   the life of the process: the provider never frees them, from a finalizer or a cleanup hook either.
   The rule values ctx points to may change at any time, read and written as atomics and published
   so that no call can combine old and new values into an answer neither set gives. A change reaches
   only calls that read the rules after it, and nothing fences a compaction that already has an
   answer. rocksdb-js keeps the provider's module loaded, since Node can unload an addon when the
   thread that loaded it exits. */
#define ROCKSDB_JS_RECORD_FILTER_TAG_LOWER 0xc5b4cc2dfb36d72dULL
#define ROCKSDB_JS_RECORD_FILTER_TAG_UPPER 0x6f28493c71883458ULL

#endif
