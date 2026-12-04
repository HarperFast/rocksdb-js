#ifndef __RECORD_COMPACTION_FILTER_H__
#define __RECORD_COMPACTION_FILTER_H__

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include "rocksdb/compaction_filter.h"
#include "rocksdb/db.h"
#include "rocksdb/slice.h"

namespace rocksdb_js {

// Flags in the value header's metadata word (see verification_table.h for the
// header itself). RECORD_EXPIRATION_FLAG says an 8-byte big-endian float64
// expiry in epoch milliseconds follows the word, at offset 12.
// RECORD_TOMBSTONE_FLAG says the value records a deletion. Exported to JS as
// `constants.RECORD_EXPIRATION_FLAG` / `constants.RECORD_TOMBSTONE_FLAG`.
constexpr uint32_t RECORD_EXPIRATION_FLAG = 0x10;
constexpr uint32_t RECORD_TOMBSTONE_FLAG = 0x80000;
constexpr uint32_t RECORD_FLAGS_MASK = 0xFFFFFF;

struct RecordCompactionRules final {
	bool expiration = false;
	double expirationGraceMs = 0;
	uint32_t expirationExcludeFlags = 0;
	bool tombstone = false;
	double tombstoneRetentionMs = 0;
	uint32_t tombstoneExcludeFlags = 0;
	bool readBlobValues = false;

	bool operator==(const RecordCompactionRules&) const = default;
	bool empty() const { return !this->expiration && !this->tombstone; }
};

/**
 * Whether `rules` has a field outside what the filter can apply safely: a
 * negative or non-finite duration, or an exclude mask outside the flag bits.
 */
bool recordCompactionRulesAreValid(const RecordCompactionRules& rules);

/**
 * The whole removal decision. True only for a value whose header marks it as
 * a deletion record past retention or a record past its expiry; every value
 * the header does not positively classify is kept.
 */
bool recordIsRemovable(const RecordCompactionRules& rules, const rocksdb::Slice& value, double cutoffMs);

/**
 * The time a compaction may treat as "now", or nullopt when the compaction
 * must not filter. `oldestSnapshotSec` is `rocksdb.oldest-snapshot-time`
 * (0 = none recorded) and `snapshotCount` is `rocksdb.num-snapshots`.
 */
std::optional<double> resolveCompactionCutoffMs(
	double nowMs,
	bool oldestSnapshotKnown,
	uint64_t oldestSnapshotSec,
	bool snapshotCountKnown,
	uint64_t snapshotCount
);

class RecordCompactionFilter final : public rocksdb::CompactionFilter {
public:
	RecordCompactionFilter(const RecordCompactionRules& rules, double cutoffMs) : rules(rules), cutoffMs(cutoffMs) {}

	Decision FilterV3(
		int level,
		const rocksdb::Slice& key,
		ValueType valueType,
		const rocksdb::Slice* existingValue,
		const rocksdb::WideColumns* existingColumns,
		std::string* newValue,
		std::vector<std::pair<std::string, std::string>>* newColumns,
		std::string* skipUntil
	) const override;

	Decision FilterBlobByKey(
		int level,
		const rocksdb::Slice& key,
		std::string* newValue,
		std::string* skipUntil
	) const override;

	const char* Name() const override { return "rocksdb-js.RecordCompactionFilter"; }

private:
	const RecordCompactionRules rules;
	const double cutoffMs;
};

/**
 * One per database, shared by all of its column families. Holds no reference
 * to the DBDescriptor: RocksDB calls it from compaction threads that
 * `finishClose()` waits for.
 */
class RecordCompactionFilterFactory final : public rocksdb::CompactionFilterFactory {
public:
	std::unique_ptr<rocksdb::CompactionFilter> CreateCompactionFilter(
		const rocksdb::CompactionFilter::Context& context
	) override;

	const char* Name() const override { return "rocksdb-js.RecordCompactionFilterFactory"; }

	/**
	 * Publishes the opened database. Compactions that start before this run
	 * unfiltered. `db` must be the root DB, whose compaction threads are the
	 * only callers and which outlives them.
	 */
	void attach(rocksdb::DB* db);

	void setRules(uint32_t columnFamilyId, const RecordCompactionRules& rules);

	std::optional<RecordCompactionRules> getRules(uint32_t columnFamilyId) const;

private:
	std::atomic<rocksdb::DB*> db{ nullptr };
	mutable std::mutex rulesMutex;
	std::unordered_map<uint32_t, RecordCompactionRules> rules;
};

} // namespace rocksdb_js

#endif
