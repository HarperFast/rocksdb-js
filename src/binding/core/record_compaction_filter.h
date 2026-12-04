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
// RECORD_TOMBSTONE_FLAG says the value records a deletion, and such a value
// ends with RECORD_TOMBSTONE_BODY (a msgpack nil).
constexpr uint32_t RECORD_EXPIRATION_FLAG = 0x10;
constexpr uint32_t RECORD_TOMBSTONE_FLAG = 0x80000;
constexpr uint32_t RECORD_FLAGS_MASK = 0xFFFFFF;
constexpr uint8_t RECORD_TOMBSTONE_BODY = 0xC0;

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

bool recordCompactionRulesAreValid(const RecordCompactionRules& rules);

bool recordIsRemovable(const RecordCompactionRules& rules, const rocksdb::Slice& value, double cutoffMs);

/**
 * The time a compaction may treat as "now", or nullopt when it must not
 * filter. `oldestSnapshotSec` is `rocksdb.oldest-snapshot-time`, where 0 means
 * none recorded; `snapshotCount` (`rocksdb.num-snapshots`) is consulted only
 * then, and nullopt for it means the count could not be read.
 */
std::optional<double> resolveCompactionCutoffMs(
	double nowMs,
	uint64_t oldestSnapshotSec,
	std::optional<uint64_t> snapshotCount
);

class RecordCompactionFilterFactory;

class RecordCompactionFilter final : public rocksdb::CompactionFilter {
public:
	RecordCompactionFilter(
		const RecordCompactionRules& rules,
		double cutoffMs,
		RecordCompactionFilterFactory* factory,
		uint32_t columnFamilyId
	) : rules(rules), cutoffMs(cutoffMs), factory(factory), columnFamilyId(columnFamilyId) {}

	~RecordCompactionFilter() override;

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

	// RocksDB fails a compaction whose filter returns false here.
	bool IgnoreSnapshots() const override { return true; }

	const char* Name() const override { return "rocksdb-js.RecordCompactionFilter"; }

private:
	const RecordCompactionRules rules;
	const double cutoffMs;
	// Outlives the filter: the column family's options own it.
	RecordCompactionFilterFactory* const factory;
	const uint32_t columnFamilyId;
	// RocksDB calls one filter from one thread.
	mutable bool removedAny = false;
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

	/**
	 * Allocates the column family's slot so a later `setRules()` cannot throw.
	 */
	void reserveRules(uint32_t columnFamilyId);

	/**
	 * Requires `reserveRules()` for the same column family.
	 */
	void setRules(uint32_t columnFamilyId, const RecordCompactionRules& rules) noexcept;

	void forgetRules(uint32_t columnFamilyId) noexcept;

	std::optional<RecordCompactionRules> getRules(uint32_t columnFamilyId) const;

	/**
	 * A removal is a write that no writer announced, so whoever caches by
	 * version has to be told once it is visible. Call `compactionBegan()` and
	 * `compactionEnded()` from the listener callbacks that bracket a compaction
	 * job; `compactionEnded()` returns true when a job of that column family
	 * that may not have been visible before now removed a record.
	 */
	void compactionBegan(uint32_t columnFamilyId);
	bool compactionEnded(uint32_t columnFamilyId) noexcept;

	void recordRemoval(uint32_t columnFamilyId) noexcept;

private:
	struct Activity {
		uint32_t running = 0;
		bool removed = false;
	};

	std::atomic<rocksdb::DB*> db{ nullptr };
	mutable std::mutex rulesMutex;
	std::unordered_map<uint32_t, std::optional<RecordCompactionRules>> rules;
	std::mutex activityMutex;
	std::unordered_map<uint32_t, Activity> activity;
	// A removal by a job whose begin callback RocksDB skipped.
	bool removedUntracked = false;
};

} // namespace rocksdb_js

#endif
