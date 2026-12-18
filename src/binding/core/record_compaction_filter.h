#ifndef __RECORD_COMPACTION_FILTER_H__
#define __RECORD_COMPACTION_FILTER_H__

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include "rocksdb/compaction_filter.h"
#include "rocksdb/db.h"
#include "rocksdb/slice.h"

extern "C" {
#include "rocksdb_js_record_filter.h"
}

namespace rocksdb_js {

static_assert(offsetof(rocksdb_js_record_filter_v1, ctx) == 8);
static_assert(offsetof(rocksdb_js_record_filter_v1, removable_after) == 8 + sizeof(void*));
static_assert(sizeof(rocksdb_js_record_filter_v1) == 8 + 2 * sizeof(void*));

/**
 * What a column family's compactions may remove: the provider's filter, or
 * null for nothing. `native` only identifies the filter. The function and its
 * context are copied when the rules are made, so no compaction reads the
 * provider's struct, which need not be in the module that gets pinned.
 */
struct RecordCompactionRules final {
	RecordCompactionRules() = default;
	RecordCompactionRules(const rocksdb_js_record_filter_v1* native, bool readBlobValues) :
		native(native),
		removableAfter(native ? native->removable_after : nullptr),
		ctx(native ? native->ctx : nullptr),
		readBlobValues(readBlobValues) {}

	const rocksdb_js_record_filter_v1* native = nullptr;
	decltype(rocksdb_js_record_filter_v1::removable_after) removableAfter = nullptr;
	void* ctx = nullptr;
	bool readBlobValues = false;

	bool operator==(const RecordCompactionRules& other) const {
		return this->native == other.native && this->readBlobValues == other.readBlobValues;
	}
	bool empty() const { return this->native == nullptr; }
};

/**
 * Why a provider's struct cannot be used, or null when it can.
 */
const char* recordFilterRejection(const rocksdb_js_record_filter_v1* filter);

/**
 * Keeps the module that contains `rules.removableAfter` loaded for the life
 * of the process. A database is process-global and its compaction threads
 * outlive the env that supplied the filter, while Node unloads a worker's
 * addons when the worker exits. False when the module could not be pinned.
 */
bool pinRecordFilterModule(const RecordCompactionRules& rules) noexcept;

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

class RecordCompactionFilter final : public rocksdb::CompactionFilter {
public:
	/**
	 * `rules` must not be empty.
	 */
	RecordCompactionFilter(const RecordCompactionRules& rules, double cutoffMs) :
		removableAfter(rules.removableAfter),
		ctx(rules.ctx),
		readBlobValues(rules.readBlobValues),
		cutoffMs(cutoffMs) {}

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
	decltype(rocksdb_js_record_filter_v1::removable_after) const removableAfter;
	void* const ctx;
	const bool readBlobValues;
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
	 * version has to be told once it is visible. A filter has no job id, so the
	 * removal is attributed through the thread: RocksDB runs a subcompaction,
	 * its filter calls and both subcompaction callbacks on one thread. Call
	 * these from the listener callbacks of the same name; `compactionEnded()`
	 * returns true once for a job in which a subcompaction removed a record.
	 */
	static void subcompactionBegan() noexcept;
	void subcompactionEnded(int jobId) noexcept;
	bool compactionEnded(int jobId) noexcept;

private:
	std::atomic<rocksdb::DB*> db{ nullptr };
	mutable std::mutex rulesMutex;
	std::unordered_map<uint32_t, std::optional<RecordCompactionRules>> rules;
	std::mutex removingJobsMutex;
	std::unordered_set<int> removingJobs;
	// Set when a job could not be recorded; every later job then reports a
	// removal, which costs sweeps and loses none.
	bool attributionLost = false;
};

} // namespace rocksdb_js

#endif
