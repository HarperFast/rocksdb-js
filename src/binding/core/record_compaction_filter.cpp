#include "core/record_compaction_filter.h"
#include "core/platform.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <new>
#include <set>
#include <utility>

namespace rocksdb_js {

namespace {

// A subcompaction's filter calls and its listener callbacks share a thread.
thread_local bool removedOnThisThread = false;

} // namespace

const char* recordFilterRejection(const rocksdb_js_record_filter_v1* filter) {
	if (filter == nullptr) {
		return "carries no record filter";
	}
	if (filter->abi_version != ROCKSDB_JS_RECORD_FILTER_ABI_VERSION) {
		return "has an abi_version this build does not support";
	}
	if (filter->reserved != 0) {
		return "has a non-zero reserved field";
	}
	if (filter->removable_after == nullptr) {
		return "has no removable_after function";
	}
	return nullptr;
}

bool pinRecordFilterModule(const RecordCompactionRules& rules) noexcept {
	struct Pinned final {
		std::mutex mutex;
		std::set<const void*> callbacks;
	};
	const void* callback = reinterpret_cast<const void*>(rules.removableAfter);
	try {
		// Never destroyed: a worker can still open a database while the process
		// runs static destructors (invariant 26).
		static Pinned* pinned = new Pinned();
		std::lock_guard<std::mutex> lock(pinned->mutex);
		// Each pin takes a loader reference, so a function is pinned once, and
		// recorded first so that a pin taken is never one the set forgot.
		auto [entry, inserted] = pinned->callbacks.insert(callback);
		if (inserted && !pinModuleContaining(callback)) {
			pinned->callbacks.erase(entry);
			return false;
		}
		return true;
	} catch (const std::exception&) {
		return false;
	}
}

std::optional<double> resolveCompactionCutoffMs(
	double nowMs,
	uint64_t oldestSnapshotSec,
	std::optional<uint64_t> snapshotCount
) {
	if (oldestSnapshotSec == 0) {
		// 0 is "no snapshot", and also what a snapshot records when its clock
		// read failed, so only an empty snapshot list makes it mean the former.
		if (snapshotCount != std::optional<uint64_t>(0)) {
			return std::nullopt;
		}
		return nowMs;
	}
	// Whole seconds round the snapshot's time down, which only delays removal.
	return std::min(nowMs, static_cast<double>(oldestSnapshotSec) * 1000.0);
}

rocksdb::CompactionFilter::Decision RecordCompactionFilter::FilterV3(
	int,
	const rocksdb::Slice& key,
	ValueType valueType,
	const rocksdb::Slice* existingValue,
	const rocksdb::WideColumns*,
	std::string*,
	std::vector<std::pair<std::string, std::string>>*,
	std::string*
) const {
	if (valueType != ValueType::kValue || existingValue == nullptr) {
		return Decision::kKeep;
	}
	const double removableAfter = this->removableAfter(
		this->ctx,
		reinterpret_cast<const uint8_t*>(key.data()),
		key.size(),
		reinterpret_cast<const uint8_t*>(existingValue->data()),
		existingValue->size()
	);
	// Compared here, so the snapshot bound holds whatever the provider returns.
	if (!std::isfinite(removableAfter) || !(removableAfter < this->cutoffMs)) {
		return Decision::kKeep;
	}
	removedOnThisThread = true;
	return Decision::kRemove;
}

rocksdb::CompactionFilter::Decision RecordCompactionFilter::FilterBlobByKey(
	int,
	const rocksdb::Slice&,
	std::string*,
	std::string*
) const {
	// kUndetermined makes RocksDB read the blob and call FilterV3 with it.
	return this->readBlobValues ? Decision::kUndetermined : Decision::kKeep;
}

void RecordCompactionFilterFactory::attach(rocksdb::DB* db) {
	this->db.store(db, std::memory_order_release);
}

void RecordCompactionFilterFactory::reserveRules(uint32_t columnFamilyId) {
	std::lock_guard<std::mutex> lock(this->rulesMutex);
	this->rules.try_emplace(columnFamilyId);
}

void RecordCompactionFilterFactory::setRules(uint32_t columnFamilyId, const RecordCompactionRules& rules) noexcept {
	std::lock_guard<std::mutex> lock(this->rulesMutex);
	auto it = this->rules.find(columnFamilyId);
	if (it != this->rules.end()) {
		it->second = rules;
	}
}

void RecordCompactionFilterFactory::forgetRules(uint32_t columnFamilyId) noexcept {
	std::lock_guard<std::mutex> lock(this->rulesMutex);
	this->rules.erase(columnFamilyId);
}

std::optional<RecordCompactionRules> RecordCompactionFilterFactory::getRules(uint32_t columnFamilyId) const {
	std::lock_guard<std::mutex> lock(this->rulesMutex);
	auto it = this->rules.find(columnFamilyId);
	if (it == this->rules.end()) {
		return std::nullopt;
	}
	return it->second;
}

void RecordCompactionFilterFactory::subcompactionBegan() noexcept {
	removedOnThisThread = false;
}

void RecordCompactionFilterFactory::subcompactionEnded(int jobId) noexcept {
	if (!std::exchange(removedOnThisThread, false)) {
		return;
	}
	std::lock_guard<std::mutex> lock(this->removingJobsMutex);
	try {
		this->removingJobs.insert(jobId);
	} catch (...) {
		this->attributionLost = true;
	}
}

bool RecordCompactionFilterFactory::compactionEnded(int jobId) noexcept {
	std::lock_guard<std::mutex> lock(this->removingJobsMutex);
	return this->removingJobs.erase(jobId) > 0 || this->attributionLost;
}

std::unique_ptr<rocksdb::CompactionFilter> RecordCompactionFilterFactory::CreateCompactionFilter(
	const rocksdb::CompactionFilter::Context& context
) {
	rocksdb::DB* db = this->db.load(std::memory_order_acquire);
	if (db == nullptr) {
		return nullptr;
	}
	const std::optional<RecordCompactionRules> rules = this->getRules(context.column_family_id);
	if (!rules || rules->empty()) {
		return nullptr;
	}

	// The clock is read before the snapshot list: a snapshot this misses is
	// then one created after `nowMs`, which the cutoff already allows for.
	const double nowMs = std::chrono::duration<double, std::milli>(
		std::chrono::system_clock::now().time_since_epoch()
	)
							 .count();
	uint64_t oldestSnapshotSec = 0;
	if (!db->GetIntProperty(rocksdb::DB::Properties::kOldestSnapshotTime, &oldestSnapshotSec)) {
		return nullptr;
	}
	std::optional<uint64_t> snapshotCount;
	if (oldestSnapshotSec == 0) {
		uint64_t count = 0;
		if (db->GetIntProperty(rocksdb::DB::Properties::kNumSnapshots, &count)) {
			snapshotCount = count;
		}
	}
	const std::optional<double> cutoffMs = resolveCompactionCutoffMs(nowMs, oldestSnapshotSec, snapshotCount);
	if (!cutoffMs) {
		return nullptr;
	}
	return std::unique_ptr<rocksdb::CompactionFilter>(
		new (std::nothrow) RecordCompactionFilter(*rules, *cutoffMs)
	);
}

} // namespace rocksdb_js
