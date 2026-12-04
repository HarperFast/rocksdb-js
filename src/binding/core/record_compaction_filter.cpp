#include "core/record_compaction_filter.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <new>
#include <utility>
#include "core/verification_table.h"

namespace rocksdb_js {

namespace {

constexpr size_t METADATA_OFFSET = 8;
constexpr size_t EXPIRATION_OFFSET = 12;
constexpr size_t HEADER_SIZE = EXPIRATION_OFFSET;
constexpr size_t EXPIRATION_HEADER_SIZE = EXPIRATION_OFFSET + 8;

// A subcompaction's filter calls and its listener callbacks share a thread.
thread_local bool removedOnThisThread = false;

double loadBigEndianDouble(const uint8_t* bytes) {
	uint64_t bits = 0;
	for (size_t i = 0; i < 8; ++i) {
		bits = (bits << 8) | bytes[i];
	}
	double value;
	std::memcpy(&value, &bits, sizeof(value));
	return value;
}

bool durationIsValid(double ms) {
	return std::isfinite(ms) && ms >= 0;
}

} // namespace

bool recordCompactionRulesAreValid(const RecordCompactionRules& rules) {
	return durationIsValid(rules.expirationGraceMs) &&
		durationIsValid(rules.tombstoneRetentionMs) &&
		(rules.expirationExcludeFlags & ~RECORD_FLAGS_MASK) == 0 &&
		(rules.tombstoneExcludeFlags & ~RECORD_FLAGS_MASK) == 0;
}

bool recordIsRemovable(const RecordCompactionRules& rules, const rocksdb::Slice& value, double cutoffMs) {
	if (value.size() < HEADER_SIZE) {
		return false;
	}
	const uint8_t* bytes = reinterpret_cast<const uint8_t*>(value.data());
	const uint8_t* word = bytes + METADATA_OFFSET;
	if (word[0] != VERSION_HEADER_TAG) {
		return false;
	}
	const uint32_t flags = (static_cast<uint32_t>(word[1]) << 16) | (static_cast<uint32_t>(word[2]) << 8) | word[3];

	// A deletion record is judged by the tombstone rule alone, even when it
	// also carries an expiry: removing it early would end its retention.
	if (flags & RECORD_TOMBSTONE_FLAG) {
		const size_t headerSize = (flags & RECORD_EXPIRATION_FLAG) ? EXPIRATION_HEADER_SIZE : HEADER_SIZE;
		if (!rules.tombstone || (flags & rules.tombstoneExcludeFlags) != 0 ||
			value.size() <= headerSize || bytes[value.size() - 1] != RECORD_TOMBSTONE_BODY) {
			return false;
		}
		if (flags & RECORD_EXPIRATION_FLAG) {
			const double expiresAt = loadBigEndianDouble(bytes + EXPIRATION_OFFSET);
			if (!std::isfinite(expiresAt) || expiresAt < 0) {
				return false;
			}
		}
		const double version = loadBigEndianDouble(bytes);
		return std::isfinite(version) && version > 0 && version + rules.tombstoneRetentionMs < cutoffMs;
	}

	if (flags & RECORD_EXPIRATION_FLAG) {
		if (!rules.expiration || (flags & rules.expirationExcludeFlags) != 0 || value.size() < EXPIRATION_HEADER_SIZE) {
			return false;
		}
		const double version = loadBigEndianDouble(bytes);
		const double expiresAt = loadBigEndianDouble(bytes + EXPIRATION_OFFSET);
		return std::isfinite(version) && version > 0 &&
			std::isfinite(expiresAt) && expiresAt >= 0 && expiresAt + rules.expirationGraceMs < cutoffMs;
	}

	return false;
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
	const rocksdb::Slice&,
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
	if (!recordIsRemovable(this->rules, *existingValue, this->cutoffMs)) {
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
	return this->rules.readBlobValues ? Decision::kUndetermined : Decision::kKeep;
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
