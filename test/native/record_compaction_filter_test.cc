#include <gtest/gtest.h>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include "core/record_compaction_filter.h"
#include "core/verification_table.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"

using rocksdb_js::RECORD_EXPIRATION_FLAG;
using rocksdb_js::RECORD_TOMBSTONE_FLAG;
using rocksdb_js::RecordCompactionFilterFactory;
using rocksdb_js::RecordCompactionRules;
using rocksdb_js::recordCompactionRulesAreValid;
using rocksdb_js::recordIsRemovable;
using rocksdb_js::resolveCompactionCutoffMs;

namespace {

constexpr double NOW = 1.8e12;
constexpr double DAY = 24.0 * 60 * 60 * 1000;
constexpr uint32_t INVALIDATED = 1;

void appendDouble(std::string& out, double value) {
	uint64_t bits;
	std::memcpy(&bits, &value, sizeof(bits));
	for (int shift = 56; shift >= 0; shift -= 8) {
		out.push_back(static_cast<char>((bits >> shift) & 0xff));
	}
}

std::string header(double version, uint32_t flags, uint8_t tag = rocksdb_js::VERSION_HEADER_TAG) {
	std::string out;
	appendDouble(out, version);
	out.push_back(static_cast<char>(tag));
	out.push_back(static_cast<char>((flags >> 16) & 0xff));
	out.push_back(static_cast<char>((flags >> 8) & 0xff));
	out.push_back(static_cast<char>(flags & 0xff));
	return out;
}

std::string expiring(double expiresAt, uint32_t flags = 0, double version = NOW - DAY) {
	std::string out = header(version, flags | RECORD_EXPIRATION_FLAG);
	appendDouble(out, expiresAt);
	out += "body";
	return out;
}

std::string tombstone(double version, uint32_t flags = 0) {
	return header(version, flags | RECORD_TOMBSTONE_FLAG) + "\xc0";
}

RecordCompactionRules bothRules() {
	RecordCompactionRules rules;
	rules.expiration = true;
	rules.tombstone = true;
	rules.tombstoneRetentionMs = DAY;
	return rules;
}

} // namespace

TEST(RecordCompactionFilter, RemovesExpiredRecord) {
	const RecordCompactionRules rules = bothRules();
	EXPECT_TRUE(recordIsRemovable(rules, expiring(NOW - 1), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, expiring(0), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(NOW), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(NOW + 1), NOW));
}

TEST(RecordCompactionFilter, GraceDelaysExpiry) {
	RecordCompactionRules rules = bothRules();
	rules.expirationGraceMs = 1000;
	EXPECT_FALSE(recordIsRemovable(rules, expiring(NOW - 1000), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, expiring(NOW - 1001), NOW));
}

TEST(RecordCompactionFilter, RemovesTombstonePastRetention) {
	const RecordCompactionRules rules = bothRules();
	EXPECT_TRUE(recordIsRemovable(rules, tombstone(NOW - DAY - 1), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(NOW - DAY), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(NOW), NOW));
}

TEST(RecordCompactionFilter, TombstoneIsNeverJudgedByItsExpiry) {
	RecordCompactionRules rules = bothRules();
	const std::string value = expiring(NOW - DAY, RECORD_TOMBSTONE_FLAG, NOW - 1);
	EXPECT_FALSE(recordIsRemovable(rules, value, NOW));
	rules.tombstone = false;
	EXPECT_FALSE(recordIsRemovable(rules, value, NOW));
}

TEST(RecordCompactionFilter, EachRuleIsOffUnlessConfigured) {
	RecordCompactionRules rules;
	EXPECT_FALSE(recordIsRemovable(rules, expiring(0), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(1), NOW));
	rules.expiration = true;
	EXPECT_TRUE(recordIsRemovable(rules, expiring(0), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(1), NOW));
}

TEST(RecordCompactionFilter, ExcludeFlagsKeepARecord) {
	RecordCompactionRules rules = bothRules();
	rules.expirationExcludeFlags = INVALIDATED;
	EXPECT_FALSE(recordIsRemovable(rules, expiring(0, INVALIDATED), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, tombstone(1, INVALIDATED), NOW));
	rules.tombstoneExcludeFlags = INVALIDATED;
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(1, INVALIDATED), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, tombstone(1), NOW));
}

TEST(RecordCompactionFilter, KeepsWhatTheHeaderDoesNotClassify) {
	const RecordCompactionRules rules = bothRules();
	const std::string expired = expiring(0);

	EXPECT_FALSE(recordIsRemovable(rules, "", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, "plain value with no header", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, header(NOW - DAY, 0) + "body", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, rocksdb::Slice(expired.data(), 11), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, rocksdb::Slice(expired.data(), 19), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, rocksdb::Slice(expired.data(), 20), NOW));

	std::string otherTag = header(NOW - DAY, RECORD_EXPIRATION_FLAG, 0x0d);
	appendDouble(otherTag, 0);
	EXPECT_FALSE(recordIsRemovable(rules, otherTag, NOW));

	const double nan = std::numeric_limits<double>::quiet_NaN();
	const double inf = std::numeric_limits<double>::infinity();
	EXPECT_FALSE(recordIsRemovable(rules, expiring(nan), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(-inf), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(-1), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(0, 0, 0), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(0, 0, nan), NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(-1), NOW));
	EXPECT_TRUE(recordIsRemovable(rules, expiring(NOW, RECORD_TOMBSTONE_FLAG, 1) + "\xc0", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(nan, RECORD_TOMBSTONE_FLAG, 1) + "\xc0", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, expiring(-1, RECORD_TOMBSTONE_FLAG, 1) + "\xc0", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, header(1, RECORD_TOMBSTONE_FLAG) + "body", NOW));
	EXPECT_FALSE(recordIsRemovable(rules, header(1, RECORD_TOMBSTONE_FLAG | 0xC0), NOW));
	std::string tombstoneEndingInExpiry = header(1, RECORD_TOMBSTONE_FLAG | RECORD_EXPIRATION_FLAG);
	tombstoneEndingInExpiry += std::string(7, '\0') + "\xc0";
	EXPECT_FALSE(recordIsRemovable(rules, tombstoneEndingInExpiry, NOW));
	EXPECT_FALSE(recordIsRemovable(rules, tombstone(-inf), NOW));
}

TEST(RecordCompactionFilter, RulesValidity) {
	RecordCompactionRules rules = bothRules();
	EXPECT_TRUE(recordCompactionRulesAreValid(rules));
	rules.expirationGraceMs = -1;
	EXPECT_FALSE(recordCompactionRulesAreValid(rules));
	rules = bothRules();
	rules.tombstoneRetentionMs = std::numeric_limits<double>::infinity();
	EXPECT_FALSE(recordCompactionRulesAreValid(rules));
	rules = bothRules();
	rules.tombstoneRetentionMs = std::numeric_limits<double>::quiet_NaN();
	EXPECT_FALSE(recordCompactionRulesAreValid(rules));
	rules = bothRules();
	rules.expirationExcludeFlags = 0x1000000;
	EXPECT_FALSE(recordCompactionRulesAreValid(rules));
	rules = bothRules();
	rules.tombstoneExcludeFlags = 0xE000000;
	EXPECT_FALSE(recordCompactionRulesAreValid(rules));
}

TEST(RecordCompactionFilter, CutoffIsBoundedByTheOldestSnapshot) {
	EXPECT_EQ(resolveCompactionCutoffMs(NOW, 0, 0), NOW);
	EXPECT_EQ(resolveCompactionCutoffMs(NOW, 1'700'000'000, std::nullopt), 1.7e12);
	// A snapshot dated after "now" (clock stepped back) does not raise the cutoff.
	EXPECT_EQ(resolveCompactionCutoffMs(NOW, 1'900'000'000, std::nullopt), NOW);
}

TEST(RecordCompactionFilter, CutoffFailsClosed) {
	EXPECT_FALSE(resolveCompactionCutoffMs(NOW, 0, std::nullopt).has_value());
	// A snapshot exists but recorded no time.
	EXPECT_FALSE(resolveCompactionCutoffMs(NOW, 0, 1).has_value());
}

TEST(RecordCompactionFilter, RemovalIsReportedOnceForTheJobThatMadeIt) {
	RecordCompactionFilterFactory factory;
	const rocksdb_js::RecordCompactionFilter filter(bothRules(), NOW);
	const auto filterValue = [&](const std::string& value) {
		const rocksdb::Slice slice(value);
		return filter.FilterV3(0, "key", rocksdb::CompactionFilter::ValueType::kValue, &slice, nullptr, nullptr, nullptr, nullptr);
	};

	RecordCompactionFilterFactory::subcompactionBegan();
	EXPECT_EQ(filterValue(expiring(NOW + DAY)), rocksdb::CompactionFilter::Decision::kKeep);
	factory.subcompactionEnded(1);
	EXPECT_FALSE(factory.compactionEnded(1));

	RecordCompactionFilterFactory::subcompactionBegan();
	EXPECT_EQ(filterValue(expiring(0)), rocksdb::CompactionFilter::Decision::kRemove);
	factory.subcompactionEnded(2);
	// A job that ends while the removing one is still running sees nothing.
	EXPECT_FALSE(factory.compactionEnded(3));
	EXPECT_TRUE(factory.compactionEnded(2));
	EXPECT_FALSE(factory.compactionEnded(2));

	// A removal whose subcompaction never reported is not carried to the next one.
	EXPECT_EQ(filterValue(expiring(0)), rocksdb::CompactionFilter::Decision::kRemove);
	RecordCompactionFilterFactory::subcompactionBegan();
	factory.subcompactionEnded(4);
	EXPECT_FALSE(factory.compactionEnded(4));
}

TEST(RecordCompactionFilter, FactoryFiltersOnlyAnAttachedDatabaseWithRules) {
	const std::filesystem::path dir = std::filesystem::temp_directory_path() / "rocksdb-js-record-compaction-filter";
	std::filesystem::remove_all(dir);

	auto factory = std::make_shared<RecordCompactionFilterFactory>();
	rocksdb::Options options;
	options.create_if_missing = true;
	options.compaction_filter_factory = factory;
	std::unique_ptr<rocksdb::DB> db;
	ASSERT_TRUE(rocksdb::DB::Open(options, dir.string(), &db).ok());

	const double nowMs = std::chrono::duration<double, std::milli>(
		std::chrono::system_clock::now().time_since_epoch()
	)
							 .count();
	const auto write = [&](const std::string& key, const std::string& value) {
		ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), key, value).ok());
		ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
	};
	const auto exists = [&](const std::string& key) {
		std::string value;
		return db->Get(rocksdb::ReadOptions(), key, &value).ok();
	};
	const uint32_t columnFamilyId = db->DefaultColumnFamily()->GetID();

	factory->setRules(columnFamilyId, bothRules());
	EXPECT_FALSE(factory->getRules(columnFamilyId).has_value());
	factory->reserveRules(columnFamilyId);
	factory->setRules(columnFamilyId, bothRules());
	write("a", expiring(nowMs - DAY));
	ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
	EXPECT_TRUE(exists("a"));

	factory->attach(db->GetRootDB());
	factory->setRules(columnFamilyId, RecordCompactionRules());
	write("b", expiring(nowMs - DAY));
	ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
	EXPECT_TRUE(exists("a"));
	EXPECT_TRUE(exists("b"));

	// Attached with rules, and a snapshot taken now holds nothing that expired a day ago.
	factory->setRules(columnFamilyId, bothRules());
	write("live", expiring(nowMs + DAY));
	const rocksdb::Snapshot* snapshot = db->GetSnapshot();
	ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
	db->ReleaseSnapshot(snapshot);
	EXPECT_FALSE(exists("a"));
	EXPECT_FALSE(exists("b"));
	EXPECT_TRUE(exists("live"));

	factory->forgetRules(columnFamilyId);
	write("c", expiring(nowMs - DAY));
	ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
	EXPECT_TRUE(exists("c"));

	db.reset();
	std::filesystem::remove_all(dir);
}
