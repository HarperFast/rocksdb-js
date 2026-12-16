#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include "core/record_compaction_filter.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"

using rocksdb_js::RecordCompactionFilter;
using rocksdb_js::RecordCompactionFilterFactory;
using rocksdb_js::RecordCompactionRules;
using rocksdb_js::recordFilterRejection;
using rocksdb_js::resolveCompactionCutoffMs;

using Decision = rocksdb::CompactionFilter::Decision;
using ValueType = rocksdb::CompactionFilter::ValueType;

namespace {

constexpr double NOW = 1.8e12;
constexpr double DAY = 24.0 * 60 * 60 * 1000;

double wallClockMs() {
	return std::chrono::duration<double, std::milli>(std::chrono::system_clock::now().time_since_epoch()).count();
}

struct Recorded {
	int result = 0;
	int calls = 0;
	std::string key;
	std::string value;
	double cutoffMs = 0;
};

extern "C" int recordingDecide(
	void* ctx,
	const uint8_t* key,
	size_t keyLength,
	const uint8_t* value,
	size_t valueLength,
	double cutoffMs
) {
	auto* recorded = static_cast<Recorded*>(ctx);
	++recorded->calls;
	recorded->key.assign(reinterpret_cast<const char*>(key), keyLength);
	recorded->value.assign(reinterpret_cast<const char*>(value), valueLength);
	recorded->cutoffMs = cutoffMs;
	return recorded->result;
}

// A value is the decimal time, in epoch milliseconds, after which it may go.
struct DeadlineRules {
	std::atomic<uint64_t> calls{ 0 };
	std::atomic<double> maxCutoffMs{ 0 };
};

extern "C" int deadlineDecide(void* ctx, const uint8_t*, size_t, const uint8_t* value, size_t valueLength, double cutoffMs) {
	auto* rules = static_cast<DeadlineRules*>(ctx);
	rules->calls.fetch_add(1);
	double seen = rules->maxCutoffMs.load();
	while (cutoffMs > seen && !rules->maxCutoffMs.compare_exchange_weak(seen, cutoffMs)) {
	}
	const std::string text(reinterpret_cast<const char*>(value), valueLength);
	return std::strtod(text.c_str(), nullptr) < cutoffMs ? 1 : 0;
}

rocksdb_js_record_filter_v1 filterFor(void* ctx, decltype(rocksdb_js_record_filter_v1::decide) decide) {
	return { ROCKSDB_JS_RECORD_FILTER_ABI_VERSION, 0, ctx, decide };
}

Decision filterValue(const RecordCompactionFilter& filter, const std::string& key, const std::string& value, ValueType type = ValueType::kValue) {
	const rocksdb::Slice slice(value);
	return filter.FilterV3(0, key, type, &slice, nullptr, nullptr, nullptr, nullptr);
}

std::filesystem::path freshDirectory(const char* name) {
	const std::filesystem::path dir = std::filesystem::temp_directory_path() / name;
	std::filesystem::remove_all(dir);
	return dir;
}

} // namespace

TEST(RecordCompactionFilter, RejectsAStructItCannotCall) {
	Recorded recorded;
	rocksdb_js_record_filter_v1 filter = filterFor(&recorded, recordingDecide);
	EXPECT_EQ(recordFilterRejection(&filter), nullptr);
	EXPECT_NE(recordFilterRejection(nullptr), nullptr);

	filter.abi_version = ROCKSDB_JS_RECORD_FILTER_ABI_VERSION + 1;
	EXPECT_NE(recordFilterRejection(&filter), nullptr);
	filter.abi_version = 0;
	EXPECT_NE(recordFilterRejection(&filter), nullptr);

	filter = filterFor(&recorded, recordingDecide);
	filter.reserved = 1;
	EXPECT_NE(recordFilterRejection(&filter), nullptr);

	filter = filterFor(&recorded, nullptr);
	EXPECT_NE(recordFilterRejection(&filter), nullptr);

	// The rules themselves are the provider's: a null ctx is its business.
	filter = filterFor(nullptr, recordingDecide);
	EXPECT_EQ(recordFilterRejection(&filter), nullptr);
}

TEST(RecordCompactionFilter, AsksDecideWithTheRawBytesAndTheCutoff) {
	Recorded recorded;
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);
	const std::string key("k\0ey", 4);
	const std::string value("va\0lue", 6);

	recorded.result = 1;
	EXPECT_EQ(filterValue(filter, key, value), Decision::kRemove);
	EXPECT_EQ(recorded.calls, 1);
	EXPECT_EQ(recorded.key, key);
	EXPECT_EQ(recorded.value, value);
	EXPECT_EQ(recorded.cutoffMs, NOW);

	recorded.result = 0;
	EXPECT_EQ(filterValue(filter, key, value), Decision::kKeep);
	EXPECT_EQ(recorded.calls, 2);
}

TEST(RecordCompactionFilter, OnlyOneRemoves) {
	Recorded recorded;
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);
	for (const int result : { 0, -1, 2, 255, INT_MIN, INT_MAX }) {
		recorded.result = result;
		EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kKeep) << result;
	}
}

TEST(RecordCompactionFilter, PassesEmptyKeysAndValuesWithALengthOfZero) {
	Recorded recorded;
	recorded.key = recorded.value = "stale";
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);
	EXPECT_EQ(filterValue(filter, "", ""), Decision::kKeep);
	EXPECT_EQ(recorded.calls, 1);
	EXPECT_TRUE(recorded.key.empty());
	EXPECT_TRUE(recorded.value.empty());
}

TEST(RecordCompactionFilter, KeepsWhatIsNotAPlainValueWithoutAsking) {
	Recorded recorded;
	recorded.result = 1;
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);

	EXPECT_EQ(filterValue(filter, "key", "value", ValueType::kMergeOperand), Decision::kKeep);
	EXPECT_EQ(filterValue(filter, "key", "value", ValueType::kWideColumnEntity), Decision::kKeep);
	EXPECT_EQ(
		filter.FilterV3(0, "key", ValueType::kValue, nullptr, nullptr, nullptr, nullptr, nullptr),
		Decision::kKeep
	);
	EXPECT_EQ(recorded.calls, 0);
}

TEST(RecordCompactionFilter, ReadsBlobValuesOnlyOnRequest) {
	Recorded recorded;
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	EXPECT_EQ(RecordCompactionFilter({ &native, false }, NOW).FilterBlobByKey(0, "key", nullptr, nullptr), Decision::kKeep);
	EXPECT_EQ(
		RecordCompactionFilter({ &native, true }, NOW).FilterBlobByKey(0, "key", nullptr, nullptr),
		Decision::kUndetermined
	);
	EXPECT_EQ(recorded.calls, 0);
	EXPECT_TRUE(RecordCompactionFilter({ &native, false }, NOW).IgnoreSnapshots());
}

TEST(RecordCompactionFilter, ACompactionKeepsTheFunctionItStartedWith) {
	Recorded first;
	Recorded second;
	first.result = 1;
	rocksdb_js_record_filter_v1 native = filterFor(&first, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);
	native.ctx = &second;
	native.decide = nullptr;
	EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kRemove);
	EXPECT_EQ(first.calls, 1);
	EXPECT_EQ(second.calls, 0);
}

TEST(RecordCompactionFilter, RulesAreTheSameWhenTheyNameTheSameStruct) {
	Recorded recorded;
	const rocksdb_js_record_filter_v1 one = filterFor(&recorded, recordingDecide);
	const rocksdb_js_record_filter_v1 identicalCopy = one;
	EXPECT_EQ((RecordCompactionRules{ &one, false }), (RecordCompactionRules{ &one, false }));
	EXPECT_NE((RecordCompactionRules{ &one, false }), (RecordCompactionRules{ &identicalCopy, false }));
	EXPECT_NE((RecordCompactionRules{ &one, false }), (RecordCompactionRules{ &one, true }));
	EXPECT_TRUE(RecordCompactionRules().empty());
	EXPECT_TRUE((RecordCompactionRules{ nullptr, true }).empty());
	EXPECT_FALSE((RecordCompactionRules{ &one, false }).empty());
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
	Recorded recorded;
	const rocksdb_js_record_filter_v1 native = filterFor(&recorded, recordingDecide);
	const RecordCompactionFilter filter({ &native, false }, NOW);

	RecordCompactionFilterFactory::subcompactionBegan();
	recorded.result = 0;
	EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kKeep);
	// Anything but 1 is a keep, and a keep is not a removal to sweep for.
	recorded.result = 2;
	EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kKeep);
	factory.subcompactionEnded(1);
	EXPECT_FALSE(factory.compactionEnded(1));

	RecordCompactionFilterFactory::subcompactionBegan();
	recorded.result = 1;
	EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kRemove);
	factory.subcompactionEnded(2);
	// A job that ends while the removing one is still running sees nothing.
	EXPECT_FALSE(factory.compactionEnded(3));
	EXPECT_TRUE(factory.compactionEnded(2));
	EXPECT_FALSE(factory.compactionEnded(2));

	// A removal whose subcompaction never reported is not carried to the next one.
	EXPECT_EQ(filterValue(filter, "key", "value"), Decision::kRemove);
	RecordCompactionFilterFactory::subcompactionBegan();
	factory.subcompactionEnded(4);
	EXPECT_FALSE(factory.compactionEnded(4));
}

TEST(RecordCompactionFilter, FactoryFiltersOnlyAnAttachedDatabaseWithRules) {
	const std::filesystem::path dir = freshDirectory("rocksdb-js-record-compaction-filter");

	auto factory = std::make_shared<RecordCompactionFilterFactory>();
	rocksdb::Options options;
	options.create_if_missing = true;
	options.compaction_filter_factory = factory;
	std::unique_ptr<rocksdb::DB> db;
	ASSERT_TRUE(rocksdb::DB::Open(options, dir.string(), &db).ok());

	DeadlineRules deadlines;
	const rocksdb_js_record_filter_v1 native = filterFor(&deadlines, deadlineDecide);
	const RecordCompactionRules rules{ &native, false };
	const double nowMs = wallClockMs();
	const auto write = [&](const std::string& key, double deadlineMs) {
		ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), key, std::to_string(deadlineMs)).ok());
		ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
	};
	const auto exists = [&](const std::string& key) {
		std::string value;
		return db->Get(rocksdb::ReadOptions(), key, &value).ok();
	};
	const auto compact = [&]() {
		ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
	};
	const uint32_t columnFamilyId = db->DefaultColumnFamily()->GetID();

	factory->setRules(columnFamilyId, rules);
	EXPECT_FALSE(factory->getRules(columnFamilyId).has_value());
	factory->reserveRules(columnFamilyId);
	factory->setRules(columnFamilyId, rules);
	write("a", nowMs - DAY);
	compact();
	EXPECT_TRUE(exists("a"));

	factory->attach(db->GetRootDB());
	factory->setRules(columnFamilyId, RecordCompactionRules());
	write("b", nowMs - DAY);
	compact();
	EXPECT_TRUE(exists("a"));
	EXPECT_TRUE(exists("b"));
	// With no native filter there is nothing to read blobs for either.
	factory->setRules(columnFamilyId, RecordCompactionRules{ nullptr, true });
	compact();
	EXPECT_TRUE(exists("a"));
	EXPECT_EQ(deadlines.calls.load(), 0u);

	// A snapshot taken now holds nothing that was due a day ago, and holds
	// what comes due while it is open.
	factory->setRules(columnFamilyId, rules);
	write("live", nowMs + DAY);
	write("dueDuringSnapshot", wallClockMs() + 1200);
	const double beforeSnapshotMs = wallClockMs();
	const rocksdb::Snapshot* snapshot = db->GetSnapshot();
	std::this_thread::sleep_for(std::chrono::milliseconds(2300));
	compact();
	EXPECT_FALSE(exists("a"));
	EXPECT_FALSE(exists("b"));
	EXPECT_TRUE(exists("live"));
	EXPECT_TRUE(exists("dueDuringSnapshot"));
	EXPECT_GT(deadlines.calls.load(), 0u);
	EXPECT_GT(deadlines.maxCutoffMs.load(), nowMs - 1000);
	// Whole seconds can only round the snapshot's time down.
	EXPECT_LE(deadlines.maxCutoffMs.load(), beforeSnapshotMs + 1000);

	db->ReleaseSnapshot(snapshot);
	compact();
	EXPECT_FALSE(exists("dueDuringSnapshot"));
	EXPECT_TRUE(exists("live"));

	factory->forgetRules(columnFamilyId);
	write("c", nowMs - DAY);
	compact();
	EXPECT_TRUE(exists("c"));

	db.reset();
	std::filesystem::remove_all(dir);
}

namespace {

// The first caller waits for a second one, so the test fails (after the wait)
// rather than passing when decide was never entered from two threads at once.
struct OverlapRules {
	std::atomic<uint64_t> calls{ 0 };
	std::atomic<int> inFlight{ 0 };
	std::mutex mutex;
	std::condition_variable overlappedCondition;
	bool overlapped = false;
	std::set<std::thread::id> threads;
};

extern "C" int overlapDecide(void* ctx, const uint8_t*, size_t, const uint8_t* value, size_t valueLength, double) {
	auto* rules = static_cast<OverlapRules*>(ctx);
	rules->calls.fetch_add(1);
	const int entered = rules->inFlight.fetch_add(1) + 1;
	{
		std::unique_lock<std::mutex> lock(rules->mutex);
		rules->threads.insert(std::this_thread::get_id());
		if (entered > 1) {
			rules->overlapped = true;
			rules->overlappedCondition.notify_all();
		} else if (!rules->overlapped) {
			rules->overlappedCondition.wait_for(lock, std::chrono::seconds(10), [&] { return rules->overlapped; });
		}
	}
	rules->inFlight.fetch_sub(1);
	return valueLength > 0 && value[0] == 'd' ? 1 : 0;
}

} // namespace

TEST(RecordCompactionFilter, ConcurrentCompactionsShareOneDecide) {
	constexpr int FAMILIES = 4;
	constexpr int FILES = 4;
	constexpr int KEYS_PER_FILE = 500;
	const std::filesystem::path dir = freshDirectory("rocksdb-js-record-compaction-filter-concurrent");

	auto factory = std::make_shared<RecordCompactionFilterFactory>();
	rocksdb::Options options;
	options.create_if_missing = true;
	options.compaction_filter_factory = factory;
	options.disable_auto_compactions = true;
	options.max_background_jobs = 8;
	options.max_subcompactions = 4;
	std::unique_ptr<rocksdb::DB> db;
	ASSERT_TRUE(rocksdb::DB::Open(options, dir.string(), &db).ok());
	factory->attach(db->GetRootDB());

	OverlapRules overlap;
	const rocksdb_js_record_filter_v1 native = filterFor(&overlap, overlapDecide);
	std::vector<rocksdb::ColumnFamilyHandle*> families(FAMILIES);
	const auto keyFor = [](int file, int index) {
		return "key-" + std::to_string(file) + "-" + std::to_string(1000 + index);
	};
	for (int family = 0; family < FAMILIES; ++family) {
		ASSERT_TRUE(db->CreateColumnFamily(options, "family-" + std::to_string(family), &families[family]).ok());
		factory->reserveRules(families[family]->GetID());
		factory->setRules(families[family]->GetID(), { &native, false });
		for (int file = 0; file < FILES; ++file) {
			for (int index = 0; index < KEYS_PER_FILE; ++index) {
				ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), families[family], keyFor(file, index), index % 2 ? "dead" : "live").ok());
			}
			ASSERT_TRUE(db->Flush(rocksdb::FlushOptions(), families[family]).ok());
		}
	}

	std::vector<std::thread> compactions;
	std::vector<rocksdb::Status> statuses(FAMILIES);
	for (int family = 0; family < FAMILIES; ++family) {
		compactions.emplace_back([&, family] {
			rocksdb::CompactRangeOptions compactOptions;
			compactOptions.exclusive_manual_compaction = false;
			compactOptions.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
			statuses[family] = db->CompactRange(compactOptions, families[family], nullptr, nullptr);
		});
	}
	for (std::thread& compaction : compactions) {
		compaction.join();
	}

	for (int family = 0; family < FAMILIES; ++family) {
		EXPECT_TRUE(statuses[family].ok()) << statuses[family].ToString();
		int live = 0;
		int dead = 0;
		for (int file = 0; file < FILES; ++file) {
			for (int index = 0; index < KEYS_PER_FILE; ++index) {
				std::string value;
				if (db->Get(rocksdb::ReadOptions(), families[family], keyFor(file, index), &value).ok()) {
					++(value == "live" ? live : dead);
				}
			}
		}
		EXPECT_EQ(live, FILES * KEYS_PER_FILE / 2);
		EXPECT_EQ(dead, 0);
	}
	{
		std::lock_guard<std::mutex> lock(overlap.mutex);
		EXPECT_TRUE(overlap.overlapped);
		EXPECT_GT(overlap.threads.size(), 1u);
	}
	EXPECT_GE(overlap.calls.load(), static_cast<uint64_t>(FAMILIES * FILES * KEYS_PER_FILE));

	for (rocksdb::ColumnFamilyHandle* family : families) {
		ASSERT_TRUE(db->DestroyColumnFamilyHandle(family).ok());
	}
	db.reset();
	std::filesystem::remove_all(dir);
}
