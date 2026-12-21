#include <gtest/gtest.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include <cerrno>
#include "core/exception.h"
#include "core/platform.h"
#include "transaction_log/transaction_log_entry.h"
#include "transaction_log/transaction_log_policy.h"
#include "transaction_log/transaction_log_store.h"

namespace {

using rocksdb_js::TransactionLogPolicy;
using rocksdb_js::TransactionLogPolicyRecordState;
using rocksdb_js::TransactionLogPolicyRequest;
using rocksdb_js::TransactionLogPolicyResolution;

constexpr uint64_t DAY_MS = 24ULL * 60 * 60 * 1000;
constexpr uint64_t YEAR_MS = 365 * DAY_MS;
constexpr uint32_t MB = 1024 * 1024;

const TransactionLogPolicy databasePolicy = { 3 * DAY_MS, 16 * MB, 0.75f };

std::filesystem::path uniquePolicyPath() {
	auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
	auto path = std::filesystem::temp_directory_path() / ("rocksdb-js-policy-" + std::to_string(nonce)) / "store";
	std::filesystem::create_directories(path);
	return path;
}

std::string readFile(const std::filesystem::path& path) {
	std::ifstream in(path, std::ios::binary);
	return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

void writeFile(const std::filesystem::path& path, const std::string& contents) {
	std::ofstream out(path, std::ios::binary | std::ios::trunc);
	out.write(contents.data(), static_cast<std::streamsize>(contents.size()));
}

std::string resolveError(
	TransactionLogPolicyRecordState state,
	const TransactionLogPolicy& recorded,
	const TransactionLogPolicyRequest& request,
	const TransactionLogPolicy& database = databasePolicy
) {
	try {
		rocksdb_js::resolveTransactionLogPolicy("tier", state, recorded, &request, database);
	} catch (const rocksdb_js::DBException& e) {
		return e.what();
	}
	return {};
}

// A segment whose only batch is committed and reported flushed, last written `age` ago.
void writeFlushedSegment(const std::filesystem::path& storePath, std::chrono::hours age) {
	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"store", storePath, 0, std::chrono::milliseconds(0), 0
		);
		std::string payload = "entry";
		rocksdb_js::TransactionLogEntryBatch batch(1001.0);
		batch.addEntry(std::make_unique<rocksdb_js::TransactionLogEntry>(
			nullptr, payload.data(), static_cast<uint32_t>(payload.size())
		));
		rocksdb_js::LogPosition position;
		store->writeBatch(batch, position);
		store->commitFinished(position, []() -> rocksdb::SequenceNumber { return 10; });
		store->databaseFlushed(10);
		store->close();
	}
	std::filesystem::last_write_time(storePath / "1.txnlog", std::filesystem::file_time_type::clock::now() - age);
}

} // namespace

TEST(TransactionLogPolicy, RecordRoundTripsAYearOfRetention) {
	TransactionLogPolicy policy = { YEAR_MS, 4 * MB, 0.9f };
	ASSERT_EQ(policy.retentionMs, 31536000000ULL);
	std::string record = rocksdb_js::encodeTransactionLogPolicyRecord(policy);
	ASSERT_EQ(record.size(), rocksdb_js::TRANSACTION_LOG_POLICY_RECORD_SIZE);

	TransactionLogPolicy decoded;
	ASSERT_TRUE(rocksdb_js::decodeTransactionLogPolicyRecord(record.data(), record.size(), decoded));
	EXPECT_EQ(decoded, policy);
}

TEST(TransactionLogPolicy, DecodeRejectsDamagedAndInvalidRecords) {
	TransactionLogPolicy decoded;
	std::string record = rocksdb_js::encodeTransactionLogPolicyRecord({ YEAR_MS, 4 * MB, 0.5f });

	std::string flipped = record;
	flipped[10] ^= 0x01;
	EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(flipped.data(), flipped.size(), decoded));

	std::string longer = record + std::string(1, '\0');
	EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(longer.data(), longer.size(), decoded));
	EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(record.data(), record.size() - 1, decoded));
	EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(record.data(), 0, decoded));

	// A record that checks out but holds values no open would accept.
	for (const TransactionLogPolicy& invalid : std::vector<TransactionLogPolicy>{
			 { 0, 4 * MB, 0.5f },
			 { YEAR_MS, 0, 0.5f },
			 { YEAR_MS, 4 * MB, 1.5f },
			 { YEAR_MS, 4 * MB, -0.1f },
			 { 2, 4 * MB, 0.9f },
			 { YEAR_MS, 4 * MB, 1.0f },
		 }) {
		std::string encoded = rocksdb_js::encodeTransactionLogPolicyRecord(invalid);
		EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(encoded.data(), encoded.size(), decoded))
			<< invalid.retentionMs << " " << invalid.maxFileSize << " " << invalid.maxAgeThreshold;
	}
}

TEST(TransactionLogPolicy, ValidationUsesTheAppendPathsRotationInterval) {
	EXPECT_TRUE(rocksdb_js::transactionLogPolicyError({ YEAR_MS, 4 * MB, 0.9f }).empty());
	// Rotating by size only never divides the retention.
	EXPECT_TRUE(rocksdb_js::transactionLogPolicyError({ 1, 4 * MB, 0.0f }).empty());
	EXPECT_TRUE(rocksdb_js::transactionLogPolicyError({ 2, 4 * MB, 0.5f }).empty());
	EXPECT_FALSE(rocksdb_js::transactionLogPolicyError({ 2, 4 * MB, 0.9f }).empty());
	// The closest double below 1 narrows to 1.0f, which would rotate on every append.
	float narrowed = static_cast<float>(0.99999999999);
	ASSERT_EQ(narrowed, 1.0f);
	EXPECT_FALSE(rocksdb_js::transactionLogPolicyError({ YEAR_MS, 4 * MB, narrowed }).empty());
	EXPECT_EQ(rocksdb_js::transactionLogRotationInterval(std::chrono::milliseconds(3 * DAY_MS), 0.75f).count(), 64800000);
}

TEST(TransactionLogPolicy, RecordIsWrittenReplacedAndRemovedOnDisk) {
	auto storePath = uniquePolicyPath();
	TransactionLogPolicy policy;
	EXPECT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Absent);

	rocksdb_js::writeTransactionLogPolicyRecord(storePath, { YEAR_MS, 4 * MB, 0.9f });
	ASSERT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Valid);
	EXPECT_EQ(policy.retentionMs, YEAR_MS);

	rocksdb_js::writeTransactionLogPolicyRecord(storePath, { 30 * DAY_MS, 8 * MB, 0.5f });
	ASSERT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Valid);
	EXPECT_EQ(policy, (TransactionLogPolicy{ 30 * DAY_MS, 8 * MB, 0.5f }));
	// The temporary file a replace goes through does not stay behind.
	size_t files = 0;
	for (const auto& entry : std::filesystem::directory_iterator(storePath)) {
		EXPECT_EQ(entry.path().filename().string(), TRANSACTION_LOG_POLICY_RECORD_NAME);
		files++;
	}
	EXPECT_EQ(files, 1u);

	writeFile(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME, "not a policy");
	EXPECT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Unreadable);

	rocksdb_js::removeTransactionLogPolicyRecord(storePath);
	EXPECT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Absent);
	// Removing what is already gone is not an error.
	rocksdb_js::removeTransactionLogPolicyRecord(storePath);

	std::filesystem::remove_all(storePath.parent_path());
}

#ifndef _WIN32
TEST(TransactionLogPolicy, AChangeWhoseDirectorySyncFailedIsConfirmedByTheRetry) {
	auto storePath = uniquePolicyPath();
	const TransactionLogPolicy year = { YEAR_MS, 4 * MB, 0.9f };
	TransactionLogPolicy policy;
	auto confirmError = [&]() -> std::string {
		try {
			rocksdb_js::confirmTransactionLogPolicyRecord(storePath);
		} catch (const rocksdb_js::DBException& e) {
			return e.what();
		}
		return {};
	};

	rocksdb_js::directorySyncErrnoForTesting.store(EIO);
	EXPECT_THROW(rocksdb_js::writeTransactionLogPolicyRecord(storePath, year), rocksdb_js::DBException);
	// The record is in place, so the retry's entry asks for what is already there.
	ASSERT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Valid);
	EXPECT_EQ(policy, year);
	EXPECT_NE(confirmError().find("could not be confirmed"), std::string::npos);

	// The same for a removal: the retry finds no record.
	EXPECT_THROW(rocksdb_js::removeTransactionLogPolicyRecord(storePath), rocksdb_js::DBException);
	EXPECT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Absent);
	EXPECT_NE(confirmError().find("could not be confirmed"), std::string::npos);

	// A filesystem with no directory sync is a limit, as it is for the write itself.
	rocksdb_js::directorySyncErrnoForTesting.store(EINVAL);
	EXPECT_EQ(confirmError(), "");
	rocksdb_js::directorySyncErrnoForTesting.store(0);
	EXPECT_EQ(confirmError(), "");

	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogPolicy, LinksAreNeverWrittenThrough) {
	auto storePath = uniquePolicyPath();
	auto victim = storePath.parent_path() / "victim";
	writeFile(victim, "untouched");

	// A leftover temporary name that links elsewhere: the write must replace the link, not follow it.
	for (int i = 0; i < 256; i++) {
		std::filesystem::create_symlink(victim, storePath / (TRANSACTION_LOG_POLICY_RECORD_NAME ".tmp-" + std::to_string(i)));
	}
	rocksdb_js::writeTransactionLogPolicyRecord(storePath, { YEAR_MS, 4 * MB, 0.9f });
	EXPECT_EQ(readFile(victim), "untouched");

	// A record that is itself a link is not this store's record.
	std::filesystem::remove(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME);
	writeFile(victim, rocksdb_js::encodeTransactionLogPolicyRecord({ YEAR_MS, 4 * MB, 0.9f }));
	std::filesystem::create_symlink(victim, storePath / TRANSACTION_LOG_POLICY_RECORD_NAME);
	TransactionLogPolicy policy;
	EXPECT_EQ(rocksdb_js::readTransactionLogPolicyRecord(storePath, policy), TransactionLogPolicyRecordState::Unreadable);

	std::filesystem::remove_all(storePath.parent_path());
}
#endif

TEST(TransactionLogPolicy, ALogWithoutARecordOrEntryRunsWithTheDatabaseOptions) {
	auto resolution = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Absent, {}, nullptr, databasePolicy
	);
	EXPECT_EQ(resolution.policy, databasePolicy);
	EXPECT_FALSE(resolution.recorded);
	EXPECT_FALSE(resolution.hold);
	EXPECT_EQ(resolution.action, TransactionLogPolicyResolution::Action::None);
}

TEST(TransactionLogPolicy, ARecordAppliesToAnOpenThatLeavesTheLogOut) {
	TransactionLogPolicy recorded = { YEAR_MS, 4 * MB, 0.9f };
	auto resolution = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Valid, recorded, nullptr, databasePolicy
	);
	EXPECT_EQ(resolution.policy, recorded);
	EXPECT_TRUE(resolution.recorded);
	EXPECT_FALSE(resolution.hold);
	EXPECT_EQ(resolution.action, TransactionLogPolicyResolution::Action::None);

	// The opener's retention is off: the record still cuts segments, and nothing is deleted by age.
	TransactionLogPolicy off = databasePolicy;
	off.retentionMs = 0;
	resolution = rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Valid, recorded, nullptr, off);
	EXPECT_EQ(resolution.policy, recorded);
	EXPECT_TRUE(resolution.hold);
}

TEST(TransactionLogPolicy, AnEntryFillsWhatItLeavesOutOnlyWhenNothingIsRecorded) {
	TransactionLogPolicyRequest request;
	request.retentionMs = YEAR_MS;
	auto created = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Absent, {}, &request, databasePolicy
	);
	EXPECT_EQ(created.policy, (TransactionLogPolicy{ YEAR_MS, 16 * MB, 0.75f }));
	EXPECT_TRUE(created.recorded);
	EXPECT_EQ(created.action, TransactionLogPolicyResolution::Action::Write);

	// A later entry that names only the size keeps the recorded year, whatever the database says.
	TransactionLogPolicyRequest sizeOnly;
	sizeOnly.maxFileSize = 4 * MB;
	auto merged = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Valid, created.policy, &sizeOnly, { DAY_MS, 32 * MB, 0.25f }
	);
	EXPECT_EQ(merged.policy, (TransactionLogPolicy{ YEAR_MS, 4 * MB, 0.75f }));
	EXPECT_EQ(merged.action, TransactionLogPolicyResolution::Action::Write);

	// An entry that changes nothing writes nothing, and still has the record's directory synced.
	auto unchanged = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Valid, merged.policy, &sizeOnly, databasePolicy
	);
	EXPECT_EQ(unchanged.policy, merged.policy);
	EXPECT_EQ(unchanged.action, TransactionLogPolicyResolution::Action::Confirm);
}

TEST(TransactionLogPolicy, AnEntryFillsWhatItLeavesOutFromItsOwnOpenersDatabaseOptions) {
	// The path was registered by another handle, with the three-day default.
	TransactionLogPolicyRequest request;
	request.maxFileSize = 4 * MB;
	request.databasePolicy = TransactionLogPolicy{ 30 * DAY_MS, 32 * MB, 0.5f };
	auto created = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Absent, {}, &request, databasePolicy
	);
	EXPECT_EQ(created.policy, (TransactionLogPolicy{ 30 * DAY_MS, 4 * MB, 0.5f }));
	EXPECT_EQ(created.action, TransactionLogPolicyResolution::Action::Write);

	const TransactionLogPolicy year = { YEAR_MS, 16 * MB, 0.75f };
	auto merged = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Valid, year, &request, databasePolicy
	);
	EXPECT_EQ(merged.policy, (TransactionLogPolicy{ YEAR_MS, 4 * MB, 0.75f }));

	// An opener whose retention is off gives the entry no retention to fill in.
	request.databasePolicy->retentionMs = 0;
	EXPECT_THROW(
		rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Absent, {}, &request, databasePolicy),
		rocksdb_js::DBException
	);

	TransactionLogPolicyRequest other;
	other.maxFileSize = 4 * MB;
	other.databasePolicy = TransactionLogPolicy{ 30 * DAY_MS, 32 * MB, 0.5f };
	EXPECT_FALSE(request.agreesWith(other));
	other.retentionMs = YEAR_MS;
	EXPECT_TRUE(request.agreesWith(other));
	EXPECT_STREQ(request.databaseSettingUnlike({ 30 * DAY_MS, 4 * MB, 0.5f }), "transactionLogRetention");
	EXPECT_EQ(other.databaseSettingUnlike({ DAY_MS, 16 * MB, 0.5f }), nullptr);
}

TEST(TransactionLogPolicy, AnEntryAnswersToItsOwnOpenersRetentionNotTheFirstRegistrants) {
	const TransactionLogPolicy thirtyDays = { 30 * DAY_MS, 32 * MB, 0.5f };
	const TransactionLogPolicy year = { YEAR_MS, 4 * MB, 0.9f };
	TransactionLogPolicy off = databasePolicy;
	off.retentionMs = 0;

	// A clear under a registrant that keeps three days must not purge what the clearing open keeps.
	TransactionLogPolicyRequest clear;
	clear.clear = true;
	clear.databasePolicy = thirtyDays;
	auto cleared = rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Valid, year, &clear, databasePolicy);
	EXPECT_EQ(cleared.policy, thirtyDays);
	EXPECT_EQ(cleared.action, TransactionLogPolicyResolution::Action::Remove);

	TransactionLogPolicyRequest size;
	size.maxFileSize = 8 * MB;
	size.databasePolicy = thirtyDays;
	auto underOffRegistrant = rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Valid, year, &size, off);
	EXPECT_FALSE(underOffRegistrant.hold);

	size.databasePolicy = off;
	auto fromOffOpener = rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Valid, year, &size, databasePolicy);
	EXPECT_TRUE(fromOffOpener.hold);
	EXPECT_EQ(fromOffOpener.policy.retentionMs, YEAR_MS);

	// Two opens name one retention for a log neither created: either one's retention being off holds it.
	TransactionLogPolicyRequest on;
	on.retentionMs = YEAR_MS;
	on.databasePolicy = thirtyDays;
	TransactionLogPolicyRequest offOpen = on;
	offOpen.databasePolicy->retentionMs = 0;
	ASSERT_TRUE(on.agreesWith(offOpen));
	for (auto [kept, later] : { std::pair{ on, offOpen }, std::pair{ offOpen, on } }) {
		kept.adopt(later);
		auto created = rocksdb_js::resolveTransactionLogPolicy("tier", TransactionLogPolicyRecordState::Absent, {}, &kept, databasePolicy);
		EXPECT_TRUE(created.hold);
		EXPECT_EQ(created.policy.retentionMs, YEAR_MS);
	}
}

TEST(TransactionLogPolicy, ClearRemovesTheRecord) {
	TransactionLogPolicyRequest clear;
	clear.clear = true;
	auto resolution = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Valid, { YEAR_MS, 4 * MB, 0.9f }, &clear, databasePolicy
	);
	EXPECT_EQ(resolution.policy, databasePolicy);
	EXPECT_FALSE(resolution.recorded);
	EXPECT_FALSE(resolution.hold);
	EXPECT_EQ(resolution.action, TransactionLogPolicyResolution::Action::Remove);

	resolution = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Unreadable, {}, &clear, databasePolicy
	);
	EXPECT_FALSE(resolution.hold);
	EXPECT_EQ(resolution.action, TransactionLogPolicyResolution::Action::Remove);

	resolution = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Absent, {}, &clear, databasePolicy
	);
	EXPECT_EQ(resolution.action, TransactionLogPolicyResolution::Action::Confirm);
}

TEST(TransactionLogPolicy, AnUnreadableRecordHoldsRetentionUntilAWholeEntryReplacesIt) {
	auto held = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Unreadable, {}, nullptr, databasePolicy
	);
	EXPECT_EQ(held.policy, databasePolicy);
	EXPECT_TRUE(held.hold);
	EXPECT_TRUE(held.unreadable);
	EXPECT_FALSE(held.recorded);
	EXPECT_EQ(held.action, TransactionLogPolicyResolution::Action::None);

	// The fields a partial entry leaves out would come from the database options, which may retain
	// less than the lost record did.
	TransactionLogPolicyRequest partial;
	partial.maxFileSize = 4 * MB;
	EXPECT_NE(resolveError(TransactionLogPolicyRecordState::Unreadable, {}, partial).find("cannot be read"), std::string::npos);

	TransactionLogPolicyRequest whole;
	whole.retentionMs = YEAR_MS;
	whole.maxFileSize = 4 * MB;
	whole.maxAgeThreshold = 0.9f;
	auto replaced = rocksdb_js::resolveTransactionLogPolicy(
		"tier", TransactionLogPolicyRecordState::Unreadable, {}, &whole, databasePolicy
	);
	EXPECT_EQ(replaced.policy, (TransactionLogPolicy{ YEAR_MS, 4 * MB, 0.9f }));
	EXPECT_FALSE(replaced.hold);
	EXPECT_EQ(replaced.action, TransactionLogPolicyResolution::Action::Write);
}

TEST(TransactionLogPolicy, TheMergedPolicyIsValidatedNotTheEntryAlone) {
	// Each entry is valid by itself; together with the record they rotate on every append.
	TransactionLogPolicyRequest threshold;
	threshold.maxAgeThreshold = 0.9f;
	EXPECT_NE(
		resolveError(TransactionLogPolicyRecordState::Valid, { 2, 4 * MB, 0.5f }, threshold).find("less than 1 ms"),
		std::string::npos
	);

	// Nothing recorded and the database's retention off: the size alone names no retention.
	TransactionLogPolicy off = databasePolicy;
	off.retentionMs = 0;
	TransactionLogPolicyRequest sizeOnly;
	sizeOnly.maxFileSize = 4 * MB;
	EXPECT_NE(
		resolveError(TransactionLogPolicyRecordState::Absent, {}, sizeOnly, off).find("must set retention"),
		std::string::npos
	);

	// A database threshold of 1 is inherited by an entry that does not name one.
	TransactionLogPolicy everyAppend = databasePolicy;
	everyAppend.maxAgeThreshold = 1.0f;
	TransactionLogPolicyRequest retention;
	retention.retentionMs = YEAR_MS;
	EXPECT_NE(
		resolveError(TransactionLogPolicyRecordState::Absent, {}, retention, everyAppend).find("less than 1 ms"),
		std::string::npos
	);
}

TEST(TransactionLogPolicy, LoadPurgesByTheResolvedPolicy) {
	const auto shortRetention = std::chrono::milliseconds(60 * 60 * 1000);

	// Without a policy the database retention applies, as it always has.
	{
		auto storePath = uniquePolicyPath();
		writeFlushedSegment(storePath, std::chrono::hours(48));
		auto store = rocksdb_js::TransactionLogStore::load(storePath, 0, shortRetention, 0, false);
		ASSERT_TRUE(store);
		EXPECT_FALSE(std::filesystem::exists(storePath / "1.txnlog"));
		store->close();
		std::filesystem::remove_all(storePath.parent_path());
	}

	// A recorded year outlasts an opener whose database retention is an hour.
	{
		auto storePath = uniquePolicyPath();
		writeFlushedSegment(storePath, std::chrono::hours(48));
		auto resolution = rocksdb_js::resolveTransactionLogPolicy(
			"store", TransactionLogPolicyRecordState::Valid, { YEAR_MS, 4 * MB, 0.9f }, nullptr, { 60 * 60 * 1000, 16 * MB, 0.0f }
		);
		auto store = rocksdb_js::TransactionLogStore::load(storePath, 0, shortRetention, 0, false, &resolution);
		ASSERT_TRUE(store);
		EXPECT_TRUE(std::filesystem::exists(storePath / "1.txnlog"));
		rocksdb_js::TransactionLogStoreStats stats;
		store->collectStats(stats);
		EXPECT_EQ(stats.retentionMs, YEAR_MS);
		EXPECT_EQ(stats.maxFileSize, 4 * MB);
		EXPECT_TRUE(stats.policyRecorded);
		EXPECT_FALSE(stats.retentionHold);
		store->close();
		std::filesystem::remove_all(storePath.parent_path());
	}

	// A recorded hour purges under an opener whose database retention is a year.
	{
		auto storePath = uniquePolicyPath();
		writeFlushedSegment(storePath, std::chrono::hours(48));
		auto resolution = rocksdb_js::resolveTransactionLogPolicy(
			"store", TransactionLogPolicyRecordState::Valid, { 60 * 60 * 1000, 4 * MB, 0.0f }, nullptr, { YEAR_MS, 16 * MB, 0.0f }
		);
		auto store = rocksdb_js::TransactionLogStore::load(
			storePath, 0, std::chrono::milliseconds(YEAR_MS), 0, false, &resolution
		);
		ASSERT_TRUE(store);
		EXPECT_FALSE(std::filesystem::exists(storePath / "1.txnlog"));
		store->close();
		std::filesystem::remove_all(storePath.parent_path());
	}
}

TEST(TransactionLogPolicy, AHoldDeletesNothingByAgeAndLeavesAnExplicitCutoffWorking) {
	auto storePath = uniquePolicyPath();
	writeFlushedSegment(storePath, std::chrono::hours(48));
	auto resolution = rocksdb_js::resolveTransactionLogPolicy(
		"store", TransactionLogPolicyRecordState::Unreadable, {}, nullptr, { 60 * 60 * 1000, 16 * MB, 0.0f }
	);
	ASSERT_TRUE(resolution.hold);

	auto store = rocksdb_js::TransactionLogStore::load(
		storePath, 0, std::chrono::milliseconds(60 * 60 * 1000), 0, false, &resolution
	);
	ASSERT_TRUE(store);
	EXPECT_TRUE(std::filesystem::exists(storePath / "1.txnlog"));
	store->purge(nullptr, false, 0);
	EXPECT_TRUE(std::filesystem::exists(storePath / "1.txnlog"));
	rocksdb_js::TransactionLogStoreStats stats;
	store->collectStats(stats);
	EXPECT_TRUE(stats.retentionHold);
	EXPECT_EQ(stats.purgeableFiles, 0u);

	uint64_t cutoff = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	)
			.count());
	store->purge(nullptr, false, cutoff);
	EXPECT_FALSE(std::filesystem::exists(storePath / "1.txnlog"));

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogPolicy, ACallersSuppressionAppliesToThatPurgeOnly) {
	auto storePath = uniquePolicyPath();
	writeFlushedSegment(storePath, std::chrono::hours(48));
	// Loaded with retention off so load() itself purges nothing, then given an hour.
	auto store = rocksdb_js::TransactionLogStore::load(storePath, 0, std::chrono::milliseconds(0), 0, false);
	ASSERT_TRUE(store);
	store->retentionMs = std::chrono::milliseconds(60 * 60 * 1000);

	store->purge(nullptr, false, 0, false, /*suppressAge=*/true);
	EXPECT_TRUE(std::filesystem::exists(storePath / "1.txnlog"));
	store->purge(nullptr, false, 0);
	EXPECT_FALSE(std::filesystem::exists(storePath / "1.txnlog"));

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogPolicy, ThePolicyOutlivesADestroyThatLeavesTheDirectory) {
	auto storePath = uniquePolicyPath();
	rocksdb_js::writeTransactionLogPolicyRecord(storePath, { YEAR_MS, 4 * MB, 0.9f });
	writeFile(storePath / "txn.state", "12345678");
	writeFile(storePath / "1.txnlog", "segment");

	rocksdb_js::removeTransactionLogStoreDirectory(storePath, /*keepRecord=*/true);
	EXPECT_EQ(readFile(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME).size(), rocksdb_js::TRANSACTION_LOG_POLICY_RECORD_SIZE);
	EXPECT_FALSE(std::filesystem::exists(storePath / "1.txnlog"));
	EXPECT_FALSE(std::filesystem::exists(storePath / "txn.state"));

	rocksdb_js::removeTransactionLogStoreDirectory(storePath);
	EXPECT_FALSE(std::filesystem::exists(storePath));

	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogPolicy, ABackupCarriesTheRecordedPolicy) {
	auto storePath = uniquePolicyPath();
	TransactionLogPolicy recorded = { YEAR_MS, 4 * MB, 0.9f };
	auto resolution = rocksdb_js::resolveTransactionLogPolicy(
		"store", TransactionLogPolicyRecordState::Valid, recorded, nullptr, databasePolicy
	);
	auto store = rocksdb_js::TransactionLogStore::load(
		storePath, 0, std::chrono::milliseconds(databasePolicy.retentionMs), 0, false, &resolution
	);
	ASSERT_TRUE(store);

	// An empty log still carries its policy: it protects whatever the restored log writes next.
	auto entries = store->snapshotForBackup();
	auto policyEntry = std::find_if(entries.begin(), entries.end(), [](const auto& entry) {
		return entry.relativeName == TRANSACTION_LOG_POLICY_RECORD_NAME;
	});
	ASSERT_NE(policyEntry, entries.end());
	TransactionLogPolicy decoded;
	ASSERT_TRUE(rocksdb_js::decodeTransactionLogPolicyRecord(
		policyEntry->inlineContents.data(), policyEntry->inlineContents.size(), decoded
	));
	EXPECT_EQ(decoded, recorded);
	store->close();

	// An unreadable record is carried as an unreadable one, never as the bytes behind its name.
	writeFile(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME, rocksdb_js::encodeTransactionLogPolicyRecord(recorded));
	auto unreadable = rocksdb_js::resolveTransactionLogPolicy(
		"store", TransactionLogPolicyRecordState::Unreadable, {}, nullptr, databasePolicy
	);
	auto held = rocksdb_js::TransactionLogStore::load(
		storePath, 0, std::chrono::milliseconds(databasePolicy.retentionMs), 0, false, &unreadable
	);
	ASSERT_TRUE(held);
	entries = held->snapshotForBackup();
	policyEntry = std::find_if(entries.begin(), entries.end(), [](const auto& entry) {
		return entry.relativeName == TRANSACTION_LOG_POLICY_RECORD_NAME;
	});
	ASSERT_NE(policyEntry, entries.end());
	ASSERT_FALSE(policyEntry->inlineContents.empty());
	EXPECT_FALSE(rocksdb_js::decodeTransactionLogPolicyRecord(
		policyEntry->inlineContents.data(), policyEntry->inlineContents.size(), decoded
	));
	held->close();
	std::filesystem::remove(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME);

	// A log with no policy adds nothing to its backup.
	auto plain = rocksdb_js::TransactionLogStore::load(
		storePath, 0, std::chrono::milliseconds(databasePolicy.retentionMs), 0, false
	);
	ASSERT_TRUE(plain);
	for (const auto& entry : plain->snapshotForBackup()) {
		EXPECT_NE(entry.relativeName, TRANSACTION_LOG_POLICY_RECORD_NAME);
	}
	plain->close();

	std::filesystem::remove_all(storePath.parent_path());
}
