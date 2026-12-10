#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "core/test_seam.h"
#include "transaction_log/transaction_log_entry.h"
#include "transaction_log/transaction_log_file.h"
#include "transaction_log/transaction_log_store.h"

namespace {

using rocksdb_js::LastCommitted;
using rocksdb_js::LogPosition;
using rocksdb_js::TransactionLogEntry;
using rocksdb_js::TransactionLogEntryBatch;
using rocksdb_js::TransactionLogStore;
using rocksdb_js::TransactionLogStoreStats;

constexpr double T1 = 1770000000001.0;
constexpr double T2 = 1770000000002.0;
constexpr double T3 = 1770000000003.0;
constexpr double T4 = 1770000000004.0;

struct Written {
	LogPosition key;
	LogPosition start;
};

struct StoreFixture {
	std::filesystem::path root;
	std::shared_ptr<TransactionLogStore> store;

	explicit StoreFixture(uint32_t maxFileSize = 0) {
		auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
		this->root = std::filesystem::temp_directory_path() / ("rocksdb-js-last-committed-" + std::to_string(nonce));
		this->open(maxFileSize);
	}

	void open(uint32_t maxFileSize = 0) {
		this->store = std::make_shared<TransactionLogStore>(
			"store", this->root / "store", maxFileSize, std::chrono::milliseconds(0), 0
		);
	}

	~StoreFixture() {
		this->store.reset();
		std::error_code ignored;
		std::filesystem::remove_all(this->root, ignored);
	}

	Written write(double timestamp, std::vector<std::string> payloads = { "x" }) {
		TransactionLogEntryBatch batch(timestamp);
		for (auto& payload : payloads) {
			batch.addEntry(std::make_unique<TransactionLogEntry>(nullptr, payload.data(), static_cast<uint32_t>(payload.size())));
		}
		Written written;
		this->store->writeBatch(batch, written.key, &written.start);
		return written;
	}

	void commit(const Written& written) {
		this->store->commitFinished(written.key, []() -> rocksdb::SequenceNumber { return 1; });
	}

	TransactionLogStoreStats stats() {
		TransactionLogStoreStats stats;
		this->store->collectStats(stats);
		LastCommitted committed = this->store->getLastCommitted();
		EXPECT_EQ(committed.end.logSequenceNumber, stats.lastCommittedPosition.logSequenceNumber);
		EXPECT_EQ(committed.end.positionInLogFile, stats.lastCommittedPosition.positionInLogFile);
		EXPECT_EQ(committed.transaction.start.logSequenceNumber, stats.lastCommittedTransaction.start.logSequenceNumber);
		EXPECT_EQ(committed.transaction.start.positionInLogFile, stats.lastCommittedTransaction.start.positionInLogFile);
		EXPECT_EQ(committed.transaction.timestamp, stats.lastCommittedTransaction.timestamp);
		return stats;
	}
};

void expectTransaction(const TransactionLogStoreStats& stats, const Written& written, double timestamp) {
	ASSERT_TRUE(static_cast<bool>(stats.lastCommittedTransaction));
	EXPECT_EQ(stats.lastCommittedTransaction.start.logSequenceNumber, written.start.logSequenceNumber);
	EXPECT_EQ(stats.lastCommittedTransaction.start.positionInLogFile, written.start.positionInLogFile);
	EXPECT_EQ(stats.lastCommittedTransaction.timestamp, timestamp);
}

void expectHead(const TransactionLogStoreStats& stats, LogPosition head) {
	EXPECT_EQ(stats.lastCommittedPosition.logSequenceNumber, head.logSequenceNumber);
	EXPECT_EQ(stats.lastCommittedPosition.positionInLogFile, head.positionInLogFile);
}

} // namespace

TEST(TransactionLogLastCommitted, UnknownUntilABatchCommits) {
	StoreFixture fixture;
	EXPECT_FALSE(static_cast<bool>(fixture.stats().lastCommittedTransaction));

	auto a = fixture.write(T1, { "a", "bb" });
	EXPECT_FALSE(static_cast<bool>(fixture.stats().lastCommittedTransaction));

	fixture.commit(a);
	auto stats = fixture.stats();
	expectTransaction(stats, a, T1);
	EXPECT_EQ(a.start.positionInLogFile, static_cast<uint32_t>(TRANSACTION_LOG_FILE_HEADER_SIZE));
	expectHead(stats, stats.nextLogPosition);
}

TEST(TransactionLogLastCommitted, FollowsTheHeadWhenCommitsFinishOutOfOrder) {
	StoreFixture fixture;
	auto a = fixture.write(T1);
	auto b = fixture.write(T2);
	auto c = fixture.write(T3);

	fixture.commit(c);
	auto stats = fixture.stats();
	EXPECT_FALSE(static_cast<bool>(stats.lastCommittedTransaction));
	expectHead(stats, a.key);

	fixture.commit(a);
	stats = fixture.stats();
	expectTransaction(stats, a, T1);
	expectHead(stats, b.key);

	auto d = fixture.write(T4);
	fixture.commit(d);
	stats = fixture.stats();
	expectTransaction(stats, a, T1);
	expectHead(stats, b.key);

	fixture.commit(b);
	stats = fixture.stats();
	expectTransaction(stats, d, T4);
	expectHead(stats, stats.nextLogPosition);
}

TEST(TransactionLogLastCommitted, ARetriedBatchKeepsItsPositionAndHoldsTheHead) {
	StoreFixture fixture;
	auto first = fixture.write(T1);
	fixture.commit(first);
	auto retried = fixture.write(T2);
	auto later = fixture.write(T3);
	fixture.commit(later);
	auto stats = fixture.stats();
	expectTransaction(stats, first, T1);
	expectHead(stats, retried.key);

	fixture.commit(retried);
	stats = fixture.stats();
	expectTransaction(stats, later, T3);
	expectHead(stats, stats.nextLogPosition);
}

TEST(TransactionLogLastCommitted, SkipsABatchMarkedAbortedAndKeepsAnUnmarkedOne) {
	StoreFixture fixture;
	auto a = fixture.write(T1);
	fixture.commit(a);

	auto marked = fixture.write(T2);
	ASSERT_TRUE(fixture.store->cancelBatch(marked.start, T2, marked.key));
	auto stats = fixture.stats();
	expectTransaction(stats, a, T1);
	expectHead(stats, stats.nextLogPosition);

	auto unmarked = fixture.write(T3);
	fixture.store->commitAborted(unmarked.key);
	expectTransaction(fixture.stats(), unmarked, T3);
}

TEST(TransactionLogLastCommitted, AMarkedBatchStillPassesOnTheBatchesCommittedAfterIt) {
	StoreFixture fixture;
	auto pinned = fixture.write(T1);
	auto marked = fixture.write(T2);
	auto c = fixture.write(T3);
	fixture.commit(c);
	ASSERT_TRUE(fixture.store->cancelBatch(marked.start, T2, marked.key));
	EXPECT_FALSE(static_cast<bool>(fixture.stats().lastCommittedTransaction));

	fixture.commit(pinned);
	expectTransaction(fixture.stats(), c, T3);
}

TEST(TransactionLogLastCommitted, AFailedMarkHoldsTheHeadUntilItsRetryExcludesTheBatch) {
	StoreFixture fixture;
	auto a = fixture.write(T1);
	fixture.commit(a);
	auto failing = fixture.write(T2);
	auto c = fixture.write(T3);
	fixture.commit(c);

	abortMarkFailureFlag().store(1);
	EXPECT_FALSE(fixture.store->cancelBatch(failing.start, T2, failing.key));
	auto stats = fixture.stats();
	expectTransaction(stats, a, T1);
	expectHead(stats, failing.key);

	ASSERT_TRUE(fixture.store->retryFailedCancellations());
	stats = fixture.stats();
	expectTransaction(stats, c, T3);
	expectHead(stats, stats.nextLogPosition);
}

TEST(TransactionLogLastCommitted, NamesTheStartInTheEarlierSegmentAfterARotation) {
	// Each batch fills a segment, so every append rotates.
	StoreFixture fixture(64);
	std::string payload(80, 'p');
	auto a = fixture.write(T1, { payload });
	fixture.commit(a);
	auto stats = fixture.stats();
	expectTransaction(stats, a, T1);
	EXPECT_EQ(stats.lastCommittedPosition.logSequenceNumber, a.start.logSequenceNumber + 1);

	auto b = fixture.write(T2, { payload });
	EXPECT_EQ(b.start.logSequenceNumber, a.start.logSequenceNumber + 1);
	EXPECT_EQ(b.start.positionInLogFile, static_cast<uint32_t>(TRANSACTION_LOG_FILE_HEADER_SIZE));
	expectTransaction(fixture.stats(), a, T1);
	fixture.commit(b);
	expectTransaction(fixture.stats(), b, T2);
}

TEST(TransactionLogLastCommitted, UnknownOnceItsSegmentIsPurged) {
	StoreFixture fixture(64);
	std::string payload(80, 'p');
	auto a = fixture.write(T1, { payload });
	fixture.commit(a);
	ASSERT_TRUE(static_cast<bool>(fixture.stats().lastCommittedTransaction));

	fixture.store->databaseFlushed(1);
	auto cutoff = std::chrono::duration_cast<std::chrono::milliseconds>(
					  std::chrono::system_clock::now().time_since_epoch()
				  )
					  .count() +
		60000;
	fixture.store->purge(nullptr, false, static_cast<uint64_t>(cutoff));
	auto stats = fixture.stats();
	EXPECT_EQ(stats.fileCount, 0u);
	EXPECT_FALSE(static_cast<bool>(stats.lastCommittedTransaction));

	auto b = fixture.write(T2, { payload });
	fixture.commit(b);
	expectTransaction(fixture.stats(), b, T2);
}

TEST(TransactionLogLastCommitted, UnknownAfterReopen) {
	StoreFixture fixture;
	auto a = fixture.write(T1);
	fixture.commit(a);
	fixture.store->close();
	fixture.store.reset();

	fixture.store = TransactionLogStore::load(fixture.root / "store", 0, std::chrono::milliseconds(0), 0);
	auto stats = fixture.stats();
	EXPECT_TRUE(stats.hasLastCommittedPosition);
	EXPECT_FALSE(static_cast<bool>(stats.lastCommittedTransaction));
}

TEST(TransactionLogLastCommitted, TheGetterSeedsTheHeadOfAStoreNothingHasRead) {
	StoreFixture fixture;
	LastCommitted committed = fixture.store->getLastCommitted();
	EXPECT_EQ(committed.end.logSequenceNumber, 1u);
	EXPECT_EQ(committed.end.positionInLogFile, static_cast<uint32_t>(TRANSACTION_LOG_FILE_HEADER_SIZE));
	EXPECT_FALSE(static_cast<bool>(committed.transaction));

	auto a = fixture.write(T1);
	EXPECT_FALSE(static_cast<bool>(fixture.store->getLastCommitted().transaction));
	fixture.commit(a);
	committed = fixture.store->getLastCommitted();
	EXPECT_EQ(committed.transaction.start.positionInLogFile, a.start.positionInLogFile);
	EXPECT_EQ(committed.transaction.timestamp, T1);
}

TEST(TransactionLogLastCommitted, TheGetterDoesNotWaitForTheDataSetsMutex) {
	StoreFixture fixture;
	auto a = fixture.write(T1);
	fixture.commit(a);
	fixture.stats();

	std::unique_lock<std::mutex> held(fixture.store->dataSetsMutex);
	auto read = std::async(std::launch::async, [&]() { return fixture.store->getLastCommitted(); });
	const bool returned = read.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	held.unlock();
	ASSERT_TRUE(returned);
	EXPECT_EQ(read.get().transaction.timestamp, T1);
}

TEST(TransactionLogLastCommitted, AClosedStoreNoLongerNamesATransaction) {
	StoreFixture fixture;
	fixture.commit(fixture.write(T1));
	ASSERT_TRUE(static_cast<bool>(fixture.store->getLastCommitted().transaction));
	fixture.store->close();
	EXPECT_FALSE(static_cast<bool>(fixture.store->getLastCommitted().transaction));
}

TEST(TransactionLogLastCommitted, TheGettersPartsAgreeWhileBatchesCommit) {
	StoreFixture fixture;
	fixture.stats();
	// one "x" entry per batch, committed in write order: the head is always the end of the batch named
	const uint32_t batchSize = TRANSACTION_LOG_ENTRY_HEADER_SIZE + 1;
	std::atomic<bool> done{ false };
	uint64_t withTransaction = 0;
	uint64_t disagreements = 0;
	std::thread reader([&]() {
		while (!done.load()) {
			LastCommitted committed = fixture.store->getLastCommitted();
			if (!committed.transaction) {
				continue;
			}
			withTransaction++;
			if (committed.end.logSequenceNumber != committed.transaction.start.logSequenceNumber ||
				committed.end.positionInLogFile != committed.transaction.start.positionInLogFile + batchSize) {
				disagreements++;
			}
		}
	});
	for (int i = 0; i < 20000; i++) {
		fixture.commit(fixture.write(T1 + i));
	}
	done.store(true);
	reader.join();
	EXPECT_GT(withTransaction, 0u);
	EXPECT_EQ(disagreements, 0u);
}

TEST(TransactionLogLastCommitted, SuccessiveReadsOfTheCellNeverGoBackwards) {
	rocksdb_js::LastCommittedCell cell;
	std::atomic<bool> done{ false };
	std::atomic<uint64_t> backwards{ 0 };
	std::atomic<uint64_t> disagreements{ 0 };
	std::vector<std::thread> readers;
	for (int i = 0; i < 4; i++) {
		readers.emplace_back([&]() {
			uint32_t last = 0;
			while (!done.load()) {
				LastCommitted value = cell.read();
				if (value.end.positionInLogFile < last) {
					backwards++;
				}
				last = value.end.positionInLogFile;
				if (last != 0 && value.transaction.start.positionInLogFile + 1 != last) {
					disagreements++;
				}
			}
		});
	}
	for (uint32_t k = 1; k <= 5000000; k++) {
		LastCommitted value;
		value.end = { k, 1 };
		value.transaction.start = { k - 1, 1 };
		value.transaction.timestamp = k;
		cell.publish(value);
	}
	done.store(true);
	for (auto& reader : readers) {
		reader.join();
	}
	EXPECT_EQ(backwards.load(), 0u);
	EXPECT_EQ(disagreements.load(), 0u);
}
