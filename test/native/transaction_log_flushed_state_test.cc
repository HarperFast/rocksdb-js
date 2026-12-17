#include <gtest/gtest.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>
#include "core/platform.h"
#include "transaction_log/transaction_log_entry.h"
#include "transaction_log/transaction_log_store.h"

namespace rocksdb_js {

struct TransactionLogStoreTestPeer {
	static void writeFlushedPosition(
		TransactionLogStore& store,
		LogPosition position,
		uint64_t generation
	) {
		store.writeFlushedPosition(position, generation);
	}

	static std::shared_ptr<TransactionLogFile> logFile(TransactionLogStore& store, uint32_t sequenceNumber) {
		return store.getLogFile(sequenceNumber);
	}

	static bool logSyncFailed(TransactionLogStore& store) {
		return store.logSyncFailed.load();
	}

	static uint32_t directorySyncs(TransactionLogStore& store) {
		std::lock_guard<std::mutex> lock(store.syncWalkMutex);
		return store.directorySyncsForTests;
	}

	static void failNextSyncWalkSetup(TransactionLogStore& store) {
		store.beforeSyncWalkSnapshotForTests = [&store]() {
			store.beforeSyncWalkSnapshotForTests = nullptr;
			throw std::bad_alloc();
		};
	}
};

} // namespace rocksdb_js

namespace {

std::filesystem::path uniqueFlushedStatePath() {
	auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
	return std::filesystem::temp_directory_path() /
		("rocksdb-js-flushed-state-" + std::to_string(nonce)) / "store";
}

void expectFlushedPosition(
	rocksdb_js::TransactionLogStore& store,
	uint32_t positionInLogFile,
	uint32_t logSequenceNumber
) {
	auto flushed = store.getLastFlushedPosition();
	EXPECT_EQ(flushed.logSequenceNumber, logSequenceNumber);
	EXPECT_EQ(flushed.positionInLogFile, positionInLogFile);
}

} // namespace

TEST(TransactionLogFlushedState, DestructivePurgeInvalidatesOldFlushCorrelations) {
	auto storePath = uniqueFlushedStatePath();
	auto statePath = storePath / "txn.state";
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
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
	ASSERT_TRUE(std::filesystem::exists(statePath));

	store->purge(nullptr, /*all=*/true, /*before=*/0);
	// Only the purge record outlives a destroy's own purge; the registry removes it with the directory.
	ASSERT_FALSE(std::filesystem::exists(statePath));
	ASSERT_TRUE(std::filesystem::exists(storePath / TRANSACTION_LOG_PURGE_RECORD_NAME));

	// The same RocksDB flush watermark must not republish a position from the
	// segment generation that destroy just removed.
	store->databaseFlushed(10);
	EXPECT_FALSE(std::filesystem::exists(statePath));

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogFlushedState, RejectsFlushSelectedBeforeGenerationChange) {
	auto storePath = uniqueFlushedStatePath();
	auto statePath = storePath / "txn.state";
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);

	auto observedGeneration = store->flushedStateGeneration.load(std::memory_order_relaxed);
	store->flushedStateGeneration.fetch_add(1, std::memory_order_relaxed);
	rocksdb_js::TransactionLogStoreTestPeer::writeFlushedPosition(
		*store, rocksdb_js::LogPosition(100, 1), observedGeneration
	);

	EXPECT_FALSE(std::filesystem::exists(statePath));
	EXPECT_EQ(store->databaseFlushes.load(std::memory_order_relaxed), 0u);

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

// Regression coverage for a writer that retained txn.state's descriptor across
// callbacks: unlinking the pathname left later writes in an orphaned inode.
#ifndef _WIN32
// Windows keeps an open CRT stream's file undeletable, so pathname loss under an
// open stream cannot be staged there.
TEST(TransactionLogFlushedState, RewritesStateFileAfterItIsUnlinked) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);
	auto statePath = storePath / "txn.state";

	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"foo", storePath, 0, std::chrono::milliseconds(0), 0
		);

		store->recentlyCommittedSequencePositions[0] = { 10, rocksdb_js::LogPosition(100, 1) };
		store->databaseFlushed(10);
		ASSERT_TRUE(std::filesystem::exists(statePath));
		expectFlushedPosition(*store, 100, 1);

		std::filesystem::remove(statePath);
		store->recentlyCommittedSequencePositions[1] = { 20, rocksdb_js::LogPosition(200, 2) };
		store->databaseFlushed(20);
		EXPECT_TRUE(std::filesystem::exists(statePath));
		expectFlushedPosition(*store, 200, 2);

		std::filesystem::remove_all(storePath);
		ASSERT_FALSE(std::filesystem::exists(storePath));
		store->recentlyCommittedSequencePositions[2] = { 30, rocksdb_js::LogPosition(300, 3) };
		store->databaseFlushed(30);
		EXPECT_TRUE(std::filesystem::exists(statePath));
		expectFlushedPosition(*store, 300, 3);

		store->close();
	}

	std::filesystem::remove_all(storePath.parent_path());
}
#endif

#ifndef _WIN32
TEST(TransactionLogFlushedState, ReopensReplacedStateFileByPathname) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);
	auto statePath = storePath / "txn.state";
	auto displacedPath = storePath / "txn.state.displaced";

	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"foo", storePath, 0, std::chrono::milliseconds(0), 0
		);
		store->recentlyCommittedSequencePositions[0] = { 10, rocksdb_js::LogPosition(100, 1) };
		store->databaseFlushed(10);
		expectFlushedPosition(*store, 100, 1);

		// Move the pathname away while the old implementation still has its stream
		// open, then install a stale replacement at the original name.
		std::filesystem::rename(statePath, displacedPath);
		rocksdb_js::LogPosition stale(50, 1);
		std::ofstream replacement(statePath, std::ios::binary | std::ios::trunc);
		replacement.write(reinterpret_cast<const char*>(&stale), sizeof(stale));
		replacement.close();

		store->recentlyCommittedSequencePositions[1] = { 20, rocksdb_js::LogPosition(200, 2) };
		store->databaseFlushed(20);
		expectFlushedPosition(*store, 200, 2);

		store->close();
	}

	std::filesystem::remove_all(storePath.parent_path());
}
#endif

#ifndef _WIN32
// The pathname check must run before the unchanged-position shortcut: a flush
// that resolves to the position already recorded still has to restore the file.
TEST(TransactionLogFlushedState, RewritesUnchangedPositionAfterFileIsUnlinked) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);
	auto statePath = storePath / "txn.state";

	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"foo", storePath, 0, std::chrono::milliseconds(0), 0
		);
		store->recentlyCommittedSequencePositions[0] = { 10, rocksdb_js::LogPosition(100, 1) };
		store->databaseFlushed(10);
		ASSERT_TRUE(std::filesystem::exists(statePath));

		std::filesystem::remove(statePath);
		store->databaseFlushed(10);
		EXPECT_TRUE(std::filesystem::exists(statePath));
		expectFlushedPosition(*store, 100, 1);

		auto emptyStore = std::make_shared<rocksdb_js::TransactionLogStore>(
			"bar", storePath.parent_path() / "bar", 0, std::chrono::milliseconds(0), 0
		);
		emptyStore->databaseFlushed(10);
		EXPECT_FALSE(std::filesystem::exists(storePath.parent_path() / "bar"));

		store->close();
		emptyStore->close();
	}

	std::filesystem::remove_all(storePath.parent_path());
}
#endif

#ifndef _WIN32
// A pathname that cannot be checked is not "absent": the write must be left
// unrecorded so the next flush retries, rather than trusting the open stream.
TEST(TransactionLogFlushedState, LeavesPositionUnrecordedWhenPathCannotBeChecked) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);

	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"foo", storePath, 0, std::chrono::milliseconds(0), 0
		);
		store->recentlyCommittedSequencePositions[0] = { 10, rocksdb_js::LogPosition(100, 1) };
		store->databaseFlushed(10);
		ASSERT_EQ(store->databaseFlushes.load(), 1u);

		// no search permission: exists() on a child reports an error, not absence
		std::filesystem::permissions(storePath, std::filesystem::perms::owner_read);
		std::error_code probe;
		(void)std::filesystem::exists(storePath / "txn.state", probe);
		if (!probe) {
			std::filesystem::permissions(storePath, std::filesystem::perms::owner_all);
			store->close();
			std::filesystem::remove_all(storePath.parent_path());
			GTEST_SKIP() << "directory permissions are not enforced for this user";
		}

		store->recentlyCommittedSequencePositions[1] = { 20, rocksdb_js::LogPosition(200, 2) };
		EXPECT_NO_THROW(store->databaseFlushed(20));
		EXPECT_EQ(store->databaseFlushes.load(), 1u);

		std::filesystem::permissions(storePath, std::filesystem::perms::owner_all);
		store->databaseFlushed(20);
		EXPECT_EQ(store->databaseFlushes.load(), 2u);
		expectFlushedPosition(*store, 200, 2);

		store->close();
	}

	std::filesystem::remove_all(storePath.parent_path());
}
#endif

#ifndef _WIN32
// A flush callback that cannot restore the file must report and retry later,
// never throw out of RocksDB's background thread.
TEST(TransactionLogFlushedState, RetriesAfterDirectoryCannotBeRecreated) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);
	auto statePath = storePath / "txn.state";
	auto parent = storePath.parent_path();

	{
		auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
			"foo", storePath, 0, std::chrono::milliseconds(0), 0
		);
		store->recentlyCommittedSequencePositions[0] = { 10, rocksdb_js::LogPosition(100, 1) };
		store->databaseFlushed(10);
		ASSERT_TRUE(std::filesystem::exists(statePath));

		std::filesystem::remove_all(storePath);
		std::filesystem::permissions(parent, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
		std::error_code probe;
		std::filesystem::create_directory(parent / "probe", probe);
		if (!probe) {
			// running as a user the permission bits do not bind (root); nothing to inject
			std::filesystem::permissions(parent, std::filesystem::perms::owner_all);
			store->close();
			std::filesystem::remove_all(parent);
			GTEST_SKIP() << "directory permissions are not enforced for this user";
		}

		store->recentlyCommittedSequencePositions[1] = { 20, rocksdb_js::LogPosition(200, 2) };
		EXPECT_NO_THROW(store->databaseFlushed(20));
		EXPECT_FALSE(std::filesystem::exists(statePath));
		EXPECT_EQ(store->databaseFlushes.load(), 1u);

		std::filesystem::permissions(parent, std::filesystem::perms::owner_all);
		store->databaseFlushed(20);
		EXPECT_TRUE(std::filesystem::exists(statePath));
		expectFlushedPosition(*store, 200, 2);
		EXPECT_EQ(store->databaseFlushes.load(), 2u);

		store->close();
	}

	std::filesystem::remove_all(parent);
}
#endif

// Retention can purge every segment up to the recorded position, leaving txn.state as the
// only record of the highest sequence used, so a flush job completing out of order with an
// older position must not move it back.
TEST(TransactionLogFlushedState, NeverMovesBackToAnOlderPosition) {
	auto storePath = uniqueFlushedStatePath();
	std::filesystem::create_directories(storePath);
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);

	store->recentlyCommittedSequencePositions[0] = { 20, rocksdb_js::LogPosition(200, 2) };
	store->recentlyCommittedSequencePositions[1] = { 10, rocksdb_js::LogPosition(100, 1) };
	store->databaseFlushed(20);
	expectFlushedPosition(*store, 200, 2);

	store->databaseFlushed(10);
	expectFlushedPosition(*store, 200, 2);
	EXPECT_EQ(store->databaseFlushes.load(), 1u);

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogFlushedState, OutOfOrderCommitsKeepFlushCorrelationBehindUnflushedPositions) {
	auto storePath = uniqueFlushedStatePath();
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);

	std::string payload = "entry";
	auto writeOne = [&](double timestamp) {
		rocksdb_js::TransactionLogEntryBatch batch(timestamp);
		batch.addEntry(std::make_unique<rocksdb_js::TransactionLogEntry>(
			nullptr, payload.data(), static_cast<uint32_t>(payload.size())
		));
		rocksdb_js::LogPosition position;
		store->writeBatch(batch, position);
		return position;
	};
	rocksdb_js::LogPosition earlier = writeOne(1001.0);
	rocksdb_js::LogPosition later = writeOne(1002.0);

	// The later log position commits first, at sequence 10, and samples the sequence. Before it
	// publishes, the earlier position commits at sequence 11 and publishes. A sample taken outside
	// the store's lock lets that happen between the sample and the publish, pairing sequence 10
	// with a prefix that covers the earlier position.
	std::mutex mutex;
	std::condition_variable changed;
	std::atomic<rocksdb::SequenceNumber> latest{ 10 };
	bool sampled = false;
	bool earlierPublished = false;
	std::thread laterCommit([&]() {
		store->commitFinished(later, [&]() {
			rocksdb::SequenceNumber sample = latest.load();
			std::unique_lock<std::mutex> lock(mutex);
			sampled = true;
			changed.notify_all();
			changed.wait_for(lock, std::chrono::milliseconds(200), [&]() { return earlierPublished; });
			return sample;
		});
	});
	bool sampledInTime;
	{
		std::unique_lock<std::mutex> lock(mutex);
		sampledInTime = changed.wait_for(lock, std::chrono::seconds(5), [&]() { return sampled; });
	}
	if (sampledInTime) {
		latest = 11;
		store->commitFinished(earlier, [&]() { return latest.load(); });
		{
			std::lock_guard<std::mutex> lock(mutex);
			earlierPublished = true;
			changed.notify_all();
		}
	}
	// Join unconditionally — even on timeout above, laterCommit's own 200ms wait_for bounds how
	// long its thread can still be running — before any ASSERT_* can return out of this scope.
	laterCommit.join();
	ASSERT_TRUE(sampledInTime) << "commitFinished never called the sequence sampler";

	// A flush through sequence 10 holds the later transaction but not the earlier one.
	store->databaseFlushed(10);
	auto flushed = store->getLastFlushedPosition();
	EXPECT_LE(flushed.fullPosition, earlier.fullPosition);

	store->databaseFlushed(11);
	flushed = store->getLastFlushedPosition();
	EXPECT_GT(flushed.fullPosition, later.fullPosition);

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

TEST(TransactionLogFlushedState, FailedSegmentSyncStopsFlushedStateFromAdvancing) {
	auto storePath = uniqueFlushedStatePath();
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);
	auto commit = [&](double timestamp, rocksdb::SequenceNumber sequence) {
		std::string payload = "entry";
		rocksdb_js::TransactionLogEntryBatch batch(timestamp);
		batch.addEntry(std::make_unique<rocksdb_js::TransactionLogEntry>(
			nullptr, payload.data(), static_cast<uint32_t>(payload.size())
		));
		rocksdb_js::LogPosition position;
		store->writeBatch(batch, position);
		store->commitFinished(position, [sequence]() { return sequence; });
		return position;
	};

	auto first = commit(1001.0, 10);
	store->databaseFlushBegin(10);
	store->databaseFlushed(10);
	auto durable = store->getLastFlushedPosition();
	ASSERT_GT(durable.positionInLogFile, first.positionInLogFile);

	auto logFile = rocksdb_js::TransactionLogStoreTestPeer::logFile(*store, first.logSequenceNumber);
	logFile->beforeSyncForTests = []() { throw std::runtime_error("injected sync failure"); };
	commit(1002.0, 20);
	store->databaseFlushBegin(20);
	store->databaseFlushed(20);
	expectFlushedPosition(*store, durable.positionInLogFile, durable.logSequenceNumber);

	// A later successful sync does not prove the pages the failed one may have dropped.
	logFile->beforeSyncForTests = nullptr;
	commit(1003.0, 30);
	store->databaseFlushBegin(30);
	store->databaseFlushed(30);
	expectFlushedPosition(*store, durable.positionInLogFile, durable.logSequenceNumber);
	EXPECT_TRUE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*store));

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}

namespace {

struct FlushReportingStore {
	std::filesystem::path storePath = uniqueFlushedStatePath();
	std::shared_ptr<rocksdb_js::TransactionLogStore> store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);
	int syncs = 0;
	std::function<void()> duringSync;

	// A commit that writes nothing to the database takes no sequence number of its own, so it
	// reports the one the database already had.
	rocksdb_js::LogPosition commit(rocksdb::SequenceNumber sequence) {
		std::string payload = "entry";
		rocksdb_js::TransactionLogEntryBatch batch(1001.0);
		batch.addEntry(std::make_unique<rocksdb_js::TransactionLogEntry>(
			nullptr, payload.data(), static_cast<uint32_t>(payload.size())
		));
		rocksdb_js::LogPosition position;
		store->writeBatch(batch, position);
		store->commitFinished(position, [sequence]() { return sequence; });
		if (!hooked) {
			hooked = true;
			rocksdb_js::TransactionLogStoreTestPeer::logFile(*store, position.logSequenceNumber)->beforeSyncForTests = [this]() {
				syncs++;
				if (duringSync) {
					auto run = std::move(duringSync);
					duringSync = nullptr;
					run();
				}
			};
		}
		return position;
	}

	uint32_t flushedOffset() {
		return store->getLastFlushedPosition().positionInLogFile;
	}

	~FlushReportingStore() {
		store->close();
		std::filesystem::remove_all(storePath.parent_path());
	}

private:
	bool hooked = false;
};

} // namespace

TEST(TransactionLogFlushedState, ExplicitFlushReportsCommitsThatWroteNothingToTheDatabase) {
	FlushReportingStore log;
	auto first = log.commit(10);
	EXPECT_EQ(log.flushedOffset(), 0u);

	log.store->explicitFlushCompleted(10);
	uint32_t afterFirst = log.flushedOffset();
	EXPECT_GT(afterFirst, first.positionInLogFile);
	EXPECT_EQ(log.syncs, 1);

	// No memtable was flushed and the sequence did not move: the position still does.
	log.commit(10);
	log.store->explicitFlushCompleted(10);
	EXPECT_GT(log.flushedOffset(), afterFirst);
	EXPECT_EQ(log.syncs, 2);
}

TEST(TransactionLogFlushedState, IdleExplicitFlushDoesNoWork) {
	FlushReportingStore log;
	log.store->explicitFlushCompleted(10);
	EXPECT_FALSE(std::filesystem::exists(log.storePath / "txn.state"));

	log.commit(10);
	log.store->explicitFlushCompleted(10);
	uint32_t reported = log.flushedOffset();
	ASSERT_GT(reported, 0u);
	ASSERT_EQ(log.syncs, 1);

	// Nothing was appended since: no sync, and the state file is not even read back, so one
	// removed underneath is left for the next flush that has something to report.
	std::filesystem::remove(log.storePath / "txn.state");
	for (int i = 0; i < 3; i++) {
		log.store->explicitFlushCompleted(10);
	}
	EXPECT_EQ(log.syncs, 1);
	EXPECT_FALSE(std::filesystem::exists(log.storePath / "txn.state"));

	log.commit(10);
	log.store->explicitFlushCompleted(10);
	EXPECT_GT(log.flushedOffset(), reported);
}

TEST(TransactionLogFlushedState, FlushCompletionSyncsWhatWasAppendedAfterItsBeginSync) {
	FlushReportingStore log;
	log.commit(10);
	log.store->databaseFlushBegin(10);
	ASSERT_EQ(log.syncs, 1);

	// Lands between the two callbacks and shares the flush's sequence, so the completion selects a
	// position past bytes the begin sync never saw.
	log.commit(10);
	log.store->databaseFlushed(10);
	uint32_t reported = log.flushedOffset();
	EXPECT_EQ(log.syncs, 2);

	// With nothing appended in between, the completion costs no sync of its own.
	log.commit(20);
	log.store->databaseFlushBegin(20);
	log.store->databaseFlushed(20);
	EXPECT_EQ(log.syncs, 3);
	EXPECT_GT(log.flushedOffset(), reported);
}

TEST(TransactionLogFlushedState, AnAppendDuringTheReportingSyncIsLeftForTheNextFlush) {
	FlushReportingStore log;
	log.commit(10);
	rocksdb_js::LogPosition during = { 0, 0 };
	log.duringSync = [&]() { during = log.commit(10); };

	// The position was chosen before the sync, so it ends where the later batch starts.
	log.store->explicitFlushCompleted(10);
	ASSERT_GT(during.positionInLogFile, 0u);
	EXPECT_EQ(log.flushedOffset(), during.positionInLogFile);
	ASSERT_EQ(log.syncs, 1);

	log.store->explicitFlushCompleted(10);
	EXPECT_GT(log.flushedOffset(), during.positionInLogFile);
	EXPECT_EQ(log.syncs, 2);
}

TEST(TransactionLogFlushedState, AFailedReportingSyncPublishesNothing) {
	FlushReportingStore log;
	log.commit(10);
	log.duringSync = []() { throw std::runtime_error("injected sync failure"); };

	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(log.flushedOffset(), 0u);
	EXPECT_TRUE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store));

	// The position stays frozen, but what is appended afterwards is still synced.
	log.commit(10);
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(log.syncs, 2);
	log.store->databaseFlushBegin(10);
	log.store->databaseFlushed(10);
	EXPECT_EQ(log.flushedOffset(), 0u);
}

TEST(TransactionLogFlushedState, ASyncWalkThatFailsBeforeSyncingLeavesTheAppendsDirty) {
	FlushReportingStore log;
	log.commit(10);
	rocksdb_js::TransactionLogStoreTestPeer::failNextSyncWalkSetup(*log.store);

	// The walk took the dirty flag and then failed before it synced anything.
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(log.flushedOffset(), 0u);
	EXPECT_EQ(log.syncs, 0);

	// With nothing appended since, the next flush must still sync before it publishes.
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(log.syncs, 1);
	EXPECT_GT(log.flushedOffset(), 0u);
}

TEST(TransactionLogFlushedState, AnIdleFlushWaitsForASyncWalkInProgress) {
	FlushReportingStore log;
	log.commit(10);
	std::promise<void> entered;
	std::promise<void> release;
	log.duringSync = [&]() {
		entered.set_value();
		release.get_future().wait();
	};
	// The walk has taken the dirty flag and is inside the sync that covers the commit.
	std::thread walker([&]() { log.store->databaseFlushBegin(10); });
	if (entered.get_future().wait_for(std::chrono::seconds(30)) != std::future_status::ready) {
		release.set_value();
		walker.join();
		FAIL() << "the walk never reached its sync";
	}

	// Nothing to report at this sequence, so this flush is idle: it must still not return while
	// the commit before it is not yet synced.
	std::promise<void> idleStarted;
	std::atomic<bool> returned = false;
	std::thread idle([&]() {
		idleStarted.set_value();
		log.store->explicitFlushCompleted(5);
		returned.store(true);
	});
	idleStarted.get_future().wait();
	std::this_thread::sleep_for(std::chrono::milliseconds(150));
	EXPECT_FALSE(returned.load());

	release.set_value();
	walker.join();
	idle.join();
	EXPECT_TRUE(returned.load());
	EXPECT_EQ(log.syncs, 1);
}

TEST(TransactionLogFlushedState, ASegmentCreatedSinceTheLastSyncHasItsDirectorySynced) {
	FlushReportingStore log;
	log.store->close();
	log.store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", log.storePath, 300, std::chrono::milliseconds(0), 0
	);
	auto first = log.commit(10);
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(rocksdb_js::TransactionLogStoreTestPeer::directorySyncs(*log.store), 1u);

	// The same segment again: its name is already durable.
	ASSERT_EQ(log.commit(10).logSequenceNumber, first.logSequenceNumber);
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(rocksdb_js::TransactionLogStoreTestPeer::directorySyncs(*log.store), 1u);

	rocksdb_js::LogPosition rotated = first;
	for (int i = 0; i < 20 && rotated.logSequenceNumber == first.logSequenceNumber; i++) {
		rotated = log.commit(10);
	}
	ASSERT_GT(rotated.logSequenceNumber, first.logSequenceNumber);
	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(rocksdb_js::TransactionLogStoreTestPeer::directorySyncs(*log.store), 2u);
}

#ifndef _WIN32
#include <unistd.h>

struct ForcedDirectorySyncErrno {
	explicit ForcedDirectorySyncErrno(int error) {
		rocksdb_js::directorySyncErrnoForTesting.store(error);
	}
	~ForcedDirectorySyncErrno() {
		rocksdb_js::directorySyncErrnoForTesting.store(0);
	}
};

TEST(TransactionLogFlushedState, AFilesystemWithNoDirectorySyncStillReportsThePosition) {
	for (int unsupported : { EINVAL, ENOTSUP, EOPNOTSUPP }) {
		FlushReportingStore log;
		log.commit(10);
		ForcedDirectorySyncErrno forced(unsupported);
		log.store->explicitFlushCompleted(10);
		EXPECT_FALSE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store)) << unsupported;
		EXPECT_GT(log.flushedOffset(), 0u) << unsupported;
	}
}

// Log creation and record publication reach the same helper with allowUnsupported set.
TEST(TransactionLogFlushedState, OnlyAnUnsupportedDirectorySyncIsToleratedWhereAllowed) {
	auto directory = uniqueFlushedStatePath();
	std::filesystem::create_directories(directory);
	for (int unsupported : { EINVAL, ENOTSUP, EOPNOTSUPP }) {
		ForcedDirectorySyncErrno forced(unsupported);
		EXPECT_TRUE(rocksdb_js::syncDirectory(directory, /*allowUnsupported=*/true)) << unsupported;
		EXPECT_FALSE(rocksdb_js::syncDirectory(directory, /*allowUnsupported=*/false)) << unsupported;
	}
	for (int failure : { EIO, ENOSPC }) {
		ForcedDirectorySyncErrno forced(failure);
		int openErrno = failure;
		EXPECT_FALSE(rocksdb_js::syncDirectory(directory, /*allowUnsupported=*/true, &openErrno)) << failure;
		EXPECT_EQ(openErrno, 0) << failure;
	}
	int openErrno = 0;
	EXPECT_FALSE(rocksdb_js::syncDirectory(directory / "missing", /*allowUnsupported=*/true, &openErrno));
	EXPECT_EQ(openErrno, ENOENT);
	std::filesystem::remove_all(directory);
}

TEST(TransactionLogFlushedState, ADirectorySyncThatFailsFreezesThePosition) {
	FlushReportingStore log;
	log.commit(10);
	ForcedDirectorySyncErrno forced(EIO);
	log.store->explicitFlushCompleted(10);
	EXPECT_TRUE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store));
	EXPECT_EQ(log.flushedOffset(), 0u);
}

// Nothing was synced, so unlike a failed sync there is no lost error report to freeze for.
TEST(TransactionLogFlushedState, ADirectoryThatCannotBeOpenedIsRetriedByTheNextFlush) {
	FlushReportingStore log;
	log.commit(10);
	// Write and search only: the segment stays reachable while its directory cannot be opened.
	std::filesystem::permissions(log.storePath, std::filesystem::perms::owner_write | std::filesystem::perms::owner_exec);
	int openErrno = 0;
	if (rocksdb_js::syncDirectory(log.storePath, /*allowUnsupported=*/true, &openErrno)) {
		std::filesystem::permissions(log.storePath, std::filesystem::perms::owner_all);
		GTEST_SKIP() << "directory permissions are not enforced for this user";
	}
	EXPECT_EQ(openErrno, EACCES);

	log.store->explicitFlushCompleted(10);
	EXPECT_FALSE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store));
	EXPECT_EQ(log.flushedOffset(), 0u);

	std::filesystem::permissions(log.storePath, std::filesystem::perms::owner_all);
	log.store->explicitFlushCompleted(10);
	EXPECT_GT(log.flushedOffset(), 0u);
	EXPECT_EQ(rocksdb_js::TransactionLogStoreTestPeer::directorySyncs(*log.store), 1u);
}

TEST(TransactionLogFlushedState, AnInheritedSegmentThatCannotBeReopenedIsRetriedByTheNextFlush) {
	FlushReportingStore log;
	log.store->close();
	log.store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", log.storePath, 300, std::chrono::milliseconds(0), 0
	);
	rocksdb_js::LogPosition position = log.commit(10);
	while (position.logSequenceNumber < 3) {
		position = log.commit(10);
	}
	log.store->close();

	// A load leaves every segment but the current one closed, and the first walk reopens them.
	log.store = rocksdb_js::TransactionLogStore::load(log.storePath, 300, std::chrono::milliseconds(0), 0);
	ASSERT_TRUE(log.store);
	auto inherited = log.storePath / "1.txnlog";
	std::filesystem::permissions(inherited, std::filesystem::perms::none);
	if (::access(inherited.c_str(), R_OK) == 0) {
		GTEST_SKIP() << "file permissions are not enforced for this user";
	}
	log.commit(10);

	log.store->explicitFlushCompleted(10);
	EXPECT_FALSE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store));
	EXPECT_EQ(log.store->getLastFlushedPosition().logSequenceNumber, 0u);

	std::filesystem::permissions(inherited, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
	log.store->explicitFlushCompleted(10);
	EXPECT_GE(log.store->getLastFlushedPosition().logSequenceNumber, 3u);
}
#endif

TEST(TransactionLogFlushedState, TheFirstWalkAfterALoadSyncsInheritedSegmentsPastTheFlushedPosition) {
	FlushReportingStore log;
	log.store->close();
	log.store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", log.storePath, 300, std::chrono::milliseconds(0), 0
	);
	// Report a position inside segment 2, then leave two more segments that no flush covered, as
	// a process killed before its next flush would.
	rocksdb_js::LogPosition position = log.commit(10);
	while (position.logSequenceNumber < 2) {
		position = log.commit(10);
	}
	log.store->explicitFlushCompleted(10);
	ASSERT_EQ(log.store->getLastFlushedPosition().logSequenceNumber, 2u);
	while (position.logSequenceNumber < 4) {
		position = log.commit(10);
	}
	log.store->close();

	log.store = rocksdb_js::TransactionLogStore::load(log.storePath, 300, std::chrono::milliseconds(0), 0);
	ASSERT_TRUE(log.store);
	std::map<uint32_t, int> syncs;
	for (uint32_t sequence = 1; sequence <= 4; sequence++) {
		rocksdb_js::TransactionLogStoreTestPeer::logFile(*log.store, sequence)->beforeSyncForTests = [&syncs, sequence]() {
			syncs[sequence]++;
		};
	}

	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(syncs[1], 0);
	EXPECT_EQ(syncs[2], 1);
	EXPECT_EQ(syncs[3], 1);
	EXPECT_EQ(syncs[4], 1);

	log.store->explicitFlushCompleted(10);
	EXPECT_EQ(syncs[2] + syncs[3] + syncs[4], 3);
}

TEST(TransactionLogFlushedState, ASegmentPurgedDuringTheWalkIsNotAFailedSync) {
	FlushReportingStore log;
	log.store->close();
	log.store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", log.storePath, 300, std::chrono::milliseconds(0), 0
	);
	log.commit(1);
	log.commit(2);
	log.store->explicitFlushCompleted(2);
	ASSERT_EQ(log.store->getLastFlushedPosition().logSequenceNumber, 1u);
	// A batch too large for what is left of segment 1 starts segment 2, which leaves the reported
	// position at segment 1's end: the segment is wholly flushed, and a load still marks it.
	std::string payload(280, 'x');
	rocksdb_js::TransactionLogEntryBatch batch(1002.0);
	batch.addEntry(std::make_unique<rocksdb_js::TransactionLogEntry>(
		nullptr, payload.data(), static_cast<uint32_t>(payload.size())
	));
	rocksdb_js::LogPosition unflushed;
	log.store->writeBatch(batch, unflushed);
	log.store->commitFinished(unflushed, []() { return rocksdb::SequenceNumber(3); });
	ASSERT_GT(std::filesystem::file_size(log.storePath / "2.txnlog"), payload.size());
	log.store->close();

	log.store = rocksdb_js::TransactionLogStore::load(log.storePath, 300, std::chrono::milliseconds(0), 0);
	ASSERT_TRUE(log.store);
	bool purged = false;
	log.store->afterSyncWalkSnapshotForTests = [&]() {
		uint64_t cutoff = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
							  std::chrono::system_clock::now().time_since_epoch()
						  )
								  .count()) +
			60000;
		log.store->purge(nullptr, false, cutoff);
		purged = !std::filesystem::exists(log.storePath / "1.txnlog");
	};

	// The walk's snapshot holds segment 1, closed and marked; reopening it to sync finds it gone.
	log.store->explicitFlushCompleted(3);
	EXPECT_TRUE(purged);
	EXPECT_FALSE(rocksdb_js::TransactionLogStoreTestPeer::logSyncFailed(*log.store));

	log.store->afterSyncWalkSnapshotForTests = nullptr;
	log.commit(4);
	log.store->explicitFlushCompleted(4);
	EXPECT_GT(log.store->getLastFlushedPosition().logSequenceNumber, 1u);
}

TEST(TransactionLogFlushedState, AZeroRotationIntervalDoesNotRotateForever) {
	struct Settings {
		std::chrono::milliseconds retention;
		float maxAgeThreshold;
	};
	// Retention off, a threshold that leaves no part of the retention, and a retention whose
	// quarter is under a millisecond.
	auto appends = std::async(std::launch::async, []() {
		for (const auto& settings : { Settings{ std::chrono::milliseconds(0), 0.75f },
				 Settings{ std::chrono::hours(72), 1.0f },
				 Settings{ std::chrono::milliseconds(1), 0.75f } }) {
			FlushReportingStore log;
			log.store->close();
			log.store = std::make_shared<rocksdb_js::TransactionLogStore>(
				"foo", log.storePath, 0, settings.retention, settings.maxAgeThreshold
			);
			EXPECT_EQ(log.commit(10).logSequenceNumber, 1u);
			EXPECT_EQ(log.commit(10).logSequenceNumber, 1u);
		}
	});
	if (appends.wait_for(std::chrono::seconds(60)) != std::future_status::ready) {
		// The append holds its store's write mutex and never returns, so nothing can be joined.
		std::fprintf(stderr, "AZeroRotationIntervalDoesNotRotateForever: an append is still rotating after 60 s\n");
		std::fflush(nullptr);
		std::_Exit(1);
	}
	appends.get();
}

TEST(TransactionLogFlushedState, BackupCaptureTreatsEmptyStateAsAbsentAndRejectsPartialRecords) {
	auto storePath = uniqueFlushedStatePath();
	auto statePath = storePath / "txn.state";
	auto store = std::make_shared<rocksdb_js::TransactionLogStore>(
		"foo", storePath, 0, std::chrono::milliseconds(0), 0
	);
	std::filesystem::create_directories(storePath);

	EXPECT_FALSE(store->captureFlushedStateForBackup().has_value());
	std::ofstream(statePath, std::ios::binary | std::ios::trunc);
	EXPECT_FALSE(store->captureFlushedStateForBackup().has_value());

	// A partial or oversized record could decode as a position ahead of the table files.
	for (size_t size : { 4, 9 }) {
		std::ofstream(statePath, std::ios::binary | std::ios::trunc) << std::string(size, '\x01');
		EXPECT_THROW(store->captureFlushedStateForBackup(), std::runtime_error) << size << " bytes";
	}
	std::ofstream(statePath, std::ios::binary | std::ios::trunc) << std::string(8, '\x01');
	auto captured = store->captureFlushedStateForBackup();
	ASSERT_TRUE(captured.has_value());
	EXPECT_EQ(captured->inlineContents, std::string(8, '\x01'));

	store->close();
	std::filesystem::remove_all(storePath.parent_path());
}
