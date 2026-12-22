// What counts as a first creation that never finished (HarperFast/rocksdb-js#1285),
// and above all what must not: every state here that has held data.
#include <gtest/gtest.h>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>
#include "core/interrupted_creation.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/options_util.h"

using rocksdb_js::isInterruptedCreation;
using rocksdb_js::OpenLockCheck;
using rocksdb_js::openLockCheckEnv;

namespace {

std::filesystem::path freshDirectory(const std::string& name) {
	static std::atomic<int> next{ 0 };
	static const auto run = std::random_device{}();
	auto path = std::filesystem::temp_directory_path() /
		("rocksdb-js-interrupted-creation-" + name + "-" + std::to_string(run) + "-" + std::to_string(next.fetch_add(1)));
	std::filesystem::remove_all(path);
	return path;
}

rocksdb::Options createOptions() {
	rocksdb::Options options;
	options.create_if_missing = true;
	options.create_missing_column_families = true;
	// As the binding opens: a close leaves unflushed writes in the WAL.
	options.avoid_flush_during_shutdown = true;
	return options;
}

std::unique_ptr<rocksdb::DB> openDatabase(const std::filesystem::path& path, const rocksdb::Options& options = createOptions()) {
	std::unique_ptr<rocksdb::DB> db;
	rocksdb::Status status = rocksdb::DB::Open(options, path.string(), &db);
	EXPECT_TRUE(status.ok()) << status.ToString();
	return db;
}

bool isPublishedOptionsFile(const std::string& name) {
	return name.rfind("OPTIONS-", 0) == 0 && name.find(".dbtmp") == std::string::npos;
}

void removeOptionsFiles(const std::filesystem::path& path) {
	int removed = 0;
	for (const auto& entry : std::filesystem::directory_iterator(path)) {
		if (isPublishedOptionsFile(entry.path().filename().string())) {
			std::filesystem::remove(entry.path());
			removed++;
		}
	}
	ASSERT_GT(removed, 0);
}

std::map<std::string, uintmax_t> listing(const std::filesystem::path& path) {
	std::map<std::string, uintmax_t> files;
	for (const auto& entry : std::filesystem::directory_iterator(path)) {
		files[entry.path().filename().string()] = entry.is_regular_file() ? entry.file_size() : 0;
	}
	return files;
}

struct WalFiles {
	int count = 0;
	uintmax_t bytes = 0;
	int tables = 0;
};

WalFiles dataFiles(const std::filesystem::path& path) {
	WalFiles result;
	for (const auto& [name, size] : listing(path)) {
		const auto extension = std::filesystem::path(name).extension();
		if (extension == ".log") {
			result.count++;
			result.bytes += size;
		} else if (extension == ".sst" || extension == ".blob") {
			result.tables++;
		}
	}
	return result;
}

/** Fails the first WAL a `DB::Open` creates: the open has published CURRENT and not OPTIONS. */
class FailingWalFileSystem final : public rocksdb::FileSystemWrapper {
public:
	FailingWalFileSystem() : rocksdb::FileSystemWrapper(rocksdb::FileSystem::Default()) {}

	const char* Name() const override {
		return "FailingWalFileSystem";
	}

	rocksdb::IOStatus NewWritableFile(
		const std::string& fileName,
		const rocksdb::FileOptions& options,
		std::unique_ptr<rocksdb::FSWritableFile>* result,
		rocksdb::IODebugContext* dbg
	) override {
		if (std::filesystem::path(fileName).extension() == ".log") {
			return rocksdb::IOStatus::NoSpace("injected");
		}
		return this->target()->NewWritableFile(fileName, options, result, dbg);
	}
};

} // namespace

TEST(InterruptedCreation, FirstOpenThatFailedAfterCurrentIsRecognized) {
	const auto path = freshDirectory("failed-open");
	{
		std::unique_ptr<rocksdb::Env> failing = rocksdb::NewCompositeEnv(std::make_shared<FailingWalFileSystem>());
		rocksdb::Options options = createOptions();
		options.env = failing.get();
		std::unique_ptr<rocksdb::DB> db;
		ASSERT_FALSE(rocksdb::DB::Open(options, path.string(), &db).ok());
	}
	ASSERT_TRUE(std::filesystem::exists(path / "CURRENT"));
	for (const auto& [name, size] : listing(path)) {
		ASSERT_FALSE(isPublishedOptionsFile(name)) << name;
	}
	// The binding recovers only on this status; any other keeps the open failing.
	rocksdb::DBOptions loadedOptions;
	std::vector<rocksdb::ColumnFamilyDescriptor> loadedFamilies;
	EXPECT_TRUE(rocksdb::LoadLatestOptions(rocksdb::ConfigOptions(), path.string(), &loadedOptions, &loadedFamilies).IsNotFound());

	const auto before = listing(path);
	EXPECT_TRUE(isInterruptedCreation(path, {}));
	EXPECT_EQ(listing(path), before) << "recognition must write nothing";

	auto db = openDatabase(path);
	ASSERT_TRUE(db);
	EXPECT_TRUE(db->Put(rocksdb::WriteOptions(), "key", "value").ok());
}

TEST(InterruptedCreation, NeverWrittenDatabaseWithoutOptionsIsRecognized) {
	const auto path = freshDirectory("never-written");
	openDatabase(path).reset();
	EXPECT_FALSE(isInterruptedCreation(path, {})) << "its OPTIONS file is in place";
	removeOptionsFiles(path);
	EXPECT_TRUE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, TemporaryOptionsFileDoesNotCountAsPublished) {
	const auto path = freshDirectory("options-temp");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	std::ofstream(path / "OPTIONS-000006.dbtmp") << "partial";
	EXPECT_TRUE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, UnreadableOptionsFileIsNotRecognized) {
	const auto path = freshDirectory("options-unreadable");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	std::ofstream(path / "OPTIONS-000099") << "not an options file";
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, DataOnlyInTheWalIsNotRecognized) {
	const auto path = freshDirectory("wal-only");
	{
		auto db = openDatabase(path);
		ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), "key", "value").ok());
	}
	removeOptionsFiles(path);
	const auto files = dataFiles(path);
	ASSERT_EQ(files.tables, 0);
	ASSERT_GT(files.bytes, 0u);
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, FlushedDataIsNotRecognized) {
	const auto path = freshDirectory("flushed");
	{
		auto db = openDatabase(path);
		ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), "key", "value").ok());
		ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
	}
	removeOptionsFiles(path);
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

// No table file and no WAL bytes are left; only the recorded sequence shows the write.
TEST(InterruptedCreation, ClearedDatabaseIsNotRecognized) {
	const auto path = freshDirectory("cleared");
	{
		auto db = openDatabase(path);
		ASSERT_TRUE(db->Put(rocksdb::WriteOptions(), "key", "value").ok());
		ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
		// DeleteFilesInRange() leaves level 0 alone.
		ASSERT_TRUE(db->CompactRange(rocksdb::CompactRangeOptions(), nullptr, nullptr).ok());
		ASSERT_TRUE(rocksdb::DeleteFilesInRange(db.get(), db->DefaultColumnFamily(), nullptr, nullptr).ok());
	}
	openDatabase(path).reset();
	removeOptionsFiles(path);
	const auto files = dataFiles(path);
	ASSERT_EQ(files.tables, 0);
	ASSERT_GT(files.count, 0);
	ASSERT_EQ(files.bytes, 0u);
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, SecondColumnFamilyIsNotRecognized) {
	const auto path = freshDirectory("two-families");
	{
		auto db = openDatabase(path);
		rocksdb::ColumnFamilyHandle* handle = nullptr;
		ASSERT_TRUE(db->CreateColumnFamily(rocksdb::ColumnFamilyOptions(), "other", &handle).ok());
		ASSERT_TRUE(db->DestroyColumnFamilyHandle(handle).ok());
	}
	removeOptionsFiles(path);
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, WalBytesWithoutARecordAreNotRecognized) {
	const auto path = freshDirectory("wal-bytes");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	std::ofstream(path / "000099.log") << "x";
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, TransactionLogEntriesAreNotRecognized) {
	const auto path = freshDirectory("transaction-logs");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	const auto logs = path / "transaction_logs";
	const auto elsewhere = freshDirectory("transaction-logs-root");

	EXPECT_TRUE(isInterruptedCreation(path, { logs, elsewhere, {} })) << "absent roots";
	std::filesystem::create_directories(logs);
	std::filesystem::create_directories(elsewhere);
	EXPECT_TRUE(isInterruptedCreation(path, { logs, elsewhere })) << "empty roots";

	std::filesystem::create_directories(elsewhere / "audit");
	EXPECT_FALSE(isInterruptedCreation(path, { logs, elsewhere }));
	std::filesystem::remove_all(elsewhere);
	std::ofstream(elsewhere) << "a file where the root should be";
	EXPECT_FALSE(isInterruptedCreation(path, { logs, elsewhere }));
	std::filesystem::remove(elsewhere);

	std::filesystem::create_directories(logs / "audit");
	EXPECT_FALSE(isInterruptedCreation(path, { logs }));
}

TEST(InterruptedCreation, FilesInALogRootAreNotLogs) {
	const auto path = freshDirectory("log-root-files");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	const auto root = freshDirectory("log-root-files-root");
	std::filesystem::create_directories(root);
	std::ofstream(root / ".keep") << "provisioned";

	EXPECT_TRUE(isInterruptedCreation(path, { root }));

	// `useLog('')` keeps its store in the root itself.
	std::ofstream(root / "1.txnlog") << "entries";
	EXPECT_FALSE(isInterruptedCreation(path, { root }));
	std::filesystem::remove(root / "1.txnlog");
	std::ofstream(root / "txn.state") << "state";
	EXPECT_FALSE(isInterruptedCreation(path, { root }));

	// `useLog('..')` keeps it in the database directory.
	std::ofstream(path / "1.txnlog") << "entries";
	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, LinkedLogRootIsFollowed) {
	const auto path = freshDirectory("log-root-link");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	const auto target = freshDirectory("log-root-link-target");
	std::filesystem::create_directories(target);
	const auto link = path / "transaction_logs";
	std::error_code error;
	std::filesystem::create_directory_symlink(target, link, error);
	if (error) {
		GTEST_SKIP() << "cannot create a directory link here: " << error.message();
	}

	EXPECT_TRUE(isInterruptedCreation(path, { link }));
	std::filesystem::create_directories(target / "audit");
	EXPECT_FALSE(isInterruptedCreation(path, { link }));

	const auto holder = freshDirectory("log-root-holder");
	std::filesystem::create_directories(holder);
	EXPECT_TRUE(isInterruptedCreation(path, { holder / "never" / "created" }));
	EXPECT_TRUE(isInterruptedCreation(path, { link / "never-created" }));

	std::filesystem::remove_all(target);
	EXPECT_FALSE(isInterruptedCreation(path, { link })) << "a link to nothing may be an unmounted volume";
	EXPECT_FALSE(isInterruptedCreation(path, { link / "" })) << "the same link with a trailing separator";
	EXPECT_FALSE(isInterruptedCreation(path, { link / "logs" })) << "a root below that link";
#ifndef _WIN32
	// Windows folds `link\..` out of a path before the file system sees it, so there the
	// spelling never names the link's target.
	EXPECT_FALSE(isInterruptedCreation(path, { link / ".." / "logs" })) << "a root spelled through that link";
#endif
}

TEST(InterruptedCreation, LargeManifestIsNotRecognized) {
	const auto path = freshDirectory("large-manifest");
	openDatabase(path).reset();
	removeOptionsFiles(path);
	for (const auto& [name, size] : listing(path)) {
		if (name.rfind("MANIFEST-", 0) == 0) {
			std::filesystem::resize_file(path / name, 1024 * 1024 + 1);
		}
	}

	EXPECT_FALSE(isInterruptedCreation(path, {}));
}

TEST(InterruptedCreation, DirectoryWithoutADatabaseIsNotRecognized) {
	const auto path = freshDirectory("no-database");
	EXPECT_FALSE(isInterruptedCreation(path, {})) << "missing";
	std::filesystem::create_directories(path);
	EXPECT_FALSE(isInterruptedCreation(path, {})) << "empty";
}

TEST(OpenLockCheck, RunsWhileTheDatabaseLockIsHeld) {
	const auto path = freshDirectory("lock-held");
	openDatabase(path).reset();
	rocksdb::Options options = createOptions();
	options.env = openLockCheckEnv(rocksdb::Env::Default());

	int runs = 0;
	bool lockedDuringCheck = false;
	OpenLockCheck check([&]() {
		runs++;
		rocksdb::FileLock* second = nullptr;
		rocksdb::Status status = rocksdb::Env::Default()->LockFile((path / "LOCK").string(), &second);
		lockedDuringCheck = !status.ok();
		if (status.ok()) {
			rocksdb::Env::Default()->UnlockFile(second).PermitUncheckedError();
		}
		return true;
	});
	auto db = openDatabase(path, options);
	ASSERT_TRUE(db);
	EXPECT_EQ(runs, 1);
	EXPECT_TRUE(lockedDuringCheck);
	EXPECT_FALSE(check.refused());
}

TEST(OpenLockCheck, RefusalFailsTheOpenAndReleasesTheLock) {
	const auto path = freshDirectory("lock-refused");
	openDatabase(path).reset();
	const auto before = listing(path);
	rocksdb::Options options = createOptions();
	options.env = openLockCheckEnv(rocksdb::Env::Default());
	{
		OpenLockCheck check([]() { return false; });
		std::unique_ptr<rocksdb::DB> db;
		EXPECT_FALSE(rocksdb::DB::Open(options, path.string(), &db).ok());
		EXPECT_TRUE(check.refused());
	}
	{
		OpenLockCheck check([]() -> bool { throw std::runtime_error("check failed"); });
		std::unique_ptr<rocksdb::DB> db;
		EXPECT_FALSE(rocksdb::DB::Open(options, path.string(), &db).ok());
		EXPECT_TRUE(check.refused());
	}
	for (const auto& [name, size] : before) {
		if (name.rfind("LOG", 0) != 0) {
			EXPECT_EQ(listing(path)[name], size) << name;
		}
	}
	// No check is active any more, and the refused opens left the lock free.
	EXPECT_TRUE(openDatabase(path, options));
}

TEST(OpenLockCheck, OneEnvPerBase) {
	EXPECT_EQ(openLockCheckEnv(rocksdb::Env::Default()), openLockCheckEnv(rocksdb::Env::Default()));
}
