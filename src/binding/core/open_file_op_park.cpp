#include "open_file_op_park.h"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include "rocksdb/file_system.h"
#include "test_seam.h"

namespace rocksdb_js {

namespace {

thread_local int openParkScopes = 0;

void parkBeforeFileOp(const char* operation, const std::string& fileName) {
	const int target = openFileOpParkFlag().load(std::memory_order_relaxed);
	const std::string& parkFile = openFileOpParkFile();
	if (target <= 0 || parkFile.empty() || openParkScopes == 0) {
		return;
	}
	static std::atomic<int> count{ 0 };
	if (count.fetch_add(1, std::memory_order_relaxed) + 1 != target) {
		return;
	}
	std::error_code error;
	std::ofstream parked(parkFile + ".tmp");
	parked << operation << ' ' << std::filesystem::path(fileName).filename().string() << '\n';
	parked.close();
	if (parked.fail()) {
		return;
	}
	std::filesystem::rename(parkFile + ".tmp", parkFile, error);
	if (error) {
		return;
	}
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (std::chrono::steady_clock::now() < deadline && !std::filesystem::exists(parkFile + ".release", error)) {
		std::this_thread::sleep_for(std::chrono::milliseconds(5));
	}
}

class ParkingWritableFile final : public rocksdb::FSWritableFileOwnerWrapper {
public:
	ParkingWritableFile(std::unique_ptr<rocksdb::FSWritableFile>&& file, std::string fileName) : rocksdb::FSWritableFileOwnerWrapper(std::move(file)), fileName(std::move(fileName)) {}

	rocksdb::IOStatus Append(const rocksdb::Slice& data, const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) override {
		parkBeforeFileOp("append", this->fileName);
		return this->target()->Append(data, options, dbg);
	}
	rocksdb::IOStatus Append(
		const rocksdb::Slice& data,
		const rocksdb::IOOptions& options,
		const rocksdb::DataVerificationInfo& verification,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("append", this->fileName);
		return this->target()->Append(data, options, verification, dbg);
	}
	rocksdb::IOStatus PositionedAppend(
		const rocksdb::Slice& data,
		uint64_t offset,
		const rocksdb::IOOptions& options,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("append", this->fileName);
		return this->target()->PositionedAppend(data, offset, options, dbg);
	}
	rocksdb::IOStatus PositionedAppend(
		const rocksdb::Slice& data,
		uint64_t offset,
		const rocksdb::IOOptions& options,
		const rocksdb::DataVerificationInfo& verification,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("append", this->fileName);
		return this->target()->PositionedAppend(data, offset, options, verification, dbg);
	}
	rocksdb::IOStatus Truncate(uint64_t size, const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) override {
		parkBeforeFileOp("truncate", this->fileName);
		return this->target()->Truncate(size, options, dbg);
	}

private:
	std::string fileName;
};

class ParkingFileSystem final : public rocksdb::FileSystemWrapper {
public:
	explicit ParkingFileSystem(const std::shared_ptr<rocksdb::FileSystem>& base) : rocksdb::FileSystemWrapper(base) {}

	const char* Name() const override {
		return "RocksDBJSParkingFileSystem";
	}

	rocksdb::IOStatus NewWritableFile(
		const std::string& fileName,
		const rocksdb::FileOptions& options,
		std::unique_ptr<rocksdb::FSWritableFile>* result,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("create", fileName);
		return wrap(this->target()->NewWritableFile(fileName, options, result, dbg), fileName, result);
	}
	rocksdb::IOStatus ReopenWritableFile(
		const std::string& fileName,
		const rocksdb::FileOptions& options,
		std::unique_ptr<rocksdb::FSWritableFile>* result,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("create", fileName);
		return wrap(this->target()->ReopenWritableFile(fileName, options, result, dbg), fileName, result);
	}
	rocksdb::IOStatus ReuseWritableFile(
		const std::string& fileName,
		const std::string& oldFileName,
		const rocksdb::FileOptions& options,
		std::unique_ptr<rocksdb::FSWritableFile>* result,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("create", fileName);
		return wrap(this->target()->ReuseWritableFile(fileName, oldFileName, options, result, dbg), fileName, result);
	}
	rocksdb::IOStatus DeleteFile(const std::string& fileName, const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) override {
		parkBeforeFileOp("delete", fileName);
		return this->target()->DeleteFile(fileName, options, dbg);
	}
	rocksdb::IOStatus Truncate(
		const std::string& fileName,
		size_t size,
		const rocksdb::IOOptions& options,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("truncate", fileName);
		return this->target()->Truncate(fileName, size, options, dbg);
	}
	rocksdb::IOStatus CreateDir(const std::string& directory, const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) override {
		parkBeforeFileOp("mkdir", directory);
		return this->target()->CreateDir(directory, options, dbg);
	}
	rocksdb::IOStatus CreateDirIfMissing(
		const std::string& directory,
		const rocksdb::IOOptions& options,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("mkdir", directory);
		return this->target()->CreateDirIfMissing(directory, options, dbg);
	}
	rocksdb::IOStatus DeleteDir(const std::string& directory, const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) override {
		parkBeforeFileOp("rmdir", directory);
		return this->target()->DeleteDir(directory, options, dbg);
	}
	rocksdb::IOStatus RenameFile(
		const std::string& source,
		const std::string& destination,
		const rocksdb::IOOptions& options,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("rename", destination);
		return this->target()->RenameFile(source, destination, options, dbg);
	}
	rocksdb::IOStatus LinkFile(
		const std::string& source,
		const std::string& destination,
		const rocksdb::IOOptions& options,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("link", destination);
		return this->target()->LinkFile(source, destination, options, dbg);
	}
	rocksdb::IOStatus LockFile(
		const std::string& fileName,
		const rocksdb::IOOptions& options,
		rocksdb::FileLock** lock,
		rocksdb::IODebugContext* dbg
	) override {
		parkBeforeFileOp("lock", fileName);
		return this->target()->LockFile(fileName, options, lock, dbg);
	}

private:
	static rocksdb::IOStatus wrap(
		rocksdb::IOStatus status,
		const std::string& fileName,
		std::unique_ptr<rocksdb::FSWritableFile>* result
	) {
		if (status.ok() && result && *result) {
			*result = std::make_unique<ParkingWritableFile>(std::move(*result), fileName);
		}
		return status;
	}
};

} // namespace

OpenFileOpParkScope::OpenFileOpParkScope() {
	openParkScopes++;
}

OpenFileOpParkScope::~OpenFileOpParkScope() {
	openParkScopes--;
}

rocksdb::Env* openFileOpParkEnv() {
	static rocksdb::Env* env =
		rocksdb::NewCompositeEnv(std::make_shared<ParkingFileSystem>(rocksdb::FileSystem::Default())).release();
	return env;
}

} // namespace rocksdb_js
