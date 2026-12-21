#include "interrupted_creation.h"

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include "rocksdb/db.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"

namespace rocksdb_js {

namespace {

bool hasSuffix(const std::string& name, const char* suffix) {
	const size_t length = std::char_traits<char>::length(suffix);
	return name.size() >= length && name.compare(name.size() - length, length, suffix) == 0;
}

bool hasPrefix(const std::string& name, const char* prefix) {
	return name.rfind(prefix, 0) == 0;
}

/** No published OPTIONS file, no table or blob file, and no WAL bytes. */
bool directoryHoldsNoData(const std::filesystem::path& databasePath) {
	std::error_code error;
	std::filesystem::directory_iterator entries(databasePath, error);
	if (error) {
		return false;
	}
	for (const std::filesystem::directory_iterator end; entries != end; entries.increment(error)) {
		const std::string name = entries->path().filename().string();
		if (hasPrefix(name, "OPTIONS-") && !hasSuffix(name, ".dbtmp")) {
			return false;
		}
		if (hasSuffix(name, ".sst") || hasSuffix(name, ".ldb") || hasSuffix(name, ".blob")) {
			return false;
		}
		if (hasSuffix(name, ".log")) {
			// symlink_status: a link to an empty file is not a verified empty WAL.
			const auto status = entries->symlink_status(error);
			if (error || !std::filesystem::is_regular_file(status)) {
				return false;
			}
			const auto size = entries->file_size(error);
			if (error || size != 0) {
				return false;
			}
		}
	}
	return !error;
}

bool isAbsentOrEmptyDirectory(const std::filesystem::path& path) {
	std::error_code error;
	const auto status = std::filesystem::symlink_status(path, error);
	if (status.type() == std::filesystem::file_type::not_found) {
		return true;
	}
	if (error || !std::filesystem::is_directory(status)) {
		return false;
	}
	std::filesystem::directory_iterator entries(path, error);
	return !error && entries == std::filesystem::directory_iterator();
}

/** Sequence 0 and no table or blob file, read from the MANIFEST without writing. */
bool manifestRecordsNoWrite(const std::filesystem::path& databasePath) {
	std::vector<rocksdb::ColumnFamilyDescriptor> families = {
		rocksdb::ColumnFamilyDescriptor(rocksdb::kDefaultColumnFamilyName, rocksdb::ColumnFamilyOptions())
	};
	std::vector<rocksdb::ColumnFamilyHandle*> handles;
	std::unique_ptr<rocksdb::DB> db;
	// error_if_wal_file_exists: a WAL with records fails the probe instead of being replayed.
	rocksdb::Status status = rocksdb::DB::OpenForReadOnly(
		rocksdb::DBOptions(), databasePath.string(), families, &handles, &db, /*error_if_wal_file_exists=*/true
	);
	if (!status.ok()) {
		return false;
	}
	rocksdb::ColumnFamilyMetaData metadata;
	db->GetColumnFamilyMetaData(handles[0], &metadata);
	const bool noWrite = db->GetLatestSequenceNumber() == 0 && metadata.file_count == 0 &&
		metadata.blob_file_count == 0 && metadata.blob_files.empty();
	db->DestroyColumnFamilyHandle(handles[0]).PermitUncheckedError();
	db.reset();
	return noWrite;
}

thread_local OpenLockCheck* activeOpenLockCheck = nullptr;

} // namespace

bool isInterruptedCreation(
	const std::filesystem::path& databasePath,
	const std::vector<std::filesystem::path>& transactionLogRoots
) {
	try {
		std::vector<std::string> families;
		rocksdb::Status listed = rocksdb::DB::ListColumnFamilies(rocksdb::DBOptions(), databasePath.string(), &families);
		if (!listed.ok() || families.size() != 1 || families[0] != rocksdb::kDefaultColumnFamilyName) {
			return false;
		}
		// Cheapest first: a data-bearing database is refused before the probe opens it.
		if (!directoryHoldsNoData(databasePath)) {
			return false;
		}
		for (const auto& root : transactionLogRoots) {
			if (!root.empty() && !isAbsentOrEmptyDirectory(root)) {
				return false;
			}
		}
		return manifestRecordsNoWrite(databasePath);
	} catch (...) {
		return false;
	}
}

OpenLockCheck::OpenLockCheck(std::function<bool()> check) : check(std::move(check)), previous(activeOpenLockCheck) {
	activeOpenLockCheck = this;
}

OpenLockCheck::~OpenLockCheck() {
	activeOpenLockCheck = this->previous;
}

class OpenLockCheckEnv final : public rocksdb::EnvWrapper {
public:
	explicit OpenLockCheckEnv(rocksdb::Env* base) : rocksdb::EnvWrapper(base) {}

	rocksdb::Status LockFile(const std::string& fileName, rocksdb::FileLock** lock) override {
		rocksdb::Status status = this->target()->LockFile(fileName, lock);
		OpenLockCheck* active = activeOpenLockCheck;
		if (!status.ok() || active == nullptr) {
			return status;
		}
		bool accepted = false;
		try {
			accepted = active->check();
		} catch (...) {
			// RocksDB does not expect an exception out of an Env.
		}
		if (accepted) {
			return status;
		}
		active->refusedOpen = true;
		this->target()->UnlockFile(*lock).PermitUncheckedError();
		*lock = nullptr;
		return rocksdb::Status::Aborted("The database changed before its lock was acquired");
	}
};

rocksdb::Env* openLockCheckEnv(rocksdb::Env* base) {
	static std::mutex mutex;
	static auto* wrappers = new std::map<rocksdb::Env*, rocksdb::Env*>();
	std::lock_guard<std::mutex> lock(mutex);
	auto found = wrappers->find(base);
	if (found == wrappers->end()) {
		found = wrappers->emplace(base, new OpenLockCheckEnv(base)).first;
	}
	return found->second;
}

} // namespace rocksdb_js
