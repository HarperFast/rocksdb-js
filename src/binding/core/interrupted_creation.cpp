#include "interrupted_creation.h"

#include <cstdint>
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

bool isLogFileName(const std::string& name) {
	return hasSuffix(name, ".txnlog") || hasPrefix(name, "txn.");
}

// A creation that never finished has written a few hundred bytes of MANIFEST. The bound also
// caps what the two MANIFEST reads below cost an open that is going to fail.
constexpr uintmax_t MAX_UNWRITTEN_MANIFEST_SIZE = 1024 * 1024;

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
		// A log named `..` keeps its store in the database directory.
		if (hasSuffix(name, ".sst") || hasSuffix(name, ".ldb") || hasSuffix(name, ".blob") || isLogFileName(name)) {
			return false;
		}
		const bool wal = hasSuffix(name, ".log");
		if (wal || hasPrefix(name, "MANIFEST-")) {
			// symlink_status: a link to an empty file is not a verified empty WAL.
			const auto status = entries->symlink_status(error);
			if (error || !std::filesystem::is_regular_file(status)) {
				return false;
			}
			const auto size = entries->file_size(error);
			if (error || size > (wal ? 0 : MAX_UNWRITTEN_MANIFEST_SIZE)) {
				return false;
			}
		}
	}
	return !error;
}

// A missing root was never created only when the nearest path that does exist is a directory.
// Below a link that does not resolve it may sit on a volume that is not mounted, and a trailing
// separator makes that link itself read as missing.
bool isMissingBelowADirectory(const std::filesystem::path& root) {
	std::error_code error;
	auto probe = std::filesystem::absolute(root, error);
	if (error) {
		return false;
	}
	for (;;) {
		const auto parent = probe.parent_path();
		const bool found = probe.has_filename() &&
			std::filesystem::symlink_status(probe, error).type() != std::filesystem::file_type::not_found;
		if (found || parent == probe) {
			error.clear();
			return std::filesystem::is_directory(std::filesystem::status(probe, error)) && !error;
		}
		probe = parent;
	}
}

// A root holds a log when it has a store directory, or the files of the store an empty log name
// puts in the root itself. Discovery ignores every other file, such as a provisioned `.keep`.
bool holdsNoTransactionLog(const std::filesystem::path& root) {
	std::error_code error;
	if (std::filesystem::symlink_status(root, error).type() == std::filesystem::file_type::not_found) {
		return isMissingBelowADirectory(root);
	}
	// A link that does not resolve may name a volume that is not mounted.
	if (error || !std::filesystem::is_directory(std::filesystem::status(root, error)) || error) {
		return false;
	}
	std::filesystem::directory_iterator entries(root, error);
	if (error) {
		return false;
	}
	for (const std::filesystem::directory_iterator end; entries != end; entries.increment(error)) {
		const auto status = entries->status(error);
		if (error || !std::filesystem::is_regular_file(status) || isLogFileName(entries->path().filename().string())) {
			return false;
		}
	}
	return !error;
}

bool listsOnlyTheDefaultFamily(const std::filesystem::path& databasePath) {
	std::vector<std::string> families;
	rocksdb::Status listed = rocksdb::DB::ListColumnFamilies(rocksdb::DBOptions(), databasePath.string(), &families);
	return listed.ok() && families.size() == 1 && families[0] == rocksdb::kDefaultColumnFamilyName;
}

bool manifestRecordsNoWrite(const std::filesystem::path& databasePath) {
	std::vector<rocksdb::ColumnFamilyDescriptor> families = {
		rocksdb::ColumnFamilyDescriptor(rocksdb::kDefaultColumnFamilyName, rocksdb::ColumnFamilyOptions())
	};
	std::vector<rocksdb::ColumnFamilyHandle*> handles;
	handles.reserve(families.size());
	std::unique_ptr<rocksdb::DB> db;
	rocksdb::Status status = rocksdb::DB::OpenForReadOnly(
		rocksdb::DBOptions(), databasePath.string(), families, &handles, &db, /*error_if_wal_file_exists=*/true
	);
	if (!status.ok()) {
		return false;
	}
	// Declared after `db`: the handle must be destroyed before the database, on a throw too.
	struct HandleOwner final {
		rocksdb::DB* db;
		rocksdb::ColumnFamilyHandle* handle;
		~HandleOwner() {
			this->db->DestroyColumnFamilyHandle(this->handle).PermitUncheckedError();
		}
	} family{ db.get(), handles[0] };
	rocksdb::ColumnFamilyMetaData metadata;
	db->GetColumnFamilyMetaData(family.handle, &metadata);
	return db->GetLatestSequenceNumber() == 0 && metadata.file_count == 0 &&
		metadata.blob_file_count == 0 && metadata.blob_files.empty();
}

thread_local OpenLockCheck* activeOpenLockCheck = nullptr;

} // namespace

bool isInterruptedCreation(
	const std::filesystem::path& databasePath,
	const std::vector<std::filesystem::path>& transactionLogRoots
) {
	try {
		if (!directoryHoldsNoData(databasePath)) {
			return false;
		}
		for (const auto& root : transactionLogRoots) {
			if (!root.empty() && !holdsNoTransactionLog(root)) {
				return false;
			}
		}
		return listsOnlyTheDefaultFamily(databasePath) && manifestRecordsNoWrite(databasePath);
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
