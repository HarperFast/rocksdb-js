#include "transaction_log_store_registry.h"
#include <optional>
#include <set>
#include "transaction_log_file.h"
#include "napi/macros.h"
#include "core/platform.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include "napi/global_events.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <string>
#include <filesystem>
#include <iomanip>
#include <sstream>
#include <system_error>
#include <vector>
#ifndef _WIN32
#include <cerrno>
#include <sys/stat.h>
#endif

namespace rocksdb_js {

// Initialize the static instance
std::unique_ptr<TransactionLogStoreRegistry> TransactionLogStoreRegistry::instance;

/**
 * Initializes the singleton instance.
 */
void TransactionLogStoreRegistry::Init() {
	if (!instance) {
		instance = std::unique_ptr<TransactionLogStoreRegistry>(new TransactionLogStoreRegistry());
		DEBUG_LOG("%p TransactionLogStoreRegistry::Init Initialized\n", instance.get());
	}
}

/**
 * Shuts down the registry and closes all stores.
 */
void TransactionLogStoreRegistry::Shutdown() {
	if (instance) {
		DEBUG_LOG("%p TransactionLogStoreRegistry::Shutdown Shutting down\n", instance.get());

		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		for (auto& [path, entry] : instance->entries) {
			std::lock_guard<std::mutex> storeLock(entry->storesMutex);
			for (auto& [name, store] : entry->stores) {
				store->close();
			}
			entry->stores.clear();
		}
		instance->entries.clear();

		DEBUG_LOG("%p TransactionLogStoreRegistry::Shutdown Complete\n", instance.get());
	}
}

/**
 * Registers a DBDescriptor for the given database path.
 */
void TransactionLogStoreRegistry::Register(const std::string& dbPath, const TransactionLogStoreConfig& config) {
	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::Register Registry not initialized\n");
		return;
	}

	std::lock_guard<std::mutex> lock(instance->entriesMutex);

	auto it = instance->entries.find(dbPath);
	if (it == instance->entries.end()) {
		// Create new entry
		auto entry = std::make_shared<TransactionLogStoreRegistryEntry>(config);
		DEBUG_LOG("%p TransactionLogStoreRegistry::Register Created entry for \"%s\" (refCount=1)\n",
			instance.get(), dbPath.c_str());
		instance->entries.emplace(dbPath, entry);
	} else {
		// Increment reference count
		it->second->refCount++;
		DEBUG_LOG("%p TransactionLogStoreRegistry::Register Incremented refCount for \"%s\" (refCount=%zu)\n",
			instance.get(), dbPath.c_str(), it->second->refCount);
	}
}

void TransactionLogStoreRegistry::EnsureWritableRegistrationSafe(const std::string& dbPath, bool readOnly) {
	if (!instance || readOnly) {
		return;
	}

	std::lock_guard<std::mutex> lock(instance->entriesMutex);
	auto it = instance->entries.find(dbPath);
	if (it == instance->entries.end()) {
		return;
	}
	// Each store records how it was loaded, so this decides on what is actually
	// live rather than on how the entry's first opener was configured: an entry
	// can outlive the writer that created it and go on serving read-only opens
	// (and vice versa).
	std::lock_guard<std::mutex> storeLock(it->second->storesMutex);
	for (const auto& [name, store] : it->second->stores) {
		if (store->readOnly) {
			throw rocksdb_js::DBException(
				"Cannot open \"" + dbPath + "\" for writing: its transaction logs are open read-only in "
											"this process (loaded without tail recovery, which appends must not skip). Close the "
											"read-only or secondary handle first, or open the writable handle before it."
			);
		}
	}
}

namespace {

std::string describePolicy(const TransactionLogPolicy& policy) {
	std::ostringstream text;
	text << "retention " << policy.retentionMs << " ms, maxSize " << policy.maxFileSize << " bytes, maxAgeThreshold "
		 << policy.maxAgeThreshold;
	return text.str();
}

void applyPolicyAction(const std::filesystem::path& storePath, const TransactionLogPolicyResolution& resolution) {
	if (resolution.action == TransactionLogPolicyResolution::Action::Write) {
		writeTransactionLogPolicyRecord(storePath, resolution.policy);
	} else if (resolution.action == TransactionLogPolicyResolution::Action::Remove) {
		removeTransactionLogPolicyRecord(storePath);
	} else if (resolution.action == TransactionLogPolicyResolution::Action::Confirm) {
		confirmTransactionLogPolicyRecord(storePath);
	}
}

void warnUnreadablePolicy(const TransactionLogStore& store) {
	emitGlobalEvent("log.warn", ListenerData::fromStrings({ "Transaction log policy " + (store.displayPath / TRANSACTION_LOG_POLICY_RECORD_NAME).string() + " cannot be read, so automatic retention for log \"" + store.name + "\" is on hold and its segments are cut with the database's settings. Reopen with a "
																																																								"transactionLogOptions entry for it that sets retention, maxSize and maxAgeThreshold, or null to clear it." }));
}

/**
 * Whether the logs directory lists `name` under exactly that spelling. On a case-insensitive volume
 * another spelling opens the same directory, while discovery and the store map go by the listed one.
 */
bool directoryListsName(const std::string& transactionLogsPath, const std::string& name, std::optional<std::set<std::string>>& names) {
	if (!names) {
		names.emplace();
		std::error_code listError;
		for (std::filesystem::directory_iterator it(transactionLogsPath, listError), end; !listError && it != end; it.increment(listError)) {
			names->insert(it->path().filename().string());
		}
		if (listError) {
			// Every caller has seen a directory under this one, so this is not a missing root.
			names.reset();
			throw rocksdb_js::DBException("Transaction log directory " + transactionLogsPath +
				" could not be listed to apply transactionLogOptions: " + listError.message());
		}
	}
	return names->contains(name);
}

/**
 * A key equal for two names of one directory, whether by link or by mount. Throws DBException when
 * the directory cannot be identified.
 */
std::string directoryIdentity(const std::filesystem::path& directory) {
#ifdef _WIN32
	std::error_code error;
	auto canonical = std::filesystem::canonical(directory, error);
	if (!error) {
		return canonical.string();
	}
	std::string reason = error.message();
#else
	struct stat status;
	if (::stat(directory.c_str(), &status) == 0) {
		return std::to_string(static_cast<unsigned long long>(status.st_dev)) + ":" +
			std::to_string(static_cast<unsigned long long>(status.st_ino));
	}
	std::string reason = std::error_code(errno, std::generic_category()).message();
#endif
	throw rocksdb_js::DBException("Transaction log directory " + directory.string() +
		" could not be identified to apply transactionLogOptions: " + reason);
}

/**
 * Throws when the listing holds another log name for `logDirectory` (a link): each name resolves
 * on its own, so a record written through one replaces what the other purges by.
 */
void refuseSharedDirectory(
	const std::string& transactionLogsPath,
	const std::string& name,
	const std::filesystem::path& logDirectory,
	std::optional<std::set<std::string>>& names
) {
	directoryListsName(transactionLogsPath, name, names);
	const std::string identity = directoryIdentity(logDirectory);
	for (const auto& listed : *names) {
		if (listed == name || !TransactionLogStore::isDiscoverableName(listed)) {
			continue;
		}
		auto other = std::filesystem::path(transactionLogsPath) / listed;
		std::error_code typeError;
		if (std::filesystem::is_directory(other, typeError) && directoryIdentity(other) == identity) {
			throw rocksdb_js::DBException("Transaction log \"" + name + "\" shares its directory with \"" + listed +
				"\", so its transactionLogOptions entry cannot be applied; a policy can be given only to a log with a directory of its own");
		}
	}
}

/** Staged policy records of one open. Whatever it has not handed to a publish, it discards. */
class StagedPolicyRecords final {
public:
	explicit StagedPolicyRecords(size_t count) : paths(count) {}
	StagedPolicyRecords(const StagedPolicyRecords&) = delete;
	StagedPolicyRecords& operator=(const StagedPolicyRecords&) = delete;
	~StagedPolicyRecords() {
		for (const auto& leftover : this->paths) {
			if (!leftover.empty()) {
				discardStagedTransactionLogPolicyRecord(leftover);
			}
		}
	}

	void stage(size_t index, const std::filesystem::path& storePath, const TransactionLogPolicy& policy) {
		this->paths[index] = stageTransactionLogPolicyRecord(storePath, policy);
	}

	bool staged(size_t index) const {
		return !this->paths[index].empty();
	}

	/** Ownership passes to the caller: a publish removes the file when its rename fails. */
	std::filesystem::path take(size_t index) {
		auto path = std::move(this->paths[index]);
		this->paths[index].clear();
		return path;
	}

private:
	std::vector<std::filesystem::path> paths;
};

/**
 * For a resident store with no record. A publish that fails syncing the directory has already put
 * the file in place, and a sync seen earlier covered the directory without it.
 */
void publishResidentPolicyRecord(TransactionLogStore& store, const std::filesystem::path& staged) {
	bool published = false;
	try {
		publishStagedTransactionLogPolicyRecord(store.path, staged, &published);
	} catch (...) {
		if (published) {
			store.policyRecorded.store(true, std::memory_order_relaxed);
			store.policyRecordSynced.store(false, std::memory_order_relaxed);
		}
		throw;
	}
	store.policyRecorded.store(true, std::memory_order_relaxed);
	store.policyRecordSynced.store(true, std::memory_order_relaxed);
}

void confirmResidentPolicyRecord(TransactionLogStore& store) {
	confirmTransactionLogPolicyRecord(store.path);
	store.policyRecordSynced.store(true, std::memory_order_relaxed);
}

void restoreKeptPolicies(TransactionLogStoreRegistryEntry& entry, const TransactionLogPolicyUndo& undo) noexcept {
	for (auto change = undo.rbegin(); change != undo.rend(); ++change) {
		auto kept = entry.requestedPolicies.find(change->first);
		if (kept == entry.requestedPolicies.end()) {
			continue;
		}
		if (change->second) {
			kept->second = *change->second;
		} else {
			entry.requestedPolicies.erase(kept);
		}
	}
}

const char* const REOPEN_TO_CHANGE_POLICY =
	" Close every handle for this database in this process, then reopen it with the new transactionLogOptions.";

} // namespace

TransactionLogPolicyUndo TransactionLogStoreRegistry::AdmitPolicies(const std::string& dbPath, const TransactionLogPolicyRequests& requests, TransactionLogPolicyAdmission admission) {
	TransactionLogPolicyUndo added;
	if (!instance || requests.empty()) {
		return added;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;
	TransactionLogStoreConfig config;
	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			return added;
		}
		entry = it->second;
		config = entry->config;
	}
	if (config.transactionLogsPath.empty()) {
		// Discovery skips an empty root, so the entries would be dropped while useLog() still creates logs.
		throw rocksdb_js::DBException("transactionLogOptions cannot be applied: this database is open with an empty transactionLogsPath");
	}

	// Under the lock a log's creation takes, so a store is built from an entry or refuses it, never
	// from the defaults an entry admitted meanwhile was meant to replace.
	std::lock_guard<std::mutex> storeLock(entry->storesMutex);
	std::vector<std::shared_ptr<TransactionLogStore>> toRecord;
	std::vector<std::shared_ptr<TransactionLogStore>> toConfirm;
	std::vector<const TransactionLogPolicyRequests::value_type*> toKeep;
	std::optional<std::set<std::string>> directoryNames;
	for (const auto& named : requests) {
		const std::string& name = named.first;
		const TransactionLogPolicyRequest& request = named.second;
		auto storeIt = entry->stores.find(name);
		if (storeIt != entry->stores.end() && !storeIt->second->isClosing.load(std::memory_order_relaxed)) {
			const auto& store = storeIt->second;
			if (store->readOnly) {
				// Another process's log as far as this one knows; a writer cannot adopt it either.
				throw rocksdb_js::DBException("Transaction log \"" + name + "\" is open read-only in this process "
																			"(loaded without tail recovery), so its transactionLogOptions entry cannot be applied. "
																			"It becomes writable only after every handle for this database in this process closes "
																			"and a writable handle reopens it.");
			}
			const bool recorded = store->policyRecorded.load(std::memory_order_relaxed);
			const bool synced = store->policyRecordSynced.load(std::memory_order_relaxed);
			const TransactionLogPolicy inForce = store->policy();
			if (store->policyUnreadable) {
				throw rocksdb_js::DBException("Transaction log \"" + name + "\" is already open in this process and "
																			"its recorded policy cannot be read; transactionLogOptions cannot replace it now." +
					REOPEN_TO_CHANGE_POLICY);
			}
			if (request.clear) {
				if (recorded) {
					throw rocksdb_js::DBException("Transaction log \"" + name + "\" is already open in this process "
																				"with a recorded policy (" +
						describePolicy(inForce) + "); transactionLogOptions cannot clear it now." + REOPEN_TO_CHANGE_POLICY);
				}
				// A null returns the log to this open's database settings, and it runs with the first opener's.
				if (const char* setting = request.databaseSettingUnlike(inForce)) {
					throw rocksdb_js::DBException("Transaction log \"" + name + "\" is already open in this process with " +
						describePolicy(inForce) + ", and a null in transactionLogOptions would return it to this open's " + setting +
						", which differs." + REOPEN_TO_CHANGE_POLICY);
				}
				if (!synced) {
					toConfirm.push_back(store);
				}
				continue;
			}
			if ((request.retentionMs && *request.retentionMs != inForce.retentionMs) ||
				(request.maxFileSize && *request.maxFileSize != inForce.maxFileSize) ||
				(request.maxAgeThreshold && *request.maxAgeThreshold != inForce.maxAgeThreshold)) {
				throw rocksdb_js::DBException("Transaction log \"" + name + "\" is already open in this process with " +
					describePolicy(inForce) + "; transactionLogOptions cannot change it now." + REOPEN_TO_CHANGE_POLICY);
			}
			if (!recorded) {
				// The record would carry what the log runs with, which is the first opener's database
				// settings and not necessarily this one's.
				if (const char* setting = request.databaseSettingUnlike(inForce)) {
					throw rocksdb_js::DBException("Transaction log \"" + name + "\" is already open in this process with " +
						describePolicy(inForce) + ", and transactionLogOptions leaves out a setting that this open's " + setting +
						" sets differently; name it in the entry." + REOPEN_TO_CHANGE_POLICY);
				}
				// Equal to what the log runs with, which nothing recorded yet: record it, so the entry
				// protects the log from a later open that leaves it out.
				resolveTransactionLogPolicy(name, TransactionLogPolicyRecordState::Absent, {}, &request, inForce);
				refuseSharedDirectory(config.transactionLogsPath, name, store->path, directoryNames);
				toRecord.push_back(store);
			} else if (!synced) {
				toConfirm.push_back(store);
			}
			toKeep.push_back(&named);
			continue;
		}

		TransactionLogPolicyRequest merged = request;
		bool alreadyKept = false;
		auto kept = entry->requestedPolicies.find(name);
		if (kept != entry->requestedPolicies.end()) {
			if (!kept->second.agreesWith(request)) {
				throw rocksdb_js::DBException("transactionLogOptions[\"" + name + "\"] differs from the entry an "
																				  "earlier open in this process gave for that log, which has not been created yet, "
																				  "or leaves out a setting the two opens' database options set differently." +
					REOPEN_TO_CHANGE_POLICY);
			}
			merged = kept->second;
			merged.adopt(request);
			alreadyKept = merged == kept->second;
		}
		if (!TransactionLogStore::isDiscoverableName(name)) {
			throw rocksdb_js::DBException("transactionLogOptions names \"" + name +
				"\", which is not a transaction log name: it must be a single path component that does not start with \".\"");
		}
		const auto logDirectory = std::filesystem::path(config.transactionLogsPath) / name;
		std::error_code existsError;
		const bool exists = std::filesystem::exists(logDirectory, existsError);
		if (existsError) {
			// Neither the spelling nor the record can be checked, and a null or a whole entry would
			// pass over a record that only reads as unreadable.
			throw rocksdb_js::DBException("Transaction log directory " + logDirectory.string() +
				" could not be inspected to apply transactionLogOptions: " + existsError.message());
		}
		if (exists) {
			// An entry under another spelling would be accepted here and then never applied before
			// that log's retention runs.
			if (!directoryListsName(config.transactionLogsPath, name, directoryNames)) {
				throw rocksdb_js::DBException("transactionLogOptions names \"" + name + "\", which opens an existing "
																						"transaction log directory under a different spelling; use the log's own name");
			}
		}
		TransactionLogPolicy recorded;
		auto state = readTransactionLogPolicyRecord(logDirectory, recorded);
		resolveTransactionLogPolicy(name, state, recorded, &merged, config.databasePolicy());
		if (!alreadyKept) {
			toKeep.push_back(&named);
		}
	}
	if (admission == TransactionLogPolicyAdmission::CheckOnly) {
		return added;
	}

	// Records first: a write that fails refuses the open, and a refused open leaves no entry behind.
	// A confirmation changes nothing on disk, so it runs here on a cold open too; a null for a
	// resident log is not kept, and discovery would never see it.
	const bool record = admission == TransactionLogPolicyAdmission::Record;
	{
		StagedPolicyRecords staged(record ? toRecord.size() : 0);
		for (size_t i = 0; record && i < toRecord.size(); i++) {
			staged.stage(i, toRecord[i]->path, toRecord[i]->policy());
		}
		for (const auto& store : toConfirm) {
			confirmResidentPolicyRecord(*store);
		}
		for (size_t i = 0; record && i < toRecord.size(); i++) {
			publishResidentPolicyRecord(*toRecord[i], staged.take(i));
		}
	}
	// Kept even when the log is loaded: a destroy and recreate under this open gives the new log
	// the entry again. An entry joins what earlier opens gave the log: each need only equal the
	// settings it names, so replacing one by another would drop the settings the later one leaves out.
	try {
		added.reserve(toKeep.size());
		for (const auto* named : toKeep) {
			auto kept = entry->requestedPolicies.find(named->first);
			if (kept == entry->requestedPolicies.end()) {
				added.emplace_back(named->first, std::nullopt);
				entry->requestedPolicies.emplace(named->first, named->second);
			} else {
				added.emplace_back(named->first, kept->second);
				if (kept->second.clear != named->second.clear) {
					// Only for a resident log, whose record this entry now equals: the earlier
					// request to clear it is spent.
					kept->second = named->second;
				} else {
					kept->second.adopt(named->second);
				}
			}
		}
	} catch (...) {
		restoreKeptPolicies(*entry, added);
		throw;
	}
	return added;
}

void TransactionLogStoreRegistry::RetractPolicies(const std::string& dbPath, const TransactionLogPolicyUndo& undo) noexcept {
	if (!instance || undo.empty()) {
		return;
	}
	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;
	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			return;
		}
		entry = it->second;
	}
	std::lock_guard<std::mutex> storeLock(entry->storesMutex);
	restoreKeptPolicies(*entry, undo);
}

/**
 * Unregisters a DBDescriptor for the given database path.
 */
void TransactionLogStoreRegistry::Unregister(const std::string& dbPath) {
	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::Unregister Registry not initialized\n");
		return;
	}

	std::vector<std::shared_ptr<TransactionLogStore>> storesToClose;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::Unregister Entry not found for \"%s\"\n",
				instance.get(), dbPath.c_str());
			return;
		}

		auto& entry = it->second;
		entry->refCount--;
		DEBUG_LOG("%p TransactionLogStoreRegistry::Unregister Decremented refCount for \"%s\" (refCount=%zu)\n",
			instance.get(), dbPath.c_str(), entry->refCount);

		if (entry->refCount == 0) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::Unregister Removing entry for \"%s\"\n",
				instance.get(), dbPath.c_str());

			// Collect stores to close outside the lock
			{
				std::lock_guard<std::mutex> storeLock(entry->storesMutex);
				for (auto& [name, store] : entry->stores) {
					storesToClose.push_back(store);
				}
				entry->stores.clear();
			}

			instance->entries.erase(it);
		}
	}

	// Close stores outside the entriesMutex lock to avoid deadlocks
	for (auto& store : storesToClose) {
		store->close();
	}
}

/**
 * Discovers existing transaction log stores in the transaction logs directory.
 */
void TransactionLogStoreRegistry::DiscoverStores(const std::string& dbPath, bool callerReadOnly, bool callerRetentionOff) {
	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::DiscoverStores Registry not initialized\n");
		return;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;
	TransactionLogStoreConfig config;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::DiscoverStores Entry not found for \"%s\"\n",
				instance.get(), dbPath.c_str());
			return;
		}

		entry = it->second;
		config = entry->config;
	}

	if (config.transactionLogsPath.empty() || !std::filesystem::exists(config.transactionLogsPath)) {
		DEBUG_LOG("%p TransactionLogStoreRegistry::DiscoverStores No transaction logs path or directory does not exist for \"%s\"\n",
			instance.get(), dbPath.c_str());
		return;
	}

	std::lock_guard<std::mutex> storeLock(entry->storesMutex);

	struct Discovered final {
		std::filesystem::path path;
		TransactionLogPolicyResolution policy;
	};
	std::vector<Discovered> discovered;
	// Two listed names can be one directory (a link). Each is resolved on its own, so an entry for
	// one would replace the record the other was resolved from and then purges by.
	const bool checkSharedDirectories = !callerReadOnly && !entry->requestedPolicies.empty();
	std::map<std::string, std::string> physicalDirectories;
	for (const auto& dirEntry : std::filesystem::directory_iterator(config.transactionLogsPath)) {
		if (dirEntry.is_directory()) {
			if (checkSharedDirectories && TransactionLogStore::isDiscoverableName(dirEntry.path().filename().string())) {
				auto listedName = dirEntry.path().filename().string();
				auto [first, inserted] = physicalDirectories.emplace(directoryIdentity(dirEntry.path()), listedName);
				if (!inserted && (entry->requestedPolicies.count(listedName) || entry->requestedPolicies.count(first->second))) {
					throw rocksdb_js::DBException("transactionLogOptions names a transaction log whose directory is listed twice, as \"" +
						first->second + "\" and \"" + listedName + "\"; a policy can be given only to a log with a directory of its own");
				}
			}
			// A store already live in this process must not be re-loaded: load()
			// runs tail recovery, which would truncate the live store's active
			// file while its append-owned `size` keeps appending past the new
			// EOF (invariant 5). The emplace below never replaced duplicates,
			// but load()'s side effects ran before it could decide that.
			auto storeName = dirEntry.path().filename().string();
			if (entry->stores.count(storeName) || !TransactionLogStore::isDiscoverableName(storeName)) {
				continue;
			}
			TransactionLogPolicy recorded;
			auto state = readTransactionLogPolicyRecord(dirEntry.path(), recorded);
			// A read-only or secondary open writes nothing, so it has no entry to apply.
			auto requested = callerReadOnly ? entry->requestedPolicies.end() : entry->requestedPolicies.find(storeName);
			discovered.push_back({
				dirEntry.path(),
				resolveTransactionLogPolicy(
					storeName,
					state,
					recorded,
					requested == entry->requestedPolicies.end() ? nullptr : &requested->second,
					config.databasePolicy()
				),
			});
			if (!callerReadOnly && callerRetentionOff && discovered.back().policy.policy.retentionMs != 0) {
				discovered.back().policy.hold = true;
			}
			if (callerReadOnly && entry->requestedPolicies.count(storeName)) {
				// A writer in this process was given an entry for this log, which only a writable load
				// can apply; until one does, that writer's purgeLogs() must not delete by another retention.
				discovered.back().policy.hold = true;
			}
		}
	}

	// Every record this open changes is written before any store is loaded: load() runs retention,
	// and a write that failed after it would leave an open that both failed and deleted history.
	// Staged first for the same reason: every write that can run out of space or permission happens
	// before one record is replaced, so such a failure leaves every log's record as it was.
	// A resident log runs with the values its kept entry names, checked at admission, and may have
	// no record of them yet.
	std::vector<std::shared_ptr<TransactionLogStore>> residents;
	if (!callerReadOnly) {
		for (const auto& [name, request] : entry->requestedPolicies) {
			auto resident = entry->stores.find(name);
			if (request.clear || resident == entry->stores.end()) {
				continue;
			}
			const auto& store = resident->second;
			if (!store->readOnly && !store->policyUnreadable && !store->isClosing.load(std::memory_order_relaxed) &&
				!store->policyRecorded.load(std::memory_order_relaxed)) {
				residents.push_back(store);
			}
		}
	}
	StagedPolicyRecords staged(discovered.size());
	StagedPolicyRecords stagedResidents(residents.size());
	for (size_t i = 0; i < discovered.size(); i++) {
		if (discovered[i].policy.action == TransactionLogPolicyResolution::Action::Write) {
			staged.stage(i, discovered[i].path, discovered[i].policy.policy);
		}
	}
	for (size_t i = 0; i < residents.size(); i++) {
		stagedResidents.stage(i, residents[i]->path, residents[i]->policy());
	}
	for (size_t i = 0; i < residents.size(); i++) {
		publishResidentPolicyRecord(*residents[i], stagedResidents.take(i));
	}
	for (size_t i = 0; i < discovered.size(); i++) {
		if (staged.staged(i)) {
			publishStagedTransactionLogPolicyRecord(discovered[i].path, staged.take(i));
		} else {
			applyPolicyAction(discovered[i].path, discovered[i].policy);
		}
	}

	for (const auto& found : discovered) {
		// The OPENING handle's mode decides, never the entry's: the entry is
		// path-global and shared by every handle on this path, so a writer
		// that opened first (and has since closed) must not make a
		// secondary's discovery load stores writably — that would run
		// retention purge and recoverTail() truncation against a live
		// primary's logs (invariant 5, the harper#2016 class).
		auto store = TransactionLogStore::load(
			found.path,
			config.transactionLogMaxSize,
			config.transactionLogRetentionMs,
			config.transactionLogMaxAgeThreshold,
			callerReadOnly,
			&found.policy
		);
		if (store) {
			store->displayPath = std::filesystem::path(config.transactionLogsDisplayPath) / store->name;
			DEBUG_LOG("%p TransactionLogStoreRegistry::DiscoverStores Found store \"%s\" for \"%s\"\n",
				instance.get(), store->name.c_str(), dbPath.c_str());
			entry->stores.emplace(store->name, store);
			if (found.policy.unreadable && !callerReadOnly) {
				warnUnreadablePolicy(*store);
			}
		}
	}
}

namespace {

std::chrono::milliseconds timestampFloorScanBudget() {
	static const std::chrono::milliseconds budget(parseDurationMs(
		::getenv("ROCKSDB_JS_TIMESTAMP_FLOOR_SCAN_MS"),
		/*defaultMs=*/2000,
		/*maxMs=*/24ULL * 60ULL * 60ULL * 1000ULL
	));
	return budget;
}

bool directoryIsNonEmpty(const std::filesystem::path& path) {
	std::error_code error;
	if (!std::filesystem::exists(path, error)) {
		if (error) {
			throw rocksdb_js::DBException(
				"Cannot inspect transaction log directory " + path.string() + ": " + error.message()
			);
		}
		return false;
	}
	if (!std::filesystem::is_directory(path, error)) {
		if (error) {
			throw rocksdb_js::DBException(
				"Cannot inspect transaction log directory " + path.string() + ": " + error.message()
			);
		}
		throw rocksdb_js::DBException("Transaction log path " + path.string() + " is not a directory");
	}

	std::filesystem::directory_iterator iterator(path, error);
	if (error) {
		throw rocksdb_js::DBException(
			"Cannot inspect transaction log directory " + path.string() + ": " + error.message()
		);
	}
	return iterator != std::filesystem::directory_iterator();
}

std::string firstUseFloorLogMessage(const std::string& name, const std::string& dbPath) {
	return "Transaction log \"" + name + "\" for \"" + dbPath +
		"\" appeared after timestampFloorLog found it absent. Close every handle for this database "
		"and reopen with timestampFloorLog so its durable keys are scanned before the log is used.";
}

} // namespace

std::string TransactionLogStoreRegistry::ResolvedTimestampFloorLog(const std::string& dbPath) {
	if (!instance) {
		return {};
	}
	std::lock_guard<std::mutex> lock(instance->entriesMutex);
	auto it = instance->entries.find(dbPath);
	return it == instance->entries.end() ? std::string() : it->second->seededFloorLog;
}

void TransactionLogStoreRegistry::SeedTimestampFloor(
	const std::string& dbPath,
	const std::string& logName,
	bool callerReadOnly
) {
	if (!instance || logName.empty()) {
		return;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;
	std::shared_ptr<TransactionLogStore> store;
	TransactionLogStoreConfig config;
	bool alreadyResolved = false;
	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			return;
		}
		entry = it->second;
		config = entry->config;
		// Rescanning here would walk a store the first descriptor may be appending
		// to right now: DBRegistry serializes registry opens, not commits.
		if (entry->seededFloorLog == logName) {
			alreadyResolved = true;
		}
		// A first read-only or secondary descriptor cannot establish a stable
		// cross-process view: the primary can append a durable key immediately
		// after this scan. Reusing a seed the process already established is safe;
		// creating one is reserved for the writable primary opener.
		if (!alreadyResolved && callerReadOnly) {
			throw rocksdb_js::DBException(
				"Cannot seed timestampFloorLog from a first read-only or secondary open for \"" +
				logName + "\". Open the writable primary with timestampFloorLog first, or omit "
						  "timestampFloorLog from the read-only/secondary open."
			);
		}
		if (!alreadyResolved) {
			std::lock_guard<std::mutex> storeLock(entry->storesMutex);
			auto storeIt = entry->stores.find(logName);
			if (storeIt != entry->stores.end()) {
				store = storeIt->second;
			}
		}
	}

	if (alreadyResolved) {
		bool absentStoreBecameResident = false;
		{
			std::lock_guard<std::mutex> storeLock(entry->storesMutex);
			absentStoreBecameResident =
				entry->absentFloorLog == logName && entry->stores.contains(logName);
		}
		if (!absentStoreBecameResident ||
			!directoryIsNonEmpty(std::filesystem::path(config.transactionLogsPath) / logName)) {
			return;
		}
		std::lock_guard<std::mutex> storeLock(entry->storesMutex);
		if (entry->absentFloorLog == logName && entry->stores.contains(logName)) {
			throw rocksdb_js::DBException(firstUseFloorLogMessage(logName, dbPath));
		}
		return;
	}

	auto markResolved = [&](bool logWasAbsent) {
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		entry->seededFloorLog = logName;
		std::lock_guard<std::mutex> storeLock(entry->storesMutex);
		if (logWasAbsent) {
			entry->absentFloorLog = logName;
		} else if (entry->absentFloorLog == logName) {
			entry->absentFloorLog.clear();
		}
	};

	if (!store) {
		std::ostringstream msg;
		msg << "timestampFloorLog names transaction log \"" << logName << "\", which database "
			<< dbPath << " does not have; the monotonic timestamp floor was not seeded.";
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		markResolved(true);
		return;
	}

	const double plausibleBound = std::min(
		getWallClockTimestamp() + MAX_CLOCK_FLOOR_SKEW_MS,
		std::nextafter(MAX_TIMESTAMP_MS, 0.0)
	);
	auto scan = store->scanLargestDurableKey(plausibleBound, timestampFloorScanBudget());

	if (scan.refusedKey > 0) {
		std::ostringstream msg;
		msg << "Transaction log \"" << logName << "\" of database " << dbPath
			<< " holds a batch key more than "
			<< static_cast<long long>(MAX_CLOCK_FLOOR_SKEW_MS / 86400000.0)
			<< " days ahead of the wall clock (" << std::fixed << scan.refusedKey << ")";
		if (!scan.refusedKeySegment.empty()) {
			msg << " in segment " << scan.refusedKeySegment;
		}
		msg << ". Refusing to open with timestampFloorLog. If this node's clock is wrong, correct it"
			   " and retry. Otherwise the key is durable, and the only ways past it are to open"
			   " without timestampFloorLog — which forfeits restart-safe timestamp uniqueness for"
			   " this process — or to discard that segment, which discards every entry in it and is"
			   " safe only if none is still needed for replay, replication or audit.";
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
		throw rocksdb_js::DBException(msg.str());
	}

	if (!scan.complete) {
		std::vector<std::string> reasons;
		if (scan.budgetExhausted) {
			std::ostringstream detail;
			detail << "the timestamp floor scan budget ran out"
				   << " (ROCKSDB_JS_TIMESTAMP_FLOOR_SCAN_MS=" << timestampFloorScanBudget().count()
				   << "ms read " << scan.bytesScanned << " byte(s) across " << scan.segmentsScanned
				   << " of " << scan.segmentsTotal << " segment(s); the budget is per database path,"
				   << " so raising it multiplies by the number of opted-in databases)";
			reasons.emplace_back(detail.str());
		}
		if (scan.stoppedAtBreak) {
			reasons.emplace_back(
				"a segment ends without proof that nothing durable follows — its framing breaks"
				" partway through, or bytes past its last entry are neither a complete frame this"
				" walk could read nor zero padding. A query resyncs past such a frame and can still"
				" return the entries after it, so this walk cannot treat them as absent"
			);
		}
		if (scan.discoveryIncomplete) {
			std::ostringstream detail;
			detail << "transaction-log discovery skipped a segment at open";
			if (!scan.discoverySkipped.empty()) {
				detail << " (";
				for (size_t i = 0; i < scan.discoverySkipped.size(); ++i) {
					detail << (i == 0 ? "" : ", ") << scan.discoverySkipped[i];
				}
				if (scan.skippedDiscoveryCount > scan.discoverySkipped.size()) {
					detail << ", and " << (scan.skippedDiscoveryCount - scan.discoverySkipped.size())
						   << " more";
				}
				detail << ")";
			}
			reasons.emplace_back(detail.str());
		}
		if (scan.readFailed || reasons.empty()) {
			reasons.emplace_back("a segment could not be read at open");
		}

		std::ostringstream msg;
		msg << "Transaction log \"" << logName << "\" of database " << dbPath
			<< " was not fully scanned: ";
		for (size_t i = 0; i < reasons.size(); ++i) {
			msg << (i == 0 ? "" : "; and ") << reasons[i];
		}
		msg << ". Refusing to open with timestampFloorLog because the monotonic timestamp floor may sit below a batch key already durable in it.";
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
		throw rocksdb_js::DBException(msg.str());
	}

	if (scan.tornTail) {
		std::ostringstream msg;
		msg << "Transaction log \"" << logName << "\" of database " << dbPath
			<< " ends in a partial entry this handle cannot recover; it may be an in-flight "
			   "append from another writer. Its contiguous framed prefix was scanned.";
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
	}

	if (budgetNearlyExhausted(static_cast<uint64_t>(scan.elapsed.count()),
			static_cast<uint64_t>(timestampFloorScanBudget().count()))) {
		std::ostringstream msg;
		msg << "The monotonic timestamp floor scan of transaction log \"" << logName
			<< "\" of database " << dbPath << " used " << scan.elapsed.count() << "ms of its "
			<< timestampFloorScanBudget().count()
			<< "ms budget (ROCKSDB_JS_TIMESTAMP_FLOOR_SCAN_MS) reading " << scan.bytesScanned
			<< " byte(s) across " << scan.segmentsTotal
			<< " segment(s). This log is close to the size at which an opted-in open is refused;"
			   " raise the budget or reduce the log's retention before it gets there.";
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
	}

	if (raiseMonotonicTimestampFloor(scan.largestKey, plausibleBound)) {
		DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor Raised clock floor to %f from log \"%s\" of \"%s\"\n",
			instance.get(), scan.largestKey, logName.c_str(), dbPath.c_str());
		double ahead = scan.largestKey - getWallClockTimestamp();
		if (ahead > CLOCK_FLOOR_AHEAD_WARN_MS) {
			std::ostringstream msg;
			msg << "Transaction log \"" << logName << "\" of database " << dbPath
				<< " holds a batch key " << std::fixed << std::setprecision(0) << ahead
				<< " ms ahead of the wall clock; the monotonic timestamp floor was raised to it,"
				   " so transaction timestamps will run ahead of wall time until the clock catches"
				   " up. Check this node's clock.";
			DEBUG_LOG("%p TransactionLogStoreRegistry::SeedTimestampFloor WARNING: %s\n", instance.get(), msg.str().c_str());
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		}
	}

	markResolved(false);
}

/**
 * Resolves (finds or creates) a transaction log store by name.
 */
std::shared_ptr<TransactionLogStore> TransactionLogStoreRegistry::ResolveStore(
	const std::string& dbPath,
	const std::string& name,
	bool callerReadOnly
) {
	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::ResolveStore Registry not initialized\n");
		return nullptr;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;
	TransactionLogStoreConfig config;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::ResolveStore Entry not found for \"%s\"\n",
				instance.get(), dbPath.c_str());
			return nullptr;
		}

		entry = it->second;
		config = entry->config;
	}

	std::lock_guard<std::mutex> storeLock(entry->storesMutex);

	auto storeIt = entry->stores.find(name);
	if (storeIt != entry->stores.end()) {
		// Check if the store is closing - if so, we need to create a new one
		if (!storeIt->second->isClosing.load(std::memory_order_relaxed)) {
			// A store loaded read-only skipped recoverTail(), so a writer
			// adopting it would append past a torn tail (invariant 5, #748).
			// EnsureWritableRegistrationSafe covers the open, but a store can
			// also appear AFTER a writer is already open — discovered by a
			// later read-only/secondary open — and only this path sees that.
			if (!callerReadOnly && storeIt->second->readOnly) {
				throw rocksdb_js::DBException(
					"Transaction log \"" + name + "\" for \"" + dbPath + "\" is open read-only in this "
																		 "process (loaded without tail recovery, which appends must not skip). It becomes "
																		 "writable only after every handle for this database in this process closes and a "
																		 "writable handle reopens it."
				);
			}
			DEBUG_LOG("%p TransactionLogStoreRegistry::ResolveStore Found store \"%s\" for \"%s\"\n",
				instance.get(), name.c_str(), dbPath.c_str());
			return storeIt->second;
		}
		DEBUG_LOG("%p TransactionLogStoreRegistry::ResolveStore Found closing store \"%s\" for \"%s\", creating new one\n",
			instance.get(), name.c_str(), dbPath.c_str());
	}

	// A read-only caller never creates or loads a store: an unresolved store is
	// not found — never created (mkdir in what may be a foreign live primary's
	// tree) and never lazily loaded/published (see the header comment). Its log
	// view is therefore what this process has resident, which a cross-process
	// primary cannot add to without a reopen.
	if (callerReadOnly) {
		DEBUG_LOG("%p TransactionLogStoreRegistry::ResolveStore Store \"%s\" not found for read-only \"%s\"\n",
			instance.get(), name.c_str(), dbPath.c_str());
		return nullptr;
	}

	// Create new store
	auto logDirectory = std::filesystem::path(config.transactionLogsPath) / name;
	DEBUG_LOG("%p TransactionLogStoreRegistry::ResolveStore Creating new store \"%s\" for \"%s\"\n",
		instance.get(), name.c_str(), dbPath.c_str());

	// A transaction's timestamp was fixed before txn.useLog(), so this cannot
	// lazily scan a log directory that appeared after the missing-log seed.
	if (entry->absentFloorLog == name && directoryIsNonEmpty(logDirectory)) {
		throw rocksdb_js::DBException(firstUseFloorLogMessage(name, dbPath));
	}

	std::error_code existsError;
	bool createdDirectory = !std::filesystem::exists(logDirectory, existsError) && !existsError;

	// Resolved before the directory exists, so an entry that cannot be recorded creates nothing.
	TransactionLogPolicy recordedPolicy;
	auto policyState = createdDirectory
		? TransactionLogPolicyRecordState::Absent
		: readTransactionLogPolicyRecord(logDirectory, recordedPolicy);
	auto requestedPolicy = entry->requestedPolicies.find(name);
	if (requestedPolicy != entry->requestedPolicies.end() && !createdDirectory) {
		// The directory can have appeared under another spelling since the entry was admitted, and
		// recording the entry here would replace that log's record.
		std::optional<std::set<std::string>> directoryNames;
		if (!directoryListsName(config.transactionLogsPath, name, directoryNames)) {
			throw rocksdb_js::DBException("Transaction log \"" + name + "\" opens an existing transaction log directory under a "
																		"different spelling, so its transactionLogOptions entry cannot be applied; use the log's own name");
		}
		refuseSharedDirectory(config.transactionLogsPath, name, logDirectory, directoryNames);
	}
	TransactionLogPolicyResolution policy = resolveTransactionLogPolicy(
		name,
		policyState,
		recordedPolicy,
		requestedPolicy == entry->requestedPolicies.end() ? nullptr : &requestedPolicy->second,
		config.databasePolicy()
	);

	// The log directory and each directory missing above it, which is created with it. Deepest
	// first, the order a rollback has to remove them in.
	std::vector<std::filesystem::path> created;
	if (createdDirectory) {
		created.push_back(logDirectory);
		std::error_code ancestorError;
		for (auto ancestor = logDirectory.parent_path();
			!ancestor.empty() && ancestor != ancestor.parent_path() && !std::filesystem::exists(ancestor, ancestorError);
			ancestor = ancestor.parent_path()) {
			created.push_back(ancestor);
		}
	}
	try {
		rocksdb_js::tryCreateDirectory(logDirectory);
		// Each new directory is an entry in the one above it. One that cannot be synced fails the
		// creation: an obligation left on the new store would be lost with the process, and
		// another log under the same root would publish positions without it.
		for (const auto& directory : created) {
			auto parent = directory.parent_path().empty() ? std::filesystem::path(".") : directory.parent_path();
			if (!rocksdb_js::syncDirectory(parent, /*allowUnsupported=*/true)) {
				throw rocksdb_js::DBException("Transaction log directory " + logDirectory.string() + " could not be created durably: " +
					parent.string() + " could not be synced");
			}
		}
		if (created.size() == 1) {
			// The log root was already there, and a process killed while creating it left its
			// name unsynced with nothing to say so. A root this process did not create may sit
			// in a directory it cannot open, which is not a failed sync.
			auto root = logDirectory.parent_path();
			int openErrno = 0;
			if (!root.parent_path().empty() && root.parent_path() != root &&
				!rocksdb_js::syncDirectory(root.parent_path(), /*allowUnsupported=*/true, &openErrno) &&
				openErrno != EACCES && openErrno != EPERM) {
				throw rocksdb_js::DBException("Transaction log directory " + logDirectory.string() + " could not be created durably: " +
					root.parent_path().string() + " could not be synced");
			}
		}
		applyPolicyAction(logDirectory, policy);
	} catch (...) {
		// A directory left behind would read as durable to the retry, which syncs only what it
		// creates. The record may have been renamed into place before its own sync failed.
		std::error_code ignored;
		if (createdDirectory) {
			std::filesystem::remove(logDirectory / TRANSACTION_LOG_POLICY_RECORD_NAME, ignored);
		}
		for (const auto& directory : created) {
			std::filesystem::remove(directory, ignored);
		}
		throw;
	}

	auto txnLogStore = std::make_shared<TransactionLogStore>(
		name,
		logDirectory,
		config.transactionLogMaxSize,
		config.transactionLogRetentionMs,
		config.transactionLogMaxAgeThreshold
	);
	txnLogStore->applyPolicyResolution(policy);
	txnLogStore->displayPath = std::filesystem::path(config.transactionLogsDisplayPath) / name;
	txnLogStore->parentDirectorySynced = createdDirectory;
	if (createdDirectory) {
		txnLogStore->initializeNewPurgeRecord();
	}
	if (policy.unreadable) {
		warnUnreadablePolicy(*txnLogStore);
	}

	// Use insert_or_assign to replace any closing store with the same name
	entry->stores.insert_or_assign(txnLogStore->name, txnLogStore);
	if (entry->absentFloorLog == name) {
		entry->absentFloorLog.clear();
	}
	return txnLogStore;
}

/**
 * Lists all transaction log store names for the given database path.
 */
napi_value TransactionLogStoreRegistry::ListStores(napi_env env, const std::string& dbPath) {
	napi_value result;
	NAPI_STATUS_THROWS(::napi_create_array(env, &result));

	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::ListStores Registry not initialized\n");
		return result;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::ListStores Entry not found for \"%s\"\n",
				instance.get(), dbPath.c_str());
			return result;
		}

		entry = it->second;
	}

	std::lock_guard<std::mutex> storeLock(entry->storesMutex);

	size_t i = 0;
	NAPI_STATUS_THROWS(::napi_create_array_with_length(env, entry->stores.size(), &result));

	DEBUG_LOG("%p TransactionLogStoreRegistry::ListStores Returning %zu stores for \"%s\"\n",
		instance.get(), entry->stores.size(), dbPath.c_str());

	for (auto& [name, store] : entry->stores) {
		napi_value nameValue;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, store->name.c_str(), store->name.length(), &nameValue));
		NAPI_STATUS_THROWS(::napi_set_element(env, result, i++, nameValue));
	}

	return result;
}

napi_status TransactionLogStoreRegistry::ReadPurgeOptions(napi_env env, napi_value options, PurgeOptions& result) {
	napi_status status = rocksdb_js::getProperty(env, options, "before", result.before);
	if (status == napi_ok) status = rocksdb_js::getProperty(env, options, "destroy", result.destroy);
	if (status == napi_ok) status = rocksdb_js::getProperty(env, options, "includeEntryCounts", result.includeEntryCounts);
	if (status == napi_ok) status = rocksdb_js::getProperty(env, options, "name", result.name);
	return status;
}

napi_value TransactionLogStoreRegistry::PurgedLogFilesToJS(napi_env env, const std::vector<PurgedLogFile>& files, bool includeEntryCounts) {
	napi_value removed;
	NAPI_STATUS_THROWS(::napi_create_array_with_length(env, files.size(), &removed));
	for (size_t i = 0; i < files.size(); i++) {
		napi_value pathValue;
		NAPI_STATUS_THROWS(::napi_create_string_utf8(env, files[i].path.c_str(), files[i].path.length(), &pathValue));

		napi_value element = pathValue;
		if (includeEntryCounts) {
			// opt-in shape: { path: string, entries: number }
			NAPI_STATUS_THROWS(::napi_create_object(env, &element));
			NAPI_STATUS_THROWS(::napi_set_named_property(env, element, "path", pathValue));
			napi_value entriesValue;
			NAPI_STATUS_THROWS(::napi_create_uint32(env, files[i].entryCount, &entriesValue));
			NAPI_STATUS_THROWS(::napi_set_named_property(env, element, "entries", entriesValue));
		}

		NAPI_STATUS_THROWS(::napi_set_element(env, removed, i, element));
	}
	return removed;
}

std::vector<TransactionLogStoreRegistry::PurgedLogFile> TransactionLogStoreRegistry::PurgeStores(const std::string& dbPath, const PurgeOptions& options) {
	std::vector<PurgedLogFile> removed;

	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::PurgeStores Registry not initialized\n");
		return removed;
	}

	const uint64_t before = options.before;
	const bool destroy = options.destroy;
	const bool includeEntryCounts = options.includeEntryCounts;
	const std::string& name = options.name;

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			DEBUG_LOG("%p TransactionLogStoreRegistry::PurgeStores Entry not found for \"%s\"\n",
				instance.get(), dbPath.c_str());
			return removed;
		}

		entry = it->second;
	}

	std::vector<std::shared_ptr<TransactionLogStore>> storesToPurge;

	// Phase 1: Collect stores to process while holding the lock
	{
		std::lock_guard<std::mutex> storeLock(entry->storesMutex);
		for (auto& [storeName, store] : entry->stores) {
			if (name.empty() || store->name == name) {
				storesToPurge.push_back(store);
			}
		}
	}

	// Phase 2: Process stores WITHOUT holding storesMutex
	for (auto& store : storesToPurge) {
		// The record must read unknown before a destroy deletes anything: remove_all deletes in no fixed
		// order, can stop part-way, and takes unflushed segments the purge skips. When that write fails
		// the store stays open and registered, with every file.
		if (destroy && !store->invalidatePurgeRecord()) {
			try {
				std::string msg = "Transaction log store " + store->displayPath.string() +
					" was not deleted: its purge watermark could not be marked unknown first.";
				DEBUG_LOG("%p TransactionLogStoreRegistry::PurgeStores WARNING: %s\n", instance.get(), msg.c_str());
				emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg }));
			} catch (...) {
				// reporting is best-effort
			}
			continue;
		}
		store->purge([&](const std::filesystem::path& filePath, uint32_t entryCount) -> void {
			removed.push_back(PurgedLogFile{ filePath.string(), entryCount });
		},
			destroy, before, includeEntryCounts, options.suppressAge);

		if (destroy) {
			store->tryClose();
		}
	}

	// Phase 3: Remove closed stores from the registry and delete their directories under the lock. A
	// useLog() between the two would build a store over the directory the removal then deletes, and
	// that store's next write would recreate it without a record, which reads as a store that predates
	// the record. The purge already removed every flushed segment, so this unlinks the record and the
	// unflushed segments the purge skipped.
	if (destroy) {
		std::lock_guard<std::mutex> storeLock(entry->storesMutex);
		for (auto& store : storesToPurge) {
			if (!store->isClosing.load(std::memory_order_relaxed)) {
				continue;
			}
			auto storeIt = entry->stores.find(store->name);
			if (storeIt == entry->stores.end() || storeIt->second.get() != store.get()) {
				continue;
			}
			entry->stores.erase(storeIt);
			try {
				removeTransactionLogStoreDirectory(store->path);
			} catch (const std::filesystem::filesystem_error& e) {
				DEBUG_LOG("%p TransactionLogStoreRegistry::PurgeStores Failed to remove log directory %s: %s\n",
					instance.get(), store->path.string().c_str(), e.what());
			} catch (...) {
				DEBUG_LOG("%p TransactionLogStoreRegistry::PurgeStores Unknown error removing log directory %s\n",
					instance.get(), store->path.string().c_str());
			}
		}
	}

	return removed;
}

/**
 * Gets all stores for the given database path.
 */
std::vector<std::shared_ptr<TransactionLogStore>> TransactionLogStoreRegistry::GetStores(const std::string& dbPath) {
	std::vector<std::shared_ptr<TransactionLogStore>> result;

	if (!instance) {
		DEBUG_LOG("TransactionLogStoreRegistry::GetStores Registry not initialized\n");
		return result;
	}

	std::shared_ptr<TransactionLogStoreRegistryEntry> entry;

	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);

		auto it = instance->entries.find(dbPath);
		if (it == instance->entries.end()) {
			return result;
		}

		entry = it->second;
	}

	std::lock_guard<std::mutex> storeLock(entry->storesMutex);
	result.reserve(entry->stores.size());
	for (auto& [name, store] : entry->stores) {
		result.push_back(store);
	}

	return result;
}

/**
 * Gets the number of entries in the registry.
 */
size_t TransactionLogStoreRegistry::Size() {
	if (instance) {
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		return instance->entries.size();
	}
	return 0;
}

TransactionLogCoolResult TransactionLogStoreRegistry::CoolTransactionLogs() {
	TransactionLogCoolResult result;
	if (!instance) {
		return result;
	}

	// Snapshot the structure level-by-level, releasing each mutex before
	// descending, so we never hold a registry/store lock across the madvise()
	// syscall in adviseCold(). The shared_ptr copies keep the entries/stores/
	// files alive for the duration of the pass.
	std::vector<std::shared_ptr<TransactionLogStoreRegistryEntry>> entriesCopy;
	{
		std::lock_guard<std::mutex> lock(instance->entriesMutex);
		entriesCopy.reserve(instance->entries.size());
		for (auto& [path, entry] : instance->entries) {
			entriesCopy.push_back(entry);
		}
	}

	for (auto& entry : entriesCopy) {
		std::vector<std::shared_ptr<TransactionLogStore>> storesCopy;
		{
			std::lock_guard<std::mutex> lock(entry->storesMutex);
			storesCopy.reserve(entry->stores.size());
			for (auto& [name, store] : entry->stores) {
				storesCopy.push_back(store);
			}
		}

		for (auto& store : storesCopy) {
			std::vector<std::shared_ptr<TransactionLogFile>> filesCopy;
			{
				std::lock_guard<std::mutex> lock(store->dataSetsMutex);
				filesCopy.reserve(store->sequenceFiles.size());
				for (auto& [seq, file] : store->sequenceFiles) {
					filesCopy.push_back(file);
				}
			}

			for (auto& file : filesCopy) {
				size_t bytes = file->adviseCold();
				if (bytes > 0) {
					result.maps++;
					result.bytes += bytes;
				}
			}
		}
	}

	DEBUG_LOG("TransactionLogStoreRegistry::CoolTransactionLogs cooled %u maps (%llu bytes)\n",
		result.maps, static_cast<unsigned long long>(result.bytes));
	return result;
}

} // namespace rocksdb_js
