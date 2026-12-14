#ifndef __TRANSACTION_LOG_STORE_REGISTRY_H__
#define __TRANSACTION_LOG_STORE_REGISTRY_H__

#include <chrono>
#include <map>
#include <memory>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <string>
#include <node_api.h>
#include "transaction_log_store.h"

namespace rocksdb_js {

/**
 * Configuration for transaction log stores associated with a database path.
 */
struct TransactionLogStoreConfig final {
	/**
	 * The path to the transaction logs directory.
	 */
	std::string transactionLogsPath;

	/**
	 * The caller's spelling used only in API results. Filesystem access uses the
	 * captured identity above so a later symlink/CWD change cannot redirect it.
	 */
	std::string transactionLogsDisplayPath;

	/**
	 * The threshold for the transaction log file's last modified time to be
	 * older than the retention period before it is rotated to the next sequence
	 * number. A threshold of 0 means ignore age check.
	 */
	float transactionLogMaxAgeThreshold;

	/**
	 * The maximum size of a transaction log file in bytes before it is rotated
	 * to the next sequence number. A max size of `0` is rejected at open.
	 */
	uint32_t transactionLogMaxSize;

	/**
	 * The retention period of transaction logs in milliseconds.
	 */
	std::chrono::milliseconds transactionLogRetentionMs;

	TransactionLogPolicy databasePolicy() const {
		return {
			static_cast<uint64_t>(this->transactionLogRetentionMs.count()),
			this->transactionLogMaxSize,
			this->transactionLogMaxAgeThreshold,
		};
	}
};

using TransactionLogPolicyRequests = std::map<std::string, TransactionLogPolicyRequest>;

enum class TransactionLogPolicyAdmission {
	CheckOnly,
	/** Keep the entries; the DiscoverStores() call that follows writes the records. */
	KeepForDiscovery,
	/** Keep the entries and write the records: no discovery follows. */
	Record,
};

/** What each kept entry an admission touched held before it, absent when it held none. */
using TransactionLogPolicyUndo = std::vector<std::pair<std::string, std::optional<TransactionLogPolicyRequest>>>;

/**
 * Entry in the transaction log store registry containing the stores map,
 * configuration, and reference count.
 */
struct TransactionLogStoreRegistryEntry final {
	/**
	 * Map of transaction log store name to store instance.
	 */
	std::map<std::string, std::shared_ptr<TransactionLogStore>> stores;

	/**
	 * Mutex to protect the stores map.
	 */
	std::mutex storesMutex;

	/**
	 * Configuration for this database path's transaction log stores.
	 */
	TransactionLogStoreConfig config;

	/**
	 * Reference count tracking how many DBDescriptors are using this entry.
	 */
	size_t refCount = 0;

	/**
	 * The `timestampFloorLog` already resolved for this physical path, or empty.
	 * The clock floor is process-global and the seed is a property of the path,
	 * not of a `DBKey`, so a second descriptor for the same path (a read-only or
	 * secondary open) must not rescan a store the first one may be appending to.
	 * Guarded by `entriesMutex`, and gone with this entry when the last
	 * descriptor for the path closes — so a fresh open seeds again.
	 */
	std::string seededFloorLog;

	/**
	 * Entries writable opens gave for logs, kept so a log created later (or created again after a
	 * destroy) gets its entry. Guarded by `storesMutex`. See DESIGN.md, "Per-log policy".
	 */
	TransactionLogPolicyRequests requestedPolicies;

	/**
	 * The `timestampFloorLog` that was absent when its first seed resolved.
	 * A later first use may create it only if no directory appeared in the
	 * meantime; otherwise its durable keys were never covered by that seed.
	 * Guarded by `storesMutex`.
	 */
	std::string absentFloorLog;

	TransactionLogStoreRegistryEntry() = default;

	TransactionLogStoreRegistryEntry(const TransactionLogStoreConfig& cfg) : config(cfg), refCount(1) {}
};

/**
 * Result of a CoolTransactionLogs() pass.
 */
struct TransactionLogCoolResult final {
	/**
	 * The number of memory maps that had pages advised cold.
	 */
	uint32_t maps = 0;

	/**
	 * The total number of file-backed bytes advised cold across all maps.
	 */
	uint64_t bytes = 0;
};

/**
 * Global registry that manages transaction log stores by database path.
 * This ensures that transaction log stores are shared across multiple
 * DBDescriptors (e.g., write and read-only) for the same database path.
 */
class TransactionLogStoreRegistry final {
private:
	/**
	 * Private constructor for singleton.
	 */
	TransactionLogStoreRegistry() = default;

	/**
	 * Map of database path to registry entry. Uses shared_ptr so entries can
	 * be safely accessed after releasing entriesMutex by taking a copy.
	 */
	std::unordered_map<std::string, std::shared_ptr<TransactionLogStoreRegistryEntry>> entries;

	/**
	 * Mutex to protect the entries map.
	 */
	std::mutex entriesMutex;

	/**
	 * The singleton instance of the registry.
	 */
	static std::unique_ptr<TransactionLogStoreRegistry> instance;

public:
	/**
	 * Initializes the singleton instance.
	 */
	static void Init();

	/**
	 * Shuts down the registry and closes all stores.
	 */
	static void Shutdown();

	/**
	 * Registers a DBDescriptor for the given database path. Increments the
	 * reference count for the path. If this is the first descriptor for the
	 * path, creates a new entry with the given configuration. `dbPath` and every
	 * path accepted below must be the immutable `DBDescriptor::identityPath` so
	 * alternate spellings and CWD changes cannot split the registry.
	 *
	 * @param dbPath The database path.
	 * @param config The transaction log store configuration.
	 */
	static void Register(const std::string& dbPath, const TransactionLogStoreConfig& config);

	/**
	 * Throws when a writable open would reuse transaction log stores that were
	 * loaded read-only (no tail recovery ran, so writer appends would land past
	 * a torn tail — invariant 5); the decision is made per live store, since the
	 * path-global entry can outlive the handle that created it. Call BEFORE
	 * constructing the descriptor: a
	 * throw from Register itself would run the half-built descriptor's close()
	 * and its Unregister would decrement the read-only entry's refcount it
	 * never incremented. Opens are serialized by DBRegistry's databasesMutex,
	 * so check-then-register cannot interleave with another open.
	 */
	static void EnsureWritableRegistrationSafe(const std::string& dbPath, bool readOnly);

	/**
	 * Admits a writable open's `transactionLogOptions`. An entry for a log already loaded in this
	 * process must equal the values in force; an entry for any other log must agree with one
	 * already kept for it on every setting both name. Every entry is checked before anything is
	 * written or kept, so a conflicting entry throws DBException having changed nothing, and
	 * `CheckOnly` stops there. Kept entries are the union of what the opens of this registry entry
	 * gave each log, for DiscoverStores() or the log's creation. A loaded log with no record gets
	 * one: written here under `Record`, and by the DiscoverStores() call that must follow under
	 * `KeepForDiscovery`, staged with that call's other records. Returns what RetractPolicies()
	 * needs to take this call's part back out.
	 */
	static TransactionLogPolicyUndo AdmitPolicies(
		const std::string& dbPath,
		const TransactionLogPolicyRequests& requests,
		TransactionLogPolicyAdmission admission
	);

	/** Restores the kept entries of an open whose later step failed. */
	static void RetractPolicies(const std::string& dbPath, const TransactionLogPolicyUndo& undo) noexcept;

	/**
	 * Unregisters a DBDescriptor for the given database path. Decrements the
	 * reference count. If the reference count reaches zero, closes and removes
	 * all transaction log stores for that path.
	 *
	 * @param dbPath The database path.
	 */
	static void Unregister(const std::string& dbPath);

	/**
	 * Discovers existing transaction log stores in the transaction logs
	 * directory for the given database path.
	 *
	 * @param dbPath The database path.
	 * @param callerReadOnly Whether the OPENING handle's database is
	 * read-only/secondary. Like ResolveStore, the caller's mode decides — the
	 * path-global entry is shared by every handle on the path and outlives the
	 * one that created it, so a writer that has since closed must not make this
	 * discovery load stores writably (retention purge and recoverTail()
	 * truncation against what may be a live primary's logs — invariant 5).
	 * @param callerRetentionOff The opening handle's `transactionLogRetention`
	 * is off. The entry's config may be another handle's (a reader that
	 * registered first), and this open must not purge a recorded log by age.
	 */
	static void DiscoverStores(const std::string& dbPath, bool callerReadOnly, bool callerRetentionOff = false);

	/**
	 * Raises the process-wide monotonic timestamp floor from the caller-named,
	 * locally originated log. Call after DiscoverStores() has completed recovery;
	 * throws when the scan cannot establish a complete, plausible floor.
	 */
	static void SeedTimestampFloor(
		const std::string& dbPath, const std::string& logName, bool callerReadOnly
	);

	/**
	 * The `timestampFloorLog` already resolved for this physical path, or empty
	 * when the path has none. Descriptors are per `DBKey` and an open carrying no
	 * option stamps an empty name on its own, so a descriptor's copy cannot answer
	 * this.
	 */
	static std::string ResolvedTimestampFloorLog(const std::string& dbPath);

	/**
	 * Resolves (finds or creates) a transaction log store by name for the
	 * given database path.
	 *
	 * @param dbPath The database path.
	 * @param name The name of the transaction log store.
	 * @param callerReadOnly Whether the resolving handle's database is
	 * read-only/secondary. The CALLER's mode — never the path-global entry,
	 * which is shared by every handle on the path — decides whether a missing
	 * store may be created: a read-only caller gets only stores live in this
	 * process and never mkdirs into what may by now be a foreign live primary's
	 * tree. "Live in this process" includes a store an in-process writer
	 * created after this handle opened; only a cross-process primary's new
	 * stores are invisible until reopen.
	 * @returns The transaction log store, or null for a read-only caller whose
	 * store is not resident.
	 */
	static std::shared_ptr<TransactionLogStore> ResolveStore(
		const std::string& dbPath,
		const std::string& name,
		bool callerReadOnly
	);

	/**
	 * Lists all transaction log store names for the given database path.
	 *
	 * @param env The N-API environment.
	 * @param dbPath The database path.
	 * @returns A JavaScript array of store names.
	 */
	static napi_value ListStores(napi_env env, const std::string& dbPath);

	struct PurgeOptions final {
		uint64_t before = 0;
		bool destroy = false;
		bool includeEntryCounts = false;
		std::string name;
		/** The calling handle opened with retention off: only `before` and `destroy` choose files. */
		bool suppressAge = false;
	};

	struct PurgedLogFile final {
		std::string path;
		uint32_t entryCount;
	};

	/**
	 * Reads `purgeLogs()` options. Runs caller JavaScript (getters), so it must
	 * not be called while holding a descriptor's OperationGuard.
	 */
	static napi_status ReadPurgeOptions(napi_env env, napi_value options, PurgeOptions& result);

	/**
	 * Purges transaction logs for the given database path. Calls no N-API.
	 *
	 * @returns The removed log files.
	 */
	static std::vector<PurgedLogFile> PurgeStores(const std::string& dbPath, const PurgeOptions& options);

	/**
	 * Builds `purgeLogs()`'s result: paths, or `{ path, entries }` objects.
	 */
	static napi_value PurgedLogFilesToJS(napi_env env, const std::vector<PurgedLogFile>& files, bool includeEntryCounts);

	/**
	 * Gets all stores for the given database path. Used by flush event
	 * listeners to notify stores of flush events.
	 *
	 * @param dbPath The database path.
	 * @returns A vector of transaction log stores (may be empty if path not found).
	 */
	static std::vector<std::shared_ptr<TransactionLogStore>> GetStores(const std::string& dbPath);

	/**
	 * Gets the number of entries in the registry (for debugging/testing).
	 */
	static size_t Size();

	/**
	 * Advises the kernel that the file-backed pages of every mapped transaction
	 * log across all registered database paths are cold (MADV_COLD), so they are
	 * reclaimed first under memory pressure. Intended to be called periodically
	 * by a single timer driven from the host (e.g. Harper's main thread); since
	 * this registry is a process-global singleton shared across all worker
	 * threads, one call covers every worker's maps. Safe to call concurrently
	 * with reads and writes — see TransactionLogFile::adviseCold().
	 *
	 * @returns The number of maps cooled and total bytes advised.
	 */
	static TransactionLogCoolResult CoolTransactionLogs();
};

} // namespace rocksdb_js

#endif
