#ifndef __DATABASE_BACKUP_TRANSACTION_LOGS_H__
#define __DATABASE_BACKUP_TRANSACTION_LOGS_H__

#include "rocksdb/status.h"
#include "transaction_log/transaction_log_store.h" // TransactionLogBackupEntry
#include <filesystem>
#include <memory>
#include <set>
#include <string>
#include <functional>
#include <optional>
#include <vector>

namespace rocksdb_js {

struct DBDescriptor;

/**
 * A transaction-log file to back up, tagged with the store it belongs to. The
 * store name is the subdirectory under `transaction_logs/` in both the backup
 * directory layout (`transaction_logs/<backupId>/<store>/<file>`) and the
 * streamed tar layout (`transaction_logs/<store>/<file>`).
 */
struct NamedTransactionLogBackupEntry final {
	std::string storeName;
	TransactionLogBackupEntry file;
	/** Shared by a store's entries; see TransactionLogStore::pinRetention(). */
	std::shared_ptr<void> retentionPin;
};

struct CapturedTransactionLogStore final {
	std::shared_ptr<TransactionLogStore> store;
	std::shared_ptr<void> retentionPin;
	std::optional<TransactionLogBackupEntry> flushedState;
	/** `flushedStateGeneration` when `flushedState` was read; an all-segment purge since voids it. */
	uint64_t flushedStateGeneration;
};

/**
 * Pins retention and reads `txn.state` for every store of the database at
 * `descriptor`, for a backup about to list its files. Read before the listing,
 * each position covers only flushes the listing holds, so a restore can replay
 * writes the files already hold but never skips one they lack (see "Backup
 * replay position" in database/DESIGN.md).
 *
 * When the listing will flush (`listingFlushes`, or a two-phase-commit database,
 * whose listing always flushes), the database is flushed and that flush's
 * position recorded first, so a quiet database's position matches its files.
 */
rocksdb::Status captureTransactionLogStores(
	DBDescriptor* descriptor,
	bool listingFlushes,
	const std::function<bool()>& abandon,
	std::vector<CapturedTransactionLogStore>& captured
);

/**
 * Collects the backup entries for every transaction log store owned by the
 * database at `descriptor` (via the process-global store registry). Each
 * store's files are snapshotted under that store's `dataSetsMutex`. Returns an
 * I/O status instead of letting a native exception escape the backup worker.
 * Malformed headers are warned about and omitted because they have no readable
 * entries; every other open/read failure rejects the incomplete snapshot.
 * Each store's retention purges are held off until its entries are released.
 *
 * With `captured`, each captured store still registered uses its captured
 * `txn.state`. A store registered since the capture is copied without one, so
 * a restore replays it from its first retained entry: the listed files may hold
 * its commits.
 */
rocksdb::Status collectTransactionLogBackupEntries(
	DBDescriptor* descriptor,
	std::vector<NamedTransactionLogBackupEntry>& entries,
	const std::function<bool()>& abandon = nullptr,
	bool waitForUnresolved = true,
	const std::vector<CapturedTransactionLogStore>* captured = nullptr
);

/**
 * The bytes to write for an inline entry. A store's purge record reads as unknown once one of its
 * segments vanished before it could be copied (a destroy or out-of-band delete): the record would
 * otherwise vouch for a history the backup no longer holds. A store's record follows its segments.
 */
std::string backupInlineContents(
	const NamedTransactionLogBackupEntry& named, const std::set<std::string>& storesMissingSegments
);

/**
 * Prefix of the staging directory a snapshot is copied into before being
 * atomically renamed to its final `<backupId>` name. Dot-prefixed so it can
 * never collide with a backup id. A directory still carrying this prefix is a
 * crashed backup's leftover: `removeStaleTransactionLogStaging` sweeps them at
 * backup time (under the backup-dir lock) and `backups.purge` prunes them as
 * orphans (they never match a live id).
 */
inline constexpr const char* TRANSACTION_LOG_STAGING_PREFIX = ".staging-";

/**
 * Best-effort removal of every `.staging-*` leftover under `logsRoot`
 * (`<backupDir>/transaction_logs`). Must only run while holding the backup
 * directory's single-writer lock — that lock is what guarantees no live backup
 * is mid-stage. A missing `logsRoot` is a no-op.
 */
void removeStaleTransactionLogStaging(const std::filesystem::path& logsRoot);

/**
 * Copies the transaction log snapshot into `destBaseDir` (e.g.
 * `<backupDir>/transaction_logs/<backupId>`), laying files out as
 * `<destBaseDir>/<store>/<file>`. Rotated (immutable) files are hard-linked
 * when possible, falling back to a byte copy on any link failure (typically
 * `EXDEV` for a destination on another filesystem — e.g. a mounted network
 * volume — or `ENOTSUP` on filesystems without hard links); the current file
 * and `txn.state` are always copied up to their captured byte limit. The
 * source mtime is preserved on every destination so the store's age-based
 * rotation/retention stays correct after a restore.
 *
 * Crash atomicity: the snapshot is staged in a sibling
 * `TRANSACTION_LOG_STAGING_PREFIX` directory and atomically renamed into
 * `destBaseDir` only after every file copied — the final path either holds the
 * complete snapshot or nothing, never a partial subtree (the backup id is
 * already durably registered with RocksDB by the time this runs, so a partial
 * subtree at the final path would silently restore incomplete logs). When no
 * store has anything to snapshot, `destBaseDir` is not created at all.
 *
 * `sync` mirrors `BackupEngineOptions::sync`: when set, every written file,
 * every created directory, and the publishing rename are fsynced, giving the
 * log payload the same crash durability as the RocksDB files in the backup.
 */
rocksdb::Status backupTransactionLogsToDir(
	DBDescriptor* descriptor,
	const std::filesystem::path& destBaseDir,
	bool sync,
	const std::function<bool()>& abandon = nullptr,
	const std::vector<CapturedTransactionLogStore>* captured = nullptr
);

} // namespace rocksdb_js

#endif
