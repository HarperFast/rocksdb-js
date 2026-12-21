#ifndef __CORE_INTERRUPTED_CREATION_H__
#define __CORE_INTERRUPTED_CREATION_H__

#include <filesystem>
#include <functional>
#include <vector>
#include "rocksdb/env.h"

namespace rocksdb_js {

/**
 * True when `databasePath` is a database whose first creation never finished:
 * RocksDB writes its first OPTIONS file last, so a process that died (or a
 * `DB::Open` that failed) after `CURRENT` appeared leaves a directory that
 * lists column families and has no OPTIONS file.
 *
 * Every condition must hold, and any error reading one means false:
 * - the MANIFEST lists exactly the default column family;
 * - the directory has no `OPTIONS-*` entry other than a `.dbtmp` temp file,
 *   no table or blob file, and every WAL is a zero-length regular file;
 * - each transaction-log root is absent or empty (a log-only commit has no
 *   RocksDB sequence, so the sequence alone does not rule out durable data);
 * - a read-only open reports sequence 0 and no table or blob file. A database
 *   that was written and then cleared matches the directory checks, and only
 *   its recorded sequence tells it apart.
 *
 * It writes nothing. A database created and never durably written whose
 * OPTIONS files were then removed is indistinguishable and also matches; it
 * has no family whose persisted options hold data.
 */
bool isInterruptedCreation(
	const std::filesystem::path& databasePath,
	const std::vector<std::filesystem::path>& transactionLogRoots
);

/**
 * While alive, makes a `DB::Open` on this thread through `openLockCheckEnv()`
 * run `check` right after RocksDB acquires the database `LOCK`. A check that
 * returns false or throws releases the lock and fails the open, so what the
 * check saw is what the open recovers: no other process can create, write or
 * close the database in between.
 */
class OpenLockCheck final {
public:
	explicit OpenLockCheck(std::function<bool()> check);
	~OpenLockCheck();
	OpenLockCheck(const OpenLockCheck&) = delete;
	OpenLockCheck& operator=(const OpenLockCheck&) = delete;

	/** True once the check has failed an open. */
	bool refused() const {
		return this->refusedOpen;
	}

private:
	friend class OpenLockCheckEnv;
	std::function<bool()> check;
	bool refusedOpen = false;
	OpenLockCheck* previous;
};

/**
 * A process-lifetime Env forwarding everything to `base`. A database opened
 * through it keeps pointing at it until it is destroyed, which is why it is
 * never freed.
 */
rocksdb::Env* openLockCheckEnv(rocksdb::Env* base);

} // namespace rocksdb_js

#endif
