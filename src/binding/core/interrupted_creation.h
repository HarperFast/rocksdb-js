#ifndef __CORE_INTERRUPTED_CREATION_H__
#define __CORE_INTERRUPTED_CREATION_H__

#include <filesystem>
#include <functional>
#include <vector>
#include "rocksdb/env.h"

namespace rocksdb_js {

/**
 * True when `databasePath` is a database whose first creation never finished
 * and that nothing was durably written to, so a writable open may finish the
 * creation with its own options. The conditions and why each is needed are in
 * `database/DESIGN.md`, "An interrupted creation is finished". Any error
 * reading one means false, and nothing is written.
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
