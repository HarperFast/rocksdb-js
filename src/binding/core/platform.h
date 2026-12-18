#ifndef __CORE_PLATFORM_H__
#define __CORE_PLATFORM_H__

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>

namespace rocksdb_js {

size_t getThreadId();

/**
 * The effective per-process open-file limit: the soft `RLIMIT_NOFILE`, further
 * capped by `kern.maxfilesperproc` on macOS (the kernel enforces it even when
 * the rlimit is higher). Returns `0` when the limit cannot be determined
 * (e.g. Windows, where no comparable per-process fd limit applies).
 */
uint64_t getEffectiveOpenFileLimit();

/**
 * Derives a bounded RocksDB `max_open_files` budget from the effective
 * per-process open-file limit: an eighth of the limit — the limit is a
 * process-wide budget shared by every database opened in the process (each
 * derives independently) plus sockets, transaction logs, WAL, and everything
 * else — clamped to [1024, 262144]. Returns `-1` (unlimited) when the limit
 * is unknown (`0`).
 */
int32_t deriveMaxOpenFiles(uint64_t effectiveOpenFileLimit);

/**
 * Sets the current thread's name for diagnostics (visible in top, gdb, etc.).
 * Best-effort and platform-guarded; names longer than the OS limit (15 chars
 * on Linux) are truncated to fit (manually on Linux, where the OS errors
 * instead of truncating).
 */
void setThreadName(const char* name);

std::chrono::system_clock::time_point convertFileTimeToSystemTime(const std::filesystem::file_time_type& fileTime);

constexpr double MAX_TIMESTAMP_MS = 8.64e15;

constexpr double MAX_CLOCK_FLOOR_SKEW_MS = 10.0 * 365.25 * 24.0 * 3600.0 * 1000.0;

/**
 * How far a seeded clock floor may sit ahead of the wall clock before it is
 * reported. A key written moments before a restart can land a hair ahead
 * legitimately; anything past a second means the clock stepped backward, which
 * is worth a line on every restart until it is fixed.
 */
constexpr double CLOCK_FLOOR_AHEAD_WARN_MS = 1000.0;

double getWallClockTimestamp();

// Epoch milliseconds ratcheted strictly increasing for durable transaction/log
// identities. Rollback can stall elapsed deltas; never substitute the steady clock.
double getMonotonicTimestamp();

// Positive scaling preserves non-decreasing order, but rounded samples can be equal.
double steadyClockMilliseconds(std::chrono::steady_clock::duration sinceOrigin);

// Process-local steady milliseconds, comparable across threads, unrelated to the
// epoch clock. Suspend behavior is platform-defined; there is no uniqueness ratchet.
double getSteadyClockNow();

/**
 * Resolves a path to the one spelling this process uses to identify it:
 * symlinks and `..`/`.` components collapsed, relative paths made absolute.
 * Falls back to a purely lexical absolute path when the filesystem cannot be
 * consulted (a missing parent, a permission error) so it never throws.
 *
 * Identity comparisons — the registry key for a secondary workspace, the
 * primary/secondary nesting check, the advisory lock file — must go through
 * this, or two spellings of one directory read as two directories.
 */
std::filesystem::path resolveIdentityPath(const std::string& path);

/**
 * Keeps the module (addon, shared library or executable) that contains
 * `address` loaded for the rest of the process. Node unloads a worker's addons
 * when the worker exits, so code another thread can still call has to be
 * pinned first. Returns false when the module cannot be found or pinned.
 */
bool pinModuleContaining(const void* address);

/**
 * True when `child` is `parent` itself or lives underneath it. Both arguments
 * should already be resolved (see `resolveIdentityPath`). Existing paths are
 * compared by filesystem identity (`equivalent()` over the child's ancestors),
 * which is correct on case-sensitive and case-insensitive volumes alike —
 * case sensitivity is a volume property, not an OS one. A path that does not
 * exist falls back to a lexical, case-preserving prefix test, where a `parent`
 * that already ends in a separator (a filesystem root such as `/` or `C:/`) is
 * handled: the separator is not required twice.
 */
bool isPathWithin(const std::filesystem::path& parent, const std::filesystem::path& child);

// nullptr when `floor` is acceptable, otherwise the reason it is not.
const char* timestampFloorRejection(double floor, double plausibleBound);

bool raiseMonotonicTimestampFloor(double floor);

bool raiseMonotonicTimestampFloor(double floor, double plausibleBound);

/**
 * Reads a millisecond duration out of an environment variable's raw value.
 * Anything that is not a fully consumed non-negative decimal integer yields
 * `defaultMs`; a value above `maxMs` — including one too large for the integer
 * type — yields `maxMs`.
 */
uint64_t parseDurationMs(const char* raw, uint64_t defaultMs, uint64_t maxMs);

/**
 * Fraction of a bounded budget a successful run may use before it is worth
 * reporting. Past this the next growth of the same input crosses into a hard
 * refusal, and the successful run is the only chance to say so first.
 */
constexpr double BUDGET_PRESSURE_FRACTION = 0.75;

/** True when `elapsedMs` used at least BUDGET_PRESSURE_FRACTION of `budgetMs`. */
bool budgetNearlyExhausted(uint64_t elapsedMs, uint64_t budgetMs);

#ifndef _WIN32
/**
 * Flushes `fd` to stable storage. macOS uses `F_FULLFSYNC` (plain `fsync` leaves data in the drive
 * cache), falling back to `fsync` only where it is unsupported; elsewhere `dataOnly` picks
 * `fdatasync`. Returns 0, or -1 with errno set.
 */
int syncDescriptor(int fd, bool dataOnly);
#endif

/**
 * Flushes an existing file's data and metadata to stable storage by path.
 * Returns false when the file cannot be opened or the sync fails.
 */
bool syncFile(const std::filesystem::path& path);

/**
 * Persists a directory's entries (creations, renames, unlinks). A no-op on
 * Windows, where NTFS journals them. On POSIX, a filesystem that rejects fsync
 * on a directory (EINVAL/ENOTSUP/EOPNOTSUPP) counts as success only when
 * `allowUnsupported` is set. `openErrno` receives the errno of a failed open,
 * or 0. Nothing was synced then, so unlike after a failed sync a repeat of the
 * call can still prove the entries durable; EACCES/EPERM is a directory this
 * process may not open at all.
 */
bool syncDirectory(const std::filesystem::path& path, bool allowUnsupported, int* openErrno = nullptr);

/** Test seam; zero is inert. */
extern std::atomic<int> directorySyncErrnoForTesting;

void tryCreateDirectory(
	const std::filesystem::path& path,
	std::filesystem::perms permissions =
		std::filesystem::perms::owner_read |
		std::filesystem::perms::owner_write |
		std::filesystem::perms::owner_exec |
		std::filesystem::perms::group_read |
		std::filesystem::perms::group_exec,
	uint8_t retries = 3
);

} // namespace rocksdb_js

#endif
