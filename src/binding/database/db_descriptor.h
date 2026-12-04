#ifndef __DB_DESCRIPTOR_H__
#define __DB_DESCRIPTOR_H__

#include <memory>
#include <node_api.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <queue>
#include <set>
#include <thread>
#include <unordered_map>
#include <functional>
#include <vector>
#include "rocksdb/db.h"
#include "rocksdb/statistics.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/utilities/optimistic_transaction_db.h"
#include "rocksdb/utilities/options_util.h"
#include "options/db_options.h"
#include "core/column_family_lifetime.h"
#include "database/commit_worker.h"
#include "transaction_log/transaction_log_store_registry.h"
#include "core/background_error.h"
#include "core/verification_table.h"
#include "core/platform.h"
#include "core/write_stall_debounce.h"
#include "napi/event_emitter.h"
#include "napi/helpers.h"
#include "napi/async.h"

namespace rocksdb_js {

// forward declarations
struct ColumnFamilyDescriptor;
struct DBDescriptor;
struct DBHandle;
struct DBKey;
struct LockHandle;
struct TransactionHandle;
struct UserSharedBufferData;
struct UserSharedBufferFinalizeData;

/**
 * `attachedWriteBufferManager` must be the manager the database this column family belongs to
 * holds (null when none), never the current `DBSettings` value — see
 * `resolveMaxWriteBufferSizeToMaintain` for why they diverge. `writeBufferManagerBudget` is that
 * manager's budget, captured with it.
 */
rocksdb::ColumnFamilyOptions buildColumnFamilyOptions(
	const DBOptions& options,
	const rocksdb::WriteBufferManager* attachedWriteBufferManager,
	size_t writeBufferManagerBudget,
	std::shared_ptr<rocksdb::Cache> blockCache,
	rocksdb::ColumnFamilyOptions cfOptions = {}
);

/**
 * Closes and deletes a RocksDB instance without waiting for compaction:
 * `Close()` cancels background work and waits only for jobs already running,
 * which abort promptly. `DBDescriptor::finishClose()` normally closes the
 * database first and reports the status; `Close()` is idempotent, so this is
 * the close for every other release (a failed open, a quarantined descriptor).
 */
struct DBDeleter {
	void operator()(rocksdb::DB* db) const {
		if (db) {
			DEBUG_LOG("DBDeleter::operator() Closing database\n");
			rocksdb::Status status = db->Close();
			DEBUG_LOG("DBDeleter::operator() Closed database (%s), deleting\n", status.ToString().c_str());
			delete db;
			DEBUG_LOG("DBDeleter::operator() Deleted database\n");
		}
	}
};

/**
 * Bounded waits for coordinated-retry commits parked on a conflicting holder's
 * VT lock, so a holder that never releases resolves RETRY_NOW instead of
 * parking forever (harper#2001, see AGENTS.md note 12). One instance per
 * `DBDescriptor`, with one lazily-started thread tracking every outstanding
 * deadline.
 *
 * Deliberately standalone — it holds no reference back to its descriptor, and
 * nothing reachable from `fire()` touches the descriptor or `DBRegistry`.
 * `fire()` is called from a `LockTracker` wake callback, which
 * `LockTracker::wake()` invokes inline while the *process-global* VT
 * `writerMutex_` is held (`VerificationTable::releaseWriteIntent` and
 * `cancelForDB` both wake under it), so the standing invariant on that path is:
 * do not block, and do not re-enter the VT or the registry. A
 * `DBRegistry::PurgeIfUnreferenced` from there can claim the purge and run
 * `finishClose()` -> `cancelForDB()` -> a second lock of that same
 * non-recursive `writerMutex_`, wedging every database's write-intent path.
 * Holding the wake closure's `weak_ptr` on this object rather than on the
 * descriptor is also what keeps its transient `.lock()` out of the
 * descriptor's `use_count`, which `PurgeIfUnreferenced` keys its "no handles
 * left" decision on — so there is no purge-skip window to retry in the first
 * place (the HarperFast/rocksdb-js#672 hazard).
 *
 * Each park owns its `LockTracker` wake registration and cancels it as the
 * park ends, so a timed-out or abandoned park leaves nothing registered on a
 * lock that is still held. Cancelling cannot recall a callback `wake()` has
 * already claimed, so a closure can still run after its entry is gone: parks
 * are therefore keyed by a monotonic `id`, not the entry's address, which a
 * later, unrelated park could reuse. `fired` is the exactly-once
 * gate shared with that park's wake callback — whichever side wins the CAS
 * calls+releases `tsfn`, always under `mutex` so a concurrent `releaseByEnv()`
 * for a dying env cannot observe "nothing to cancel" while the other side is
 * mid-call on that env's tsfn.
 */
class ParkTimeoutRegistry final {
public:
	~ParkTimeoutRegistry();

	/**
	 * JS thread (`completeCommitWork`). Registers a bounded wait, lazily
	 * starting the single timeout thread. Returns the new park's id, or 0 if
	 * the registry is shut down or thread creation failed -- either way the
	 * caller resolves inline instead of parking with no timeout behind it.
	 */
	uint64_t schedule(
		napi_env env,
		unsigned timeoutMs,
		napi_threadsafe_function tsfn,
		std::shared_ptr<std::atomic<bool>> fired
	);

	/**
	 * Resolves a specific park early because its VT lock's holder released
	 * (LockTracker wake callback, any thread, VT `writerMutex_` held). A no-op
	 * if the id is already gone -- claimed by the timeout thread, by
	 * `releaseByEnv`, or drained by `shutdown`.
	 */
	void fire(uint64_t id);

	/**
	 * JS thread, after `schedule()`. Hands the park the registration its wake
	 * callback was added with; if the park already ended (timeout, a real wake,
	 * shutdown), the registration is cancelled on return instead.
	 */
	void attachWakeRegistration(uint64_t id, LockTracker::WakeRegistration registration);

	/**
	 * Module env-cleanup hook. Cancels every pending park registered for a
	 * dying env -- released, never called, so neither the timeout thread nor a
	 * later real wake can fire into a tsfn Node is about to free.
	 */
	void releaseByEnv(napi_env env);

	/**
	 * Descriptor close: stop and join the timeout thread, then resolve
	 * (call+release) every park still pending. `cancelForDB`, called just
	 * before this, cannot be relied on to have woken everything -- a park can
	 * be registered on a foreign-`dbId` tracker (colliding VT slot) that only
	 * wakes a different database. Idempotent (called from both `finishClose()`
	 * and the descriptor's destructor, matching `commitWorker`).
	 */
	void shutdown();

private:
	using DeadlineIndex = std::multimap<std::chrono::steady_clock::time_point, uint64_t>;

	struct ParkTimeout {
		uint64_t id;
		napi_env env;
		napi_threadsafe_function tsfn;
		std::shared_ptr<std::atomic<bool>> fired;
		DeadlineIndex::iterator deadlineIt;
		LockTracker::WakeRegistration wakeRegistration;
	};

	/** Detaches `id` from both indexes; null if already claimed. Holds `mutex`. */
	std::unique_ptr<ParkTimeout> take(uint64_t id);

	/**
	 * Cancels a claimed park's wake registration, then calls+releases its tsfn
	 * unless another side already won the exactly-once gate. Every caller holds
	 * `mutex`.
	 */
	static void resolve(ParkTimeout& park);

	/** Runs on `thread` until `shutdown()` stops it. */
	void runLoop();

	std::mutex mutex;
	std::condition_variable cv;
	std::unordered_map<uint64_t, std::unique_ptr<ParkTimeout>> parks;
	// Deadline-ordered view of `parks`: the timeout thread needs the earliest
	// deadline on every wakeup, and scanning for it under `mutex` would put an
	// O(N) loop on the same lock `fire()` must take while holding the global VT
	// `writerMutex_`.
	DeadlineIndex deadlines;
	uint64_t nextId = 1;
	std::thread thread;
	bool threadStarted = false;
	bool stopped = false;
};

struct DBEventListenerState;

/**
 * How a transaction leaves the registry it was added to without holding a
 * `shared_ptr<DBDescriptor>`, which would make a racing last-handle close skip
 * its purge (`use_count() > 1`). `TransactionHandle::close()` cannot retry that
 * purge: it runs on commit-lane and libuv threads that `finishClose()` joins or
 * waits for. `mutex` is the descriptor's `txnsMutex`, so removal takes no extra
 * lock; `~DBDescriptor` clears `descriptor` under it before anything else.
 */
struct TransactionRegistryLink final {
	explicit TransactionRegistryLink(DBDescriptor* descriptor) : descriptor(descriptor) {}

	void remove(const std::shared_ptr<TransactionHandle>& txnHandle);
	void detach();

	std::mutex mutex;

private:
	DBDescriptor* descriptor;
};

/**
 * Descriptor for a RocksDB database, its column families, and any in-flight
 * transactions. The DBRegistry uses this to track active databases and reuse
 * RocksDB instances.
 */
struct DBDescriptor final : public std::enable_shared_from_this<DBDescriptor> {
	/**
	 * The path of the database.
	 */
	std::string path;

	/**
	 * `path` resolved to filesystem identity ONCE, at open, and the key both
	 * registries address this database by: the `DBKey::path` component (see
	 * `descriptorKey()` in db_registry.h) and every TransactionLogStoreRegistry
	 * call.
	 *
	 * Two spellings of one directory (relative vs absolute, a trailing slash,
	 * macOS `/tmp` -> `/private/tmp`) must not become two entries. In the log
	 * registry that would blind the guards that keep a writer off a
	 * read-only-loaded store, letting a writer truncate a segment a reader had
	 * mapped; in the database registry it would build a second descriptor for one
	 * directory and open a second secondary instance on one workspace — the
	 * in-process half of the exclusivity contract (invariant 19), which the
	 * `.secondary.lock` cannot cover where that lock degrades to a no-op.
	 *
	 * Resolving is not safe to repeat: `weakly_canonical`/`absolute` consult the
	 * process CWD, and nothing absolutizes the database path, so a
	 * `process.chdir()` between two resolutions of one path yields two keys — a
	 * later lookup would miss the entry it registered. `DBRegistry::OpenDB`
	 * resolves once and passes the result down, so one open produces exactly one
	 * identity.
	 */
	std::string identityPath;

	/**
	 * Process-unique identity for this descriptor's *open lifecycle*, used as the
	 * database component of every VerificationTable slot address (with cfId + key).
	 *
	 * The descriptor heap pointer is NOT usable for this: it is freed on close and
	 * routinely re-used by the allocator on the next reopen of the same path, while
	 * RocksDB keeps cfId stable across reopens. That let a version cached by a prior
	 * in-process incarnation be addressed — and trusted (spurious FRESH) — by the
	 * next one, resolving present keys as stale/absent until the slots settled
	 * (HarperFast/harper#1864). A monotonic per-open epoch is unique across the whole
	 * process lifetime, so a reopened DB can never collide with a prior incarnation's
	 * slots regardless of address reuse. It is only ever compared for equality (slot
	 * hashing, cancelForDB), never dereferenced.
	 */
	const uint64_t vtEpoch;

	/**
	 * The mode of the database: optimistic or pessimistic. `DBRegistry`
	 * defaults this to `DBMode::Optimistic`.
	 */
	DBMode mode;

	/** An optimistic database opened with `occValidation: 'parallel'`, which validates commits off the write thread. */
	bool parallelValidation = false;

	/** The `occLockBuckets` this optimistic database opened with (0 otherwise); read only by the open-snapshot probe. */
	uint32_t occLockBuckets = 0;

	/**
	 * Whether the database was opened in readonly mode via
	 * `DB::OpenForReadOnly` or as a secondary via `DB::OpenAsSecondary`. When
	 * true, write operations are not supported.
	 */
	bool readOnly;

	/**
	 * The secondary instance's workspace directory when the database was opened
	 * via `DB::OpenAsSecondary`; empty otherwise. Part of the registry identity
	 * (see `descriptorKey()` in db_registry.h) — every purge path must carry it
	 * or the secondary's registry entry is silently missed and leaks.
	 */
	std::string secondaryPath;

	/**
	 * This descriptor's registry key, built once at construction so a pin release can hold the
	 * key past the pin without allocating (`releaseDescriptorPin()` in db_registry.h).
	 */
	const std::shared_ptr<const DBKey> registryKey;

	/**
	 * Kernel advisory lock (see core/file_lock.h) held on the secondary
	 * workspace's `.secondary.lock` for the descriptor's whole open lifecycle;
	 * 0 when not secondary. RocksDB itself does NOT reject two secondary
	 * instances sharing a workspace (verified against the pinned build —
	 * test/native/secondary_blob_test.cc), and they would corrupt each other's
	 * state, so exclusivity is enforced here: in-process by the registry key,
	 * cross-process by this lock. Released in finishClose() after the RocksDB
	 * instance is destroyed; the kernel releases it on process death.
	 */
	uint32_t secondaryLockToken = 0;

	/**
	 * Base column family options retained from `DB::Open`. Families created
	 * later start from these and apply the creating handle's per-CF options
	 * (memory, filters, blob files; see `buildColumnFamilyOptions`).
	 */
	rocksdb::ColumnFamilyOptions cfOptions;

	/**
	 * The record compaction filter factory installed on every column family,
	 * or null when the database was opened without `compactionFilter`. Rules
	 * are kept in it per column-family id.
	 */
	std::shared_ptr<RecordCompactionFilterFactory> compactionFilterFactory;

	/**
	 * The RocksDB database instance.
	 */
	std::shared_ptr<rocksdb::DB> db;

	/**
	 * The process-wide `WriteBufferManager` this database attached at open, or
	 * null. Recorded because attachment is decided per open: a database opened
	 * before the manager was configured, or after its size was reset to 0, does
	 * not draw on the budget and must not appear in a stall report explaining it.
	 */
	rocksdb::WriteBufferManager* const attachedWriteBufferManager;

	/**
	 * Shared with this database's RocksDB event listener, which reaches the
	 * descriptor through it without holding a reference; detached in the
	 * destructor.
	 */
	std::shared_ptr<DBEventListenerState> eventListenerState;

	/**
	 * Map of column family name to column family handle.
	 */
	std::unordered_map<std::string, std::shared_ptr<ColumnFamilyDescriptor>> columns;

	/**
	 * A dropped column family whose memtables a live handle may still be
	 * charging to the WriteBufferManager after it left `columns`.
	 *
	 * The retention target is copied out rather than read back through the
	 * reference, so the stall inventory can count these without calling
	 * `weak_ptr::lock()`: releasing that temporary could be the last reference,
	 * destroying the RocksDB column-family handle on the sampling thread while
	 * both `databasesMutex` and `columnsMutex` are held.
	 */
	struct DroppedColumnFamily final {
		std::weak_ptr<ColumnFamilyDescriptor> descriptor;
		int64_t maxWriteBufferSizeToMaintain = 0;
	};

	/**
	 * Guarded by `columnsMutex`. Pruned of expired entries on every drop, so it
	 * holds at most the families that were still live at the previous drop.
	 */
	std::vector<DroppedColumnFamily> droppedColumns;

	/**
	 * Retired generations whose physical `DropColumnFamily` has not completed,
	 * whether because a commit still holds a claim or because an attempt
	 * failed. Membership is the whole state: whether one can be dropped right
	 * now is `lifetime.admitted`/`reclaimClaimed`, which `reclaimColumnFamily`
	 * already reads atomically, so nothing here duplicates it. The strong
	 * reference keeps the RocksDB handle alive until the drop has run; the
	 * entry is erased by `reclaimColumnFamily` on success. Guarded by
	 * `columnsMutex`.
	 */
	std::vector<std::shared_ptr<ColumnFamilyDescriptor>> retiring;

	/**
	 * Signalled (without any lock) whenever `retiring` changes, so
	 * `DBRegistry::OpenDB` can wait for a same-name generation to finish
	 * reclaiming before creating the fresh family. Waiters poll in short
	 * slices under `databasesMutex`, so a notify that lands between their
	 * predicate check and their wait is bounded, not lost.
	 */
	std::shared_ptr<std::condition_variable> retiringCondition;

	/**
	 * Mutex to protect the columns map. Column families can be retired on drop
	 * (see `retireColumnFamily`) while other threads iterate the map:
	 * the JS thread via the `columns` getter or `DBRegistry::OpenDB`, libuv
	 * worker threads via `flush()`, and a closing thread via `close()`. Lock
	 * ordering: when both are held, `DBRegistry::databasesMutex` is acquired
	 * BEFORE `columnsMutex`; `columnsMutex` is never held while acquiring the
	 * registry mutex.
	 */
	std::mutex columnsMutex;

	/**
	 * Set from before a column family create until it succeeds: a failed create
	 * can commit families without saving the OPTIONS file, the only record of
	 * their compression a cold open reads. RocksDB keeps its own stale flag,
	 * which misses a batch that returned no handle. Guarded by `columnsMutex`.
	 */
	bool optionsFileStale = false;

	/**
	 * The RocksDB statistics instance.
	 */
	std::shared_ptr<rocksdb::Statistics> statistics;

	/**
	 * Map of transaction id to transaction handle.
	 */
	std::unordered_map<uint64_t, std::shared_ptr<TransactionHandle>> transactions;

	/**
	 * Atomic counter for generating unique transaction IDs for this RocksDB
	 * instance. Sadly we cannot use RocksDB's transaction IDs because they are
	 * implementation-dependent and are assigned lazily with a default of 0
	 * causing collisions in the transactions map.
	 */
	std::atomic<uint64_t> nextTransactionId{ 1 };

	const std::shared_ptr<TransactionRegistryLink> transactionRegistryLink =
		std::make_shared<TransactionRegistryLink>(this);

	/**
	 * Mutex to protect the transactions map and closables set. When both are
	 * held, DBRegistry::databasesMutex precedes txnsMutex; no txnsMutex holder
	 * acquires the registry mutex.
	 */
	std::mutex& txnsMutex = transactionRegistryLink->mutex;

	/**
	 * Set of closables to be closed when the descriptor is closed.
	 */
	std::map<Closable*, std::weak_ptr<Closable>> closables;

	/**
	 * Mutex to protect the locks map. When both are held,
	 * DBRegistry::databasesMutex precedes locksMutex; no locksMutex holder
	 * acquires the registry mutex.
	 */
	std::mutex locksMutex;

	/**
	 * Map of lock key to lock handle.
	 */
	std::unordered_map<std::string, std::shared_ptr<LockHandle>> locks;

	/**
	 * A flag used by the `DBRegistry` to indicate the database is being closed,
	 * this descriptor should not be used, and it should create a new
	 * descriptor.
	 *
	 * Every guarded call on every worker reads it, so it gets a cache line of its
	 * own: `operationsInFlight` below is written by every commit and iterator
	 * (128 bytes covers Apple Silicon's line size).
	 */
	char closingPadBefore[128];
	std::atomic<bool> closing{ false };
	char closingPadAfter[128];
	// finishClose() can be retried after a quarantined failure. These guards
	// prevent its one-shot stages from running twice while later idempotent
	// cleanup resumes from the failed point.
	bool closeWorkersStopped = false;
	bool transactionLogsUnregistered = false;
	// Set once the close-time flush has succeeded. finishClose() then cancels
	// background work, after which a flush or manual compaction fails with
	// ShutdownInProgress, so a retry skips both.
	bool closeFlushed = false;

	/**
	 * Cancellation token handed to `rocksdb::CompactRangeOptions::canceled` by
	 * every cancellable *synchronous* `compactRange()`. Contract, in four parts:
	 *
	 *  1. It is armed in exactly one place -- `beginClose()`, under the same
	 *     transition that publishes `closing` -- so a close claim and manual
	 *     compaction cancellation are one step. Arming it any later reopens the
	 *     window this exists to close: `finishClose()` drains
	 *     its handles' in-flight calls with an untimed wait, and a synchronous
	 *     `compactSync()`/`clearSync()` blocks it for the compaction's whole
	 *     duration. `DestroyDB`/`Shutdown` also claim every entry for a path
	 *     under one lock and then close them sequentially, so arming at claim
	 *     time cancels compactions on descriptors whose own `finishClose()` has
	 *     not started yet.
	 *  2. It is never cleared. Close-initiated compaction passes a null cancel
	 *     token instead, since nothing external is waiting on it, and a
	 *     descriptor never leaves the closing state.
	 *  3. It covers synchronous compaction only. Async `compact()`/`clear()`
	 *     released their operation guard at setup handoff, so this drain does not
	 *     await them; they are awaited by `DBHandle::close()`'s async-work drain
	 *     and cancelled by the per-handle token, which a self-close arms before
	 *     it ever reaches `beginClose()` and a foreign close arms from
	 *     `finishClose()` ahead of its first blocking step. See
	 *     `DBHandle::compactCancelRequested` and AGENTS.md invariant 6.
	 *  4. It is private to this descriptor and never aliased onto `closing`.
	 *     RocksDB writes through this pointer -- `DisableManualCompaction()`
	 *     sets the caller's atomic -- and `closing == true` means the registry
	 *     has an owner committed to running `finishClose()`. Letting RocksDB
	 *     publish that state would leave a half-closed descriptor with no
	 *     closer, wedging every later open of the path.
	 *
	 * Covered by `test/fixtures/fork-compact-cancel-sync.mts`, which fails both
	 * if the token stops reaching RocksDB and if arming moves past the in-flight
	 * drain. It does not separate arming here from arming at the top of
	 * `finishClose()` -- for a single descriptor those are equivalent, and the
	 * batch-claim case in (1) is what makes this the right home.
	 */
	std::atomic<bool> compactCancelRequested{ false };

	/**
	 * Counter tracking in-flight database operations that are not counted on a
	 * handle (`OperationGuard`: iterators, transactions, commits, backups).
	 * close() uses atomic::wait() to block until this reaches zero.
	 */
	std::atomic<uint32_t> operationsInFlight{ 0 };

	/**
	 * Mutex to prevent concurrent compaction operations.
	 */
	std::mutex compactMutex;

	/**
	 * Serializes TryCatchUpWithPrimary calls on this (shared, process-global)
	 * secondary instance: RocksDB does not document catch-up as safe to run
	 * reentrantly, and handles across envs share one descriptor.
	 */
	std::mutex catchUpMutex;

	/**
	 * Per-database event emitter. Listeners attached here only fire for events
	 * emitted on this descriptor. Cleaned up per-DBHandle on close and fully
	 * cleared when the descriptor itself closes. When both are held,
	 * DBRegistry::databasesMutex precedes the emitter's internal mutex; emitter
	 * operations never acquire the registry mutex.
	 */
	EventEmitter events;

	/**
	 * The most recent background error, serialized to a JSON string
	 * (`backgroundErrorToJson`), or empty when none has occurred. Stored as a
	 * plain string — not any N-API value — so `OnBackgroundError` can write it
	 * from a RocksDB background thread with no `napi_env` involved; the JS thread
	 * reconstructs a `BackgroundError` from it on demand (`getLastError()`) and
	 * when emitting the `'error'` event. Guarded by `lastErrorMutex`. Purely
	 * historical: it is NOT cleared by `resume()` (see HarperFast/rocksdb-js#730).
	 */
	std::mutex lastErrorMutex;
	std::string lastError;

	/**
	 * Stores the latest serialized background error AND, for a non-empty `json`,
	 * emits the per-database `'error'` event with the reconstructed
	 * `BackgroundError`. An empty `json` is a silent reset (no event) — the
	 * clear path behind `db.setLastError(null)`. Safe to call from a RocksDB
	 * background thread (store) or the JS thread; the emit is dispatched
	 * asynchronously via the thread-safe emitter.
	 */
	void setLastError(std::string json);

	/** Returns the latest serialized background error, or empty when none (JS thread). */
	std::string getLastError();

	/**
	 * Emits the per-database `'writeStall'` event when a column family's RocksDB
	 * write-stall condition changes. Listeners receive three string args:
	 * `(columnFamily, previousCondition, currentCondition)` where each condition
	 * is `'normal' | 'delayed' | 'stopped'`. Safe to call from a RocksDB
	 * background thread; the emit is dispatched asynchronously via the
	 * thread-safe emitter, and is a no-op when there are no listeners.
	 */
	void emitWriteStall(
		const std::string& columnFamily,
		rocksdb::WriteStallCondition previous,
		rocksdb::WriteStallCondition current
	);

	/**
	 * Per-column-family debounce for the `'writeStall'` event (rising-edge,
	 * rate-limited; see `core/write_stall_debounce.h`). The window is resolved once
	 * on the JS thread at construction into `writeStallDebounceWindowMs`, so the
	 * emit path — a RocksDB background thread — never calls `::getenv`.
	 */
	WriteStallDebounce writeStallDebounce;
	uint64_t writeStallDebounceWindowMs = 0;

	/**
	 * Workers executing async transaction commits off the libuv threadpool,
	 * shared by all envs/handles on this database. By default only
	 * commitWorker runs: each commit executes its log write and RocksDB commit
	 * back to back on one of up to `commitThreads` threads, in dispatch order
	 * only with one (logWorker is never started). In two-lane mode
	 * (ROCKSDB_JS_COMMIT_THREAD=2) the log lane writes transaction-log batches
	 * in dispatch order, then forwards each commit to commitWorker — see
	 * commitThreadMode() in transaction.cpp.
	 *
	 * Declared commit-worker-first so member destruction (reverse order) tears
	 * down the log lane before the worker it feeds; finishClose() shuts both
	 * down explicitly in that order first.
	 */
	CommitWorker commitWorker{ "rocksdb-commit" };
	CommitWorker logWorker{ "rocksdb-txnlog" };

	/**
	 * Per-env commit-completion plumbing. The commit thread is shared across
	 * every env that opened this database, but each async commit's completion
	 * must run on the env that issued it — so completions are marshalled back
	 * via a threadsafe function created lazily per env.
	 *
	 * `completionStateMutex` guards both the commit thread's tsfn call
	 * (`dispatch`) and the release of the env's tsfn (`release`, called by
	 * `releaseCommitCompletionsByEnv` from the module env-cleanup hook when a
	 * worker env exits, or by `finishClose`). Making the call while holding
	 * the mutex is what keeps it safe against env teardown: a dying env's
	 * cleanup hook must take the same mutex to release, and Node runs that
	 * hook before freeing the env's tsfns — so the tsfn cannot be freed
	 * mid-call. This is the same discipline `EventEmitter::notify` uses
	 * (HarperFast/harper#1370). A per-commit `napi_acquire_threadsafe_function`
	 * does NOT close this window (env teardown does not honor the tsfn-level
	 * acquire count).
	 */
	struct CommitCompletion {
		// Guards this environment's TSFN, pending count, and closed flag.
		// N-API calls and env-cleanup release take the same lock: shared_ptr
		// pins this object, not the Node env/TSFN, and TSFN acquire counts do
		// not prevent env teardown. Other environments have their own lock.
		std::mutex completionStateMutex;
		napi_threadsafe_function tsfn = nullptr;
		// In-flight commits for this env; drives ref/unref so the event loop is
		// kept alive until completions run, but can still exit when idle.
		uint32_t pending = 0;
		// Terminal even while a DBHandle or in-flight commit retains this object:
		// a cached registration must never recreate a released env's TSFN.
		bool closed = false;

		/**
		 * JS thread. Ensures a completion tsfn exists (created with `callJs`)
		 * and accounts a newly dispatched commit, ref-ing the tsfn as the env
		 * goes from idle to busy. Call on the env's own JS thread before
		 * enqueuing the commit. Sets `closed` without registering when this
		 * completion has been released — the caller must then reject the commit.
		 */
		napi_status registerCommit(napi_env env, napi_threadsafe_function_call_js callJs, bool& closed);

		/**
		 * Commit thread. Delivers a completed commit's `state` to its originating
		 * env. Returns false once the env is torn down or the completion is
		 * released (see database/DESIGN.md, "A commit thread drops a completion
		 * only when its env is gone") — the caller then drops the state.
		 */
		bool dispatch(void* state);

		/**
		 * JS thread (completion callback). Accounts a finished commit, unref-ing
		 * the tsfn when the env goes idle so the event loop can exit. A callback
		 * queued before release may still run; it must leave the closed tsfn alone.
		 */
		void finish(napi_env env);

		/**
		 * Module env-cleanup hook or descriptor close, with commitMutex held.
		 * Excludes dispatch while releasing the tsfn. Queued completions are
		 * still delivered before finalization (napi_tsfn_release, not abort).
		 */
		void release();
	};
	// Registry -> completion is the only nested lock order. Keep entries
	// reachable until release finishes: otherwise env cleanup could miss a
	// detached entry and let Node free its TSFN before the releasing thread.
	std::mutex commitMutex;
	std::unordered_map<napi_env, std::shared_ptr<CommitCompletion>> commitCompletions;
	// Set (under commitMutex) by finishClose()'s release pass. Blocks any
	// later registry lookup from re-creating a tsfn that would never be
	// released (which would pin that env's event loop forever); a commit
	// racing the close is rejected before dispatch. Cached completions use
	// their own terminal closed flag to reject without a registry lookup.
	bool commitCompletionsClosed = false;

	/**
	 * JS thread. Finds or creates this env's shared completion on first use,
	 * then registers the commit on that object. `completion` is the DBHandle's
	 * env/descriptor cache, reset on reopen; a warm cache skips the registry
	 * lock. Call before enqueuing the commit, on the env's own JS thread.
	 * Sets `closed` without registering when either the registry or cached
	 * completion has shut down — the caller must then reject the commit.
	 */
	napi_status registerCommitCompletion(
		napi_env env,
		napi_threadsafe_function_call_js callJs,
		bool& closed,
		std::shared_ptr<CommitCompletion>& completion
	);

	/**
	 * Module env-cleanup hook. Releases and forgets a dying env's completion
	 * tsfn so the commit thread stops marshalling into a torn-down env.
	 */
	void releaseCommitCompletionsByEnv(napi_env env);

	/**
	 * Bounded waits for this database's parked coordinated-retry commits.
	 * Never null; owned by shared_ptr so a LockTracker wake callback can hold
	 * a weak reference to it without referencing the descriptor (see
	 * `ParkTimeoutRegistry`). Drained and joined by `finishClose()`.
	 */
	const std::shared_ptr<ParkTimeoutRegistry> parkTimeouts =
		std::make_shared<ParkTimeoutRegistry>();

private:
	DBDescriptor(
		const std::string& path,
		const std::string& identityPath,
		const DBOptions& options,
		const rocksdb::ColumnFamilyOptions& cfOptions,
		std::shared_ptr<rocksdb::DB> db,
		rocksdb::WriteBufferManager* attachedWriteBufferManager,
		std::unordered_map<std::string, std::shared_ptr<ColumnFamilyDescriptor>>&& columns,
		std::shared_ptr<rocksdb::Statistics> statistics,
		uint32_t commitThreads
	);

public:
	static std::shared_ptr<DBDescriptor> open(
		const std::string& path, const std::string& identityPath, const DBOptions& options
	);
	~DBDescriptor();

	void close();
	bool isClosing() const { return this->closing.load(); }
	bool isClosed() const { return !this->db; }

	/**
	 * Atomically transitions the descriptor into the closing state. Returns
	 * true if this call performed the transition (the caller now owns the
	 * close and must run `finishClose()`), false if it was already closing.
	 *
	 * Lets `DBRegistry::CloseDB` publish the closing state while still holding
	 * `databasesMutex`, so a concurrent `OpenDB` (which inspects `isClosing()`
	 * under the same lock) waits instead of handing the descriptor to a new
	 * handle that would then be closed out from under it.
	 */
	bool beginClose() {
		if (this->closing.exchange(true)) {
			return false;
		}
		// The only site that arms compaction cancellation; see the
		// compactCancelRequested contract above before moving it.
		this->compactCancelRequested.store(true);
		return true;
	}

	/**
	 * Performs the actual close work (flush, close handles, release resources).
	 * Only valid after `beginClose()` returned true; `close()` is the all-in-one
	 * entry point that claims and then runs this.
	 */
	void finishClose(bool destroying = false);

	/**
	 * Closes every attached handle, transaction and iterator. For a descriptor
	 * released without `finishClose()` reaching its sweep (a quarantined close
	 * at process exit): an iterator left attached would otherwise reset its
	 * RocksDB iterator, and detach, against the destroyed database later.
	 */
	void closeRemainingClosables();

	/**
	 * Flushes a descriptor released without a successful close-time flush.
	 * Runs from the destructor; `DBRegistry::Teardown()` calls it first to learn
	 * whether it succeeded. Returns false only if a needed flush failed.
	 */
	bool finalFlush() noexcept;

	void closeClosables(std::unique_lock<std::mutex>& txnsLock);

	/**
	 * Only complete once `closing` is published: calls on a handle attached
	 * after this reads `closables` refuse instead of being waited for.
	 */
	void waitForHandleOperations();

	/**
	 * Whether a call admitted on this thread through one of this descriptor's
	 * closables is still running further down the stack. `pinned` receives every
	 * closable it locked; the caller releases it after its own locks, since one
	 * of them may be the last reference.
	 */
	bool hasOperationOnThisThread(std::vector<std::shared_ptr<Closable>>& pinned);

	void attach(std::shared_ptr<Closable> closable);
	void detach(std::shared_ptr<Closable> closable);
	void detach(Closable* closable);

	/**
	 * Gets a single statistic value.
	 *
	 * @example
	 * ```typescript
	 * const stat = db.getStat('rocksdb.block.cache.miss');
	 * ```
	 */
	napi_value getStat(napi_env env, const std::string& statName);

	/**
	 * Gets all statistics.
	 *
	 * @example
	 * ```typescript
	 * const stats = db.getStats();
	 * ```
	 */
	bool getStats(napi_env env, bool all, napi_value* result);

	void lockCall(
		napi_env env,
		std::string& key,
		napi_value callback,
		napi_deferred deferred,
		std::shared_ptr<DBHandle> owner
	);
	void lockEnqueueCallback(
		napi_env env,
		std::string& key,
		napi_value callback,
		std::shared_ptr<DBHandle> owner,
		bool skipEnqueueIfExists,
		napi_deferred deferred,
		bool* isNewLock,
		std::shared_ptr<LockHandle>* lockHandleOut = nullptr
	);
	bool lockExistsByKey(std::string& key);
	bool lockReleaseByKey(std::string& key);
	void lockReleaseByOwner(DBHandle* owner);

	/**
	 * Env-cleanup hook: release every queued unlock callback that a dying env
	 * registered, and complete its active calls. Never calls JS in the dying env.
	 */
	void releaseLockCallbacksByEnv(napi_env env);
	void onLockCallbackComplete(const std::string& key, const std::weak_ptr<LockHandle>& lockHandle);
	// Requires locksMutex. Handoff uses only state allocated during enqueue.
	void dispatchNextLockCallback(const std::string& key, const std::shared_ptr<LockHandle>& lockHandle);

	void transactionAdd(std::shared_ptr<TransactionHandle> txnHandle);
	std::shared_ptr<TransactionHandle> transactionGet(uint64_t id);
	void transactionRemoveLocked(const std::shared_ptr<TransactionHandle>& txnHandle);
	uint64_t transactionGetNextId();

	/**
	 * Closes every registered transaction created on `env` (`ownerEnv`), from
	 * that env's module cleanup hook. A pending transaction leaves the registry
	 * only when it is closed, so a worker env that dies with one still open
	 * would leak the TransactionHandle — holding a live RocksDB
	 * transaction/snapshot — into this process-global descriptor, and the last
	 * env's Shutdown would later walk it with a dangling env
	 * (HarperFast/rocksdb-js#741).
	 *
	 * Deliberately env-scoped, NOT part of DBHandle::close(): a user-called
	 * db.close() runs with live microtasks — db.transaction() awaits its
	 * callback, so a legitimate commit can be one microtask behind the close
	 * and must still run (reaping there rejects it with "Database not open"
	 * and, on Deno, strands the caller). At env teardown no such continuation
	 * can exist.
	 */
	void closeTransactionsByEnv(napi_env env);

	void collectTransactions(std::vector<std::shared_ptr<TransactionHandle>>& transactions);

	/**
	 * Releases the `logRefs` napi_refs of every attached DBHandle created by
	 * `env`, from that env's module cleanup hook. A worker env that exits
	 * without calling `db.close()` leaves its DBHandle attached in
	 * `closables`, its `ownerThreadId` never reused while the env itself is
	 * still alive -- but the OS may recycle that `std::thread::id` once the
	 * env's own thread exits, so `DBHandle::close()`'s owner-thread check
	 * could later misfire on a foreign thread and call `napi_delete_reference`
	 * against this torn-down env (AGENTS.md invariant 18). Running this here,
	 * while the env is still valid, empties `logRefs` before that identity
	 * check can ever be evaluated against a stale id.
	 */
	void releaseLogRefsByEnv(napi_env env);

	/**
	 * Logical drop (invariant 24). Under `columnsMutex`, and only if `column`
	 * is still the generation registered under its name, removes it from
	 * `columns` (so a later open-by-name creates a fresh family), marks it
	 * retired, and records it in `retiring`. Runs the physical drop right
	 * away when no commit holds a claim, otherwise the last releasing commit
	 * runs it. A generation already retired by another handle retries its
	 * physical drop and reports the outcome; a stale handle to a generation a
	 * recreated family has replaced is a no-op.
	 *
	 * @param retiredNow Set when this call performed the logical retirement
	 * (the caller owns the one-time side effects, e.g. the VT sweep).
	 * @returns The status of a physical drop attempted by this call, or OK
	 * when the drop was deferred or nothing was done. Read-only databases
	 * return NotSupported before any mutation.
	 */
	rocksdb::Status retireColumnFamily(const std::shared_ptr<ColumnFamilyDescriptor>& column, bool& retiredNow);

	/**
	 * Physical drop of a retired generation, from whichever thread found the
	 * last claim released (a commit lane, a `commitSync` caller, the retiring
	 * JS thread, or `finishClose`). Never called under `columnsMutex`. Exactly
	 * one caller runs `DropColumnFamily` per attempt (`claimReclaim`), and only
	 * while no commit holds a claim and the database is not closing; success
	 * or RocksDB's own "already dropped" erases the `retiring` entry, any
	 * other status leaves it there for the next retry point and reports
	 * through `log.warn`.
	 * Cannot throw: it runs from commit completions and destructors.
	 * `attempted` reports whether this call ran the drop (false when another
	 * thread holds the claim, a commit is admitted, or the database is
	 * closing), which is what a caller that must report or wait keys off;
	 * `duringClose` is `finishClose`'s own retry, which runs after the closing
	 * flag is set and every commit lane is drained.
	 */
	rocksdb::Status reclaimColumnFamily(
		const std::shared_ptr<ColumnFamilyDescriptor>& column,
		bool* attempted = nullptr,
		bool duringClose = false
	) noexcept;

	/**
	 * Releases one commit claim and reclaims when it was the last on a
	 * retired generation.
	 */
	void releaseCommitClaim(const std::shared_ptr<ColumnFamilyDescriptor>& column) noexcept;

	/**
	 * Attempts the physical drop of every retiring generation. One still held
	 * by a commit, or already being dropped by another thread, is a no-op
	 * inside `reclaimColumnFamily`. `duringClose` is `finishClose()`'s pass,
	 * where the drained lanes can no longer release a claim themselves.
	 */
	void retryPendingReclaims(bool duringClose = false) noexcept;

	/**
	 * Number of retired generations whose physical drop has not completed
	 * (`columnFamily.pendingReclaims`).
	 */
	size_t pendingReclaimCount();

	/**
	 * Looks up a retiring generation by name (the name is free in `columns`
	 * while it is here). Returned by value so a caller can release
	 * `columnsMutex` before acting on it. Caller holds `columnsMutex`.
	 */
	std::shared_ptr<ColumnFamilyDescriptor> findRetiringLocked(const std::string& columnName);

	/**
	 * Creates a new user shared buffer or returns an existing one.
	 *
	 * @param env The environment of the current callback.
	 * @param key The key of the user shared buffer.
	 * @param defaultBuffer The default buffer to use if the user shared buffer does
	 * not exist.
	 * @param listener An optional listener (from addListener) to remove when the
	 * user shared buffer is garbage collected.
	 */
	napi_value getUserSharedBuffer(
		napi_env env,
		std::string& key,
		std::shared_ptr<DBHandle> dbHandle,
		napi_value defaultBuffer,
		std::shared_ptr<ListenerCallback> listener = nullptr
	);

	std::shared_ptr<ListenerCallback> addListener(napi_env env, std::string& key, napi_value callback, std::weak_ptr<DBHandle> owner);
	bool notify(std::string key, ListenerData* data);
	napi_value listeners(napi_env env, std::string& key);
	napi_value removeListener(napi_env env, std::string& key, napi_value callback);
	void removeListener(const std::string& key, const std::shared_ptr<ListenerCallback>& target);
	void removeListenersByOwner(DBHandle* owner);
	void removeListenersByEnv(napi_env env);

	napi_value listTransactionLogStores(napi_env env);
	std::vector<TransactionLogStoreRegistry::PurgedLogFile> purgeTransactionLogs(const TransactionLogStoreRegistry::PurgeOptions& options);
	std::shared_ptr<TransactionLogStore> resolveTransactionLogStore(const std::string& name);
	/**
	 * Flushes every column family's memtable. `allowWriteStall = false` (the RocksDB default)
	 * makes this WAIT, unbounded, on the calling thread — see the `FlushOptions` JSDoc in
	 * `src/load-binding.ts` and AGENTS invariant 16.
	 */
	rocksdb::Status flush(bool allowWriteStall = false);
	void parkFlushForDropLatch(const std::vector<std::shared_ptr<ColumnFamilyDescriptor>>& pinnedColumns, int boundMs);

	/**
	 * After a close-time flush covering every write up to `sequence`, syncs each transaction-log
	 * store's segments and records its flushed position, as the flush listeners would. Close
	 * cannot rely on them: see "Close does not wait for compaction" in this directory's DESIGN.md.
	 */
	void recordFlushedLogPosition(rocksdb::SequenceNumber sequence);

	/**
	 * `flush()` for a caller's `flush()`/`flushSync()`: also records the flushed log position, which
	 * a flush with nothing to write reports through no listener. A no-op on a read-only database.
	 * Never throws. See transaction_log/DESIGN.md, "An explicit flush reports its position".
	 */
	rocksdb::Status flushAndRecord(bool allowWriteStall = false);

	/** `DB::SyncWAL` on the calling thread: WAL-backed writes only, no memtable flush. */
	rocksdb::Status syncWal();

	/**
	 * Advances a secondary instance to the primary's current state by tailing
	 * and replaying its MANIFEST and WAL. Serialized on `catchUpMutex`; returns
	 * NotSupported (RocksDB's own status) on a non-secondary database. Reads
	 * through existing handles remain safe concurrently — RocksDB installs the
	 * new version under its own superversion machinery.
	 */
	rocksdb::Status catchUpWithPrimary();

	/**
	 * Compacts a range of keys in the specified column family. This method is
	 * thread-safe and uses a mutex to prevent concurrent compaction operations.
	 *
	 * @param column The column family to compact.
	 * @param start The start key of the range (nullptr for beginning).
	 * @param end The end key of the range (nullptr for end).
	 * @returns The status of the compaction operation.
	 */
	rocksdb::Status compactRange(
		rocksdb::ColumnFamilyHandle* column,
		const rocksdb::Slice* start,
		const rocksdb::Slice* end,
		bool bottommost = false,
		// The token RocksDB polls to abandon this compaction. Which one to pass
		// is decided by the drain that awaits the caller, not by this class:
		// `&DBDescriptor::compactCancelRequested` for a synchronous caller
		// holding an OperationGuard, `&DBHandle::compactCancelRequested` for one
		// running as admitted async work. See DBHandle::compactCancelRequested.
		// Close-initiated compaction passes nullptr and opts out: nothing
		// external is waiting on it.
		std::atomic<bool>* canceled = nullptr,
		// Whether a family with compaction-filter rules also has its bottommost
		// level rewritten, which is what removes records already settled there.
		bool sweepFiltered = false
	);
};

/**
 * Pins a descriptor operation across cross-environment teardown. Callers must
 * check `isClosing()` after construction and before touching native DB state.
 */
struct OperationGuard final {
	std::shared_ptr<DBDescriptor> descriptor;

	explicit OperationGuard(std::shared_ptr<DBDescriptor> desc) : descriptor(std::move(desc)) {
		if (descriptor) {
			++descriptor->operationsInFlight;
		}
	}

	~OperationGuard() {
		if (descriptor && --descriptor->operationsInFlight == 0 && descriptor->isClosing()) {
			descriptor->operationsInFlight.notify_all();
		}
	}

	OperationGuard(const OperationGuard&) = delete;
	OperationGuard& operator=(const OperationGuard&) = delete;
	OperationGuard(OperationGuard&&) = delete;
	OperationGuard& operator=(OperationGuard&&) = delete;
};

/**
 * State to pass into `napi_call_threadsafe_function()` for a lock callback.
 */
struct LockCallbackCompletionData final {
	LockCallbackCompletionData(
		const std::string& k,
		std::weak_ptr<DBDescriptor> d,
		std::weak_ptr<LockHandle> l,
		napi_deferred def,
		napi_env e
	) : key(k), lockHandle(l), descriptor(d), deferred(def), env(e) {}

	/**
	 * The key of the lock.
	 */
	std::string key;

	/**
	 * The lock this callback was dispatched for. An `unlock()` or owner close
	 * can erase it while the callback runs and a new lock take the same key;
	 * completion must not touch that one.
	 */
	std::weak_ptr<LockHandle> lockHandle;

	/**
	 * The descriptor of the database.
	 */
	std::weak_ptr<DBDescriptor> descriptor;

	/**
	 * Optional deferred promise to resolve when the lock is released (for withLock).
	 */
	napi_deferred deferred;
	napi_env env;

	/**
	 * Flag indicating resolve/reject callback has been called and prevent
	 * the callback from being called again.
	 */
	std::atomic<bool> completed{ false };
};

/**
 * Holds a threadsafe callback and its associated deferred promise (if any).
 */
struct LockCallback final {
	LockCallback(napi_threadsafe_function callback, napi_env env, std::shared_ptr<LockCallbackCompletionData> completion) : callback(callback), completion(std::move(completion)), env(env) {}

	napi_threadsafe_function callback;
	std::shared_ptr<LockCallbackCompletionData> completion;

	/**
	 * The env that queued this callback. A worker's env can be torn down while
	 * its callback still waits on a lock another env holds; `releaseLockCallbacksByEnv`
	 * drops it then, because calling the tsfn after Node freed it aborts the process.
	 */
	napi_env env;
};

/**
 * Tracks a queue of callbacks for a lock, the lock owner, and whether a
 * callback is currently running to prevent multiple callbacks from being
 * executed at the same time.
 */
struct LockHandle final {
	LockHandle(std::weak_ptr<DBHandle> owner, napi_env env) : owner(owner), env(env) {}

	~LockHandle() {
		while (!threadsafeCallbacks.empty()) {
			LockCallback lockCallback = threadsafeCallbacks.front();
			threadsafeCallbacks.pop();
			NAPI_STATUS_THROWS_VOID(::napi_release_threadsafe_function(lockCallback.callback, napi_tsfn_release));
		}
	}

	/**
	 * A queue of threadsafe callbacks to fire in sequence.
	 */
	std::queue<LockCallback> threadsafeCallbacks;

	// Retained until completion so env teardown can find an async call.
	std::shared_ptr<LockCallbackCompletionData> activeCall;

	/**
	 * The owner of the lock. Used to release any locks owned by a database
	 * instance that is being closed.
	 */
	std::weak_ptr<DBHandle> owner;

	/**
	 * Flag indicating whether the current callback is running. It's used when
	 * a new callback is enqueued to determine if we should call the callback
	 * immediately (false) or add it to the queue (true).
	 */
	std::atomic<bool> isRunning = false;

	/**
	 * The environment of the current callback.
	 */
	napi_env env;
};

/**
 * Contains the buffer and buffer size for a user shared buffer.
 */
struct UserSharedBufferData final {
	/**
	 * The data of the user shared buffer.
	 */
	char* data;

	/**
	 * The size of the user shared buffer.
	 */
	size_t size;

	UserSharedBufferData(void* sourceData, size_t size) : size(size) {
		this->data = new char[size];
		::memcpy(this->data, sourceData, size);
	}

	~UserSharedBufferData() {
		delete[] this->data;
	}

	// delete copy constructor and copy assignment to prevent accidental copying
	UserSharedBufferData(const UserSharedBufferData&) = delete;
	UserSharedBufferData& operator=(const UserSharedBufferData&) = delete;
};

/**
 * Finalize data for user shared buffer ArrayBuffers, run when the ArrayBuffer
 * is garbage collected.
 *
 * Holds a strong reference to the underlying `UserSharedBufferData` so the
 * backing storage outlives any ColumnFamilyDescriptor / DBDescriptor teardown
 * until JS releases every retained ArrayBuffer for the key. The map entry is
 * never evicted while the column family is open. The weak `DBHandle` is used
 * to remove the listener when the handle is still alive.
 *
 * The listener is held as a `weak_ptr` (not the raw `napi_ref`): the ref's
 * ownership belongs to the listener's threadsafe function, which deletes it
 * once the listener is torn down. A `weak_ptr` lets the finalizer remove the
 * listener by identity only while it is still live, without ever dereferencing
 * a ref it does not own (HarperFast/rocksdb-js#790).
 */
struct UserSharedBufferFinalizeData final {
	std::string key;
	std::weak_ptr<DBHandle> dbHandle;
	std::shared_ptr<UserSharedBufferData> sharedData;
	std::weak_ptr<ListenerCallback> listener;

	UserSharedBufferFinalizeData(
		const std::string& k,
		std::weak_ptr<DBHandle> d,
		std::shared_ptr<UserSharedBufferData> data,
		std::weak_ptr<ListenerCallback> listener = {}
	) : key(k), dbHandle(d), sharedData(std::move(data)), listener(std::move(listener)) {}
};

/** Writers plus one reference for the family; see core/DESIGN.md, participation. */
class NonVerifyingWriterCount final {
	std::atomic<uint32_t> references{ 1 };

public:
	NonVerifyingWriterCount() = default;
	NonVerifyingWriterCount(const NonVerifyingWriterCount&) = delete;
	NonVerifyingWriterCount& operator=(const NonVerifyingWriterCount&) = delete;

	/** Valid only through the owning family, which holds one reference. */
	uint32_t writers() const {
		return this->references.load() - 1;
	}

	void acquire() {
		this->references.fetch_add(1);
	}

	void release() noexcept {
		if (this->references.fetch_sub(1) == 1) {
			delete this;
		}
	}
};

/**
 * Contains the column family handle and map of user shared buffers.
 */
struct ColumnFamilyDescriptor final {
	/**
	 * The column family handle.
	 */
	std::shared_ptr<rocksdb::ColumnFamilyHandle> column;

	/**
	 * The column family name, copied at creation. `column->GetName()` is not
	 * used after retirement so no path depends on a dropped handle for its
	 * own identity.
	 */
	const std::string name;

	/**
	 * The default family is cleared, never dropped, so transactions do not
	 * track it.
	 */
	const bool droppable;

	/**
	 * Retire/admit/reclaim state for this generation (invariant 24). Commits
	 * claim it through `ColumnFamilyCommitClaim`; `Database::Drop`/`DropSync`
	 * retire it through `DBDescriptor::retireColumnFamily`.
	 */
	ColumnFamilyLifetime lifetime;

	/**
	 * `clear()`s deleting this family's files: the low bits count the ones
	 * running (`CLEAR_EPOCH_RUNNING`), the high bits the ones finished. A
	 * deletion of files is invisible to an iterator that already pinned them,
	 * so a pooled transaction iterator is reused only while this still equals
	 * the value read before it was built, with no clear running then. The
	 * running count is published before the delete installs its version: a
	 * reader that has seen the deletion must not then reuse an older iterator.
	 * A count rather than a parity bit, so two overlapping clears never read
	 * as none.
	 */
	std::atomic<uint64_t> clearEpoch{ 0 };
	static constexpr uint64_t CLEAR_EPOCH_FINISHED = uint64_t{ 1 } << 32;
	static constexpr uint64_t CLEAR_EPOCH_RUNNING = CLEAR_EPOCH_FINISHED - 1;

	/**
	 * Map of user shared buffers by key.
	 */
	std::unordered_map<std::string, std::shared_ptr<UserSharedBufferData>> userSharedBuffers;

	/**
	 * Mutex to protect the user shared buffers map. RegistryStatus reaches it in
	 * DBRegistry::databasesMutex -> DBDescriptor::columnsMutex ->
	 * userSharedBuffersMutex order; no holder acquires either parent mutex.
	 */
	std::mutex userSharedBuffersMutex;

	/**
	 * The column family's *effective* `max_write_buffer_size_to_maintain`, read
	 * from RocksDB at creation. Effective, not requested: `TransactionDB::Open`
	 * rewrites a requested `0` into a derived (large) value, so the requested one
	 * hides the very condition the stall report exists to expose
	 * (HarperFast/rocksdb-js#821).
	 */
	const int64_t maxWriteBufferSizeToMaintain;

	// Forces a persist retry after SetOptions changes memory but not OPTIONS.
	std::atomic<bool> compressionPersistDirty{ false };

	// Makes the next writable open of this family save its blob settings to OPTIONS
	// even if they are already live. Guarded by `databasesMutex`.
	bool blobOptionsPersistDirty = false;

	/**
	 * Verification-table participation (AGENTS invariant 39). Sticky: slots
	 * outlive the handles that seeded them. Only an explicit
	 * `verificationTable: false` open clears it, and only once
	 * `verifyingHandles` is 0. Guarded by `databasesMutex`.
	 */
	bool verificationTable = false;

	std::atomic<uint32_t> verifyingHandles{ 0 };

	std::atomic<uint32_t> nonVerifyingHandles{ 0 };

	NonVerifyingWriterCount* const nonVerifyingWriters = new NonVerifyingWriterCount();

	/**
	 * Set once a non-participating handle detaches; such a handle may have
	 * seeded a slot its own writes left stale, so an opt-in settles them.
	 */
	std::atomic<bool> nonVerifyingHandleDetached{ false };

	ColumnFamilyDescriptor(
		std::shared_ptr<rocksdb::ColumnFamilyHandle> column,
		std::string name,
		int64_t maxWriteBufferSizeToMaintain
	) : column(column), name(std::move(name)), droppable(this->name != rocksdb::kDefaultColumnFamilyName),
		maxWriteBufferSizeToMaintain(maxWriteBufferSizeToMaintain) {}

	~ColumnFamilyDescriptor() {
		DEBUG_LOG("%p ColumnFamilyDescriptor::~ColumnFamilyDescriptor destroying column family descriptor\n", this);
		this->nonVerifyingWriters->release();
	}
};

} // namespace rocksdb_js

#endif
