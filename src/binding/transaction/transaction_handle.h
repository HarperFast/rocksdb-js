#ifndef __TRANSACTION_HANDLE_H__
#define __TRANSACTION_HANDLE_H__

#include <array>
#include <chrono>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>
#include "database/db_handle.h"
#include "iterator/db_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/utilities/optimistic_transaction_db.h"
#include "transaction_log/transaction_log_entry.h"
#include "core/platform.h"
#include "napi/helpers.h"
#include "napi/async.h"
#include "core/inline_vector.h"
#include "core/transaction_state.h"
#include "core/verification_table.h"

namespace rocksdb_js {

struct DBDescriptor;
struct DBHandle;
class NonVerifyingWriterCount;
struct DBIteratorHandle;
struct DBIteratorOptions;
struct MultiGetBatch;
struct TransactionLogStore;
struct TransactionHandle;
template <typename T>
struct AsyncGetState;
struct AsyncTransactionMultiGetState;
using AsyncTransactionGetState = AsyncGetState<std::shared_ptr<TransactionHandle>>;

/**
 * One column-family generation a transaction has staged a write to. Weak,
 * never strong: a transaction can outlive the database (an aborted handle JS
 * still references after `close()`), and a strong reference here would
 * destroy the RocksDB column-family handle after the database it belongs to.
 * The commit locks it for the duration of its claim; a lock that fails means
 * the generation was dropped and reclaimed, which refuses the commit exactly
 * like a retired one. `raw` is only compared, never dereferenced.
 */
struct TouchedColumnFamily final {
	std::weak_ptr<ColumnFamilyDescriptor> descriptor;
	ColumnFamilyDescriptor* raw = nullptr;
};

/**
 * The distinct droppable generations a transaction's write batch names (its
 * own family or a `dbHandleOverride` family). The most recently touched
 * family is compared first, so a transaction writing many records to one
 * family pays one pointer compare per write.
 */
struct ColumnFamilySet final {
	InlineVector<TouchedColumnFamily, 2> entries;
	ColumnFamilyDescriptor* last = nullptr;

	bool contains(ColumnFamilyDescriptor* column) {
		if (column == this->last) {
			return this->last != nullptr;
		}
		bool found = false;
		this->entries.forEach([&](const TouchedColumnFamily& entry) {
			if (entry.raw == column) found = true;
		});
		if (found) {
			this->last = column;
		}
		return found;
	}

	void add(const std::shared_ptr<ColumnFamilyDescriptor>& column);
	void removeLast(ColumnFamilyDescriptor* column);

	template <typename Fn>
	void forEach(Fn&& fn) const {
		this->entries.forEach(std::forward<Fn>(fn));
	}

	void clear() {
		this->entries.clear();
		this->last = nullptr;
	}

	size_t size() const {
		return this->entries.size();
	}
};

struct NonVerifyingWriterSet final {
	InlineVector<NonVerifyingWriterCount*, 4> counters;
	NonVerifyingWriterCount* last = nullptr;

	bool contains(NonVerifyingWriterCount* counter);
	void add(NonVerifyingWriterCount* counter);
	void removeLast(NonVerifyingWriterCount* counter) noexcept;
	void release() noexcept;
};

/**
 * A handle to a RocksDB transaction. This is used to keep the transaction
 * alive until the transaction is committed or aborted.
 *
 * It also has a reference to the database handle so that the transaction knows
 * which column family to use.
 *
 * This handle contains `get()`, `put()`, and `remove()` methods which are
 * shared between the `Database` and `Transaction` classes.
 *
 * Each instance of this class is bound to a JavaScript `Transaction` instance,
 * but descriptor teardown can close it from another environment. State used by
 * those cross-thread teardown paths must be synchronized explicitly.
 */
struct TransactionHandle final : Closable, AsyncWorkHandle, std::enable_shared_from_this<TransactionHandle> {
	/**
	 * The database handle.
	 */
	std::shared_ptr<DBHandle> dbHandle;

	/**
	 * The database this transaction is registered in. Set at construction and
	 * never reset, so it can be read from any thread; `dbHandle->descriptor` is
	 * reset when the owner closes its handle. Locking it pins the descriptor, so
	 * a caller must retry `DBRegistry::PurgeIfUnreferenced` after releasing it.
	 */
	const std::weak_ptr<DBDescriptor> owningDescriptor;

	/**
	 * Compares control blocks, which `owningDescriptor` keeps alive, without touching a count.
	 */
	bool isOwningDescriptor(const std::shared_ptr<DBDescriptor>& descriptor) const {
		return descriptor && !this->owningDescriptor.owner_before(descriptor) &&
			!descriptor.owner_before(this->owningDescriptor);
	}

	/**
	 * How close() leaves the registry: unlike `owningDescriptor`, it never pins
	 * the descriptor.
	 */
	const std::shared_ptr<TransactionRegistryLink> registryLink;

	/**
	 * The environment that created this transaction. A RocksDB transaction is
	 * not thread-safe, so every by-id lookup rejects any other environment
	 * (`lookupOwnedTransaction`). Immutable, unlike `dbHandle`, which close()
	 * resets from whichever thread runs it.
	 */
	const napi_env ownerEnv;

	/**
	 * The handle's `disableWAL` at construction. A retry resets the transaction on a commit
	 * thread, where reading the handle's would race a reopen.
	 */
	const bool disableWAL;

	/**
	 * Whether to disable snapshots.
	 */
	bool disableSnapshot;

	/**
	 * When true, IsBusy at commit time is signalled back to JS as RETRY_NOW
	 * (a non-error resolution) instead of a rejection. The native layer may
	 * park on a VT slot before signalling, eliminating the JS-side backoff
	 * delay in the common case where the conflicting transaction has already
	 * committed.
	 */
	bool coordinatedRetry;

	/**
	 * Set by Transaction::AbandonWrites and by both sides of a dropped-family
	 * refusal (staging, commit admission): the VT write intents were released
	 * early, so this handle must never commit or write again — reads remain
	 * valid until it is aborted.
	 *
	 * Written from the commit lane as well as from JS threads, so the access is
	 * atomic. Relaxed because the flag publishes nothing: readers only branch on
	 * it, and each store precedes the releaseIntent() it pairs with, so no
	 * stronger ordering could publish that cleanup. The owning env sees the
	 * lane's store through the commit-completion hand-off. Keep every store ahead
	 * of the cleanup: the flag has to be set even when that cleanup fails.
	 *
	 * Only this field and `state` are atomic, and neither orders writes against
	 * the lane: a write from the owning env while a commit is in flight passes
	 * only the relaxed `state` gate. No other env can stage into `txn`: every
	 * by-id lookup rejects it (`ownerEnv`).
	 */
	std::atomic<bool> writesAbandoned{ false };
	static_assert(std::atomic<bool>::is_always_lock_free);

	/**
	 * The transaction id assigned by the database descriptor.
	 */
	uint64_t id;

	/**
	 * Whether a snapshot has been set.
	 */
	bool snapshotSet;

	/**
	 * The start timestamp of the transaction.
	 */
	double startTimestamp;

	/**
	 * Construction time. Separate from startTimestamp, which JS can overwrite via setTimestamp();
	 * this is the clock registryStatus() ages a handle against.
	 */
	std::chrono::steady_clock::time_point createdAt;

	/**
	 * The state of the transaction.
	 */
	TransactionStateCell state;

	/**
	 * The RocksDB transaction.
	 */
	rocksdb::Transaction* txn;

	/**
	 * One-shot close gate: set to true by the first close() caller, which then
	 * runs the whole close. A later close() waits for it to finish (`closeProgress`).
	 *
	 * Without this, DBDescriptor::close() (on env M's JS thread) and the async
	 * commit's complete callback (on env W's JS thread) can both pass the
	 * `!this->txn` check before either executes `delete this->txn`, causing a
	 * double-free through ~OptimisticTransaction → ~PointLockTracker
	 * (HarperFast/harper#1370, close-vs-commit variant).
	 */
	std::atomic<bool> closed{ false };

	enum CloseProgress : uint32_t {
		CloseRunning = 0,
		CloseAwaited,
		CloseFinished
	};

	std::atomic<uint32_t> closeProgress{ CloseRunning };

	/**
	 * Set when the JS `NativeTransaction` wrapper is garbage collected: no JS code can reach this
	 * handle again, so the only possible remaining owner is an in-flight commit.
	 */
	std::atomic<bool> wrapperCollected{ false };

	/**
	 * An abort left the close to its in-flight reads' completions. Owning JS thread only.
	 */
	bool abortDeferred = false;

	/**
	 * Transaction-backed iterators whose RocksDB iterator still depends on txn.
	 * Orphan cleanup waits for the count to reach zero. The weak map lets an
	 * explicit commit/abort close those iterators before RocksDB mutates or
	 * destroys txn without creating an ownership cycle.
	 */
	std::atomic<uint32_t> activeIteratorCount{ 0 };
	std::mutex iteratorsMutex;
	std::unordered_map<DBIteratorHandle*, std::weak_ptr<DBIteratorHandle>> activeIterators;

	/**
	 * Idle pooled iterators, reused by the next matching `getRange` instead of
	 * building a RocksDB iterator per call. Inline so returning one to the pool
	 * cannot allocate. Guarded by `iteratorsMutex`; each entry is also in
	 * `activeIterators`, so `closeIterators()` closes it, then empties the slots,
	 * which breaks the handle -> transaction reference cycle.
	 */
	static constexpr std::size_t kIdleIteratorCapacity = 4;
	std::array<std::shared_ptr<DBIteratorHandle>, kIdleIteratorCapacity> idleIterators;

	/**
	 * Bumped by `closeIdleIterators()`. A handle busy across a trim is closed on
	 * release instead of pooled, or it would stay idle until the transaction
	 * ends. Guarded by `iteratorsMutex`.
	 */
	uint64_t trimGeneration = 0;

	/**
	 * Bumped by every `closeIterators()`. A JS iterator that finished and gave
	 * its handle back to the pool keeps reporting done while this is unchanged,
	 * and "not initialized" afterwards, as a closed iterator always has.
	 */
	std::atomic<uint64_t> iteratorEpoch{ 0 };

	/**
	 * A batch of log entries to write to the transaction log. It can only be
	 * set once via `addLogEntry()`.
	 */
	std::unique_ptr<TransactionLogEntryBatch> logEntryBatch;

	/**
	 * Families this transaction's write batch names (invariant 24). Recorded
	 * on the first `putSync`/`removeSync` per family; a write to a retired
	 * family is refused. Holds no claim: the commit claims each of these at
	 * admission. Cleared by `resetTransaction()` (the retry restages) and
	 * `close()`.
	 */
	ColumnFamilySet touchedColumnFamilies;

	/**
	 * Held until the RocksDB transaction is deleted or its writes are abandoned; a failed first stage
	 * returns its count (core/DESIGN.md, participation).
	 */
	NonVerifyingWriterSet nonVerifyingWriters;

	/**
	 * VT slots locked by this transaction. Parallel to heldTrackers.
	 * Populated by lockVTSlot() at putSync/removeSync time (main JS thread);
	 * cleared by releaseIntent() from the execute thread or close().
	 */
	std::vector<std::atomic<uint64_t>*> lockedVTSlots;

	/**
	 * LockTracker pointers held by this transaction — one per entry in
	 * lockedVTSlots. Each tracker owns one ref; decremented in releaseIntent().
	 */
	std::vector<LockTracker*> heldTrackers;

	/**
	 * A weak reference to the transaction log store this transaction is bound to.
	 * Once set, a transaction can only add entries to this specific log store.
	 */
	std::weak_ptr<TransactionLogStore> boundLogStore;

	/**
	 * This transaction's committed-watermark key in the uncommitted set, released when the transaction
	 * commits or aborts. It orders the batch but is not its address: it is taken before the segment is
	 * chosen, so it can name a new segment's header or the previous segment's end; `writeBatch()`
	 * can report the batch's real first-entry address.
	 */
	LogPosition committedPosition;

	/** Where the logged batch's first entry landed, and the batch's timestamp: what an abort marker names. */
	LogPosition batchAddress;
	double batchTimestamp = 0;

	/**
	 * Whether `transactionLogAbortMarkers` was on for the attempt that logged the batch: if so, ending
	 * this handle without a commit marks the batch aborted (DESIGN.md, "Abort markers").
	 */
	bool cancelOnAbort = false;

	// Released: the position was released without a marker (markers off, or the batch has no
	// recorded first entry). Resolved: marked and synced.
	enum class Cancellation : uint8_t {
		None,
		Released,
		Resolved,
		Failed
	};
	/** Outcome of marking the logged batch aborted. Set by close(), which may run on another thread. */
	std::atomic<Cancellation> cancellation = Cancellation::None;

	/**
	 * Logical age for write-intent precedence: the constructor's startTimestamp, kept when JS changes
	 * startTimestamp and across retries. getMonotonicTimestamp() never returns a value twice in a
	 * process; precedence still breaks a tie on the handle address.
	 */
	double age;

	/** `transactionLogAbortMarkers`, read when the attempt began. */
	bool abortMarkers = false;

	/**
	 * Whether this attempt's write intents carry `age`, and so can be refused behind an older one:
	 * `transactionLogWriteIntents` with abort markers on, read when the attempt began.
	 */
	bool agedIntents = false;

	/**
	 * A slot whose write intent an older live transaction held when this attempt joined it. Such an
	 * attempt is refused before it writes its batch, or before Commit() once logged, and parks on the
	 * slot. Null when none; cleared with the intents.
	 */
	std::atomic<uint64_t>* intentConflictSlot = nullptr;

	enum ConflictKind : uint8_t {
		ConflictNone = 0,
		ConflictIntentBeforeLog = 1,
		ConflictIntentAfterLog = 2,
		ConflictAtCommit = 3,
		ConflictCheckBeforeLog = 4,
	};
	/** Why the most recent attempt was refused or retried. */
	ConflictKind lastConflictKind = ConflictNone;

	uint32_t retries = 0;

	/** Epoch milliseconds past which a park resolves; 0 for the default bound only. */
	double parkDeadline = 0;

	/**
	 * When the logged batch first met a conflict, so the time it then holds the committed-read
	 * watermark back is added to the store's `watermarkPinnedUs` once it commits or ends.
	 */
	std::chrono::steady_clock::time_point pinnedSince{};

	/** Starts the pinned-time clock for a logged batch's first conflict. */
	void notePinnedConflict() {
		if (this->committedPosition.logSequenceNumber > 0 && this->pinnedSince.time_since_epoch().count() == 0) {
			this->pinnedSince = std::chrono::steady_clock::now();
		}
	}

	/** Adds the pinned time, if any, to `store`. */
	void recordPinnedTime(TransactionLogStore& store);

	TransactionHandle(napi_env env, std::shared_ptr<DBHandle> dbHandle, bool disableSnapshot = false);
	~TransactionHandle();

	void resetTransaction(DBDescriptor* descriptor);

	/**
	 * Attempts to install a LockTracker in the VT slot for (db, cf, key),
	 * tagging it as "write in flight". Called at putSync/removeSync time
	 * (main JS thread) so the slot is invalidated as soon as the key enters
	 * the transaction's write buffer — not deferred to commit time.
	 *
	 * Only acts when dbHandle->enableVerificationTable is true and the VT
	 * has been materialized. Skips slots already locked by any transaction.
	 * On successful CAS, appends to lockedVTSlots / heldTrackers.
	 */
	void lockVTSlot(const std::shared_ptr<DBHandle>& dbHandle, const rocksdb::Slice& key);

	/**
	 * Releases all VT slots locked by this transaction. CASes each slot back
	 * to 0 and frees the associated LockTracker. Clears lockedVTSlots and
	 * heldTrackers.
	 *
	 * Called from the libuv execute thread after txn->Commit() (success or
	 * IsBusy), and from close() to clean up orphaned locks.
	 */
	void releaseIntent();

	/**
	 * The caller must exclude close() and resetTransaction() on this handle:
	 * an admitted TransactionOperation, a descriptor operation `finishClose()`
	 * drains before its sweep, or the commit's registered async work.
	 */
	void abandonStagedWrites();

	/**
	 * Abandoned staged writes stay readable but no intent covers them, so this
	 * transaction's reads must neither answer FRESH nor publish a version.
	 */
	bool readsBypassVerificationTable() const {
		return this->writesAbandoned.load(std::memory_order_relaxed);
	}

	void addLogEntry(std::unique_ptr<TransactionLogEntry> entry);

	/**
	 * Releases the transaction. The handle stays registered until the RocksDB
	 * transaction is deleted, and a call that loses the gate returns only once the
	 * winner has finished, so `finishClose()`'s sweep finds an in-flight close and
	 * its own close() waits for it. See src/binding/transaction/DESIGN.md, "Close
	 * ownership".
	 */
	void close() override;

	/**
	 * Called from the `NativeTransaction` napi finalizer. The registry holds a strong reference
	 * (transactionAdd), so without this a dropped handle pins its read snapshot — and every
	 * obsolete version behind it — until the process exits.
	 */
	void onWrapperCollected();

	/**
	 * Builds a transaction-backed iterator and registers it while the
	 * transaction is still pending. The handle is marked registered only after
	 * the insert, so a failed insert unwinds without re-entering
	 * `iteratorsMutex` from its destructor. `unregisterIterator` releases the
	 * dependency (the final release retries a deferred orphan close);
	 * `closeIterators` closes every registered handle before `txn` is consumed,
	 * reset, or deleted.
	 */
	std::shared_ptr<DBIteratorHandle> createIterator(
		DBIteratorOptions& options,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);
	/**
	 * Like `releaseIterator`, the caller acts on `checkOrphan` and `countUnderflow`
	 * only after dropping the iterator's `iteratorMutex`.
	 */
	void unregisterIterator(DBIteratorHandle* iterator, bool& checkOrphan, bool& countUnderflow);
	static void reportIteratorCountUnderflow() noexcept;
	void closeIterators();

	/**
	 * Like `createIterator`, but when the transaction reads a fixed snapshot it
	 * reuses an idle pooled iterator over the same caller handle and column
	 * family, or creates a pooled one (`created` is set). Without a snapshot it
	 * creates an unpooled iterator: latest-committed reads must not be frozen.
	 * Caller holds an `OperationGuard` (reuse reads the target's column family).
	 */
	std::shared_ptr<DBIteratorHandle> acquireIterator(
		DBIteratorOptions& options,
		std::shared_ptr<DBHandle> dbHandleOverride,
		bool& created
	);

	/**
	 * Returns a busy pooled iterator to the idle slots. Caller holds the
	 * iterator's `iteratorMutex` and has ended its range. Returns false when it
	 * was not pooled (transaction no longer pending, or slots full); the caller
	 * then closes it. After dropping `iteratorMutex`, the caller must call
	 * `closeOrphanIfUnused()` when `checkOrphan` is set, and
	 * `reportIteratorCountUnderflow()` when `countUnderflow` is.
	 */
	[[nodiscard]] bool releaseIterator(DBIteratorHandle* iterator, bool& checkOrphan, bool& countUnderflow) noexcept;

	void closeIdleIterators() noexcept;

	/**
	 * Closes a collected wrapper once no async work or iterator still depends
	 * on its RocksDB transaction.
	 */
	void closeOrphanIfUnused();

	/**
	 * Owning JS thread only, after a read's state is deleted. Every transaction async read's
	 * completion must call it, or an abort deferred to that read is never closed.
	 */
	void closeDeferredAbort() noexcept;

private:
	/**
	 * noexcept: completion is published only once `txn` is deleted, so a throw must end the
	 * process rather than strand the waiting sweep or let it destroy the database first.
	 */
	void closeImpl(bool waitForWinner) noexcept;

public:
	/**
	 * Creates the state and async work of a `get()` of `key`, which the caller has already copied out
	 * of any shared buffer. Call it before the read is admitted: creating async work runs
	 * `async_hooks` init hooks. It reads no transaction or handle state, which that JavaScript may
	 * change; `get()` does, under its registration. Empty, with a JavaScript exception pending, on
	 * failure.
	 */
	PendingAsyncState<AsyncTransactionGetState> prepareGet(
		napi_env env,
		std::string key,
		napi_value resolve,
		napi_value reject
	);

	/**
	 * With no `dbHandleOverride`, refuses a closed or detached own handle, or a column family that
	 * differs from `readColumn`, captured before preparation without pinning native resources.
	 */
	napi_value get(
		napi_env env,
		PendingAsyncState<AsyncTransactionGetState>&& read,
		std::shared_ptr<DBHandle> dbHandleOverride,
		int32_t flags,
		bool hasExpectedVersion,
		uint64_t expectedVersion,
		const std::weak_ptr<ColumnFamilyDescriptor>& readColumn = {}
	);

	/**
	 * Gets the number of keys within a range or in the entire RocksDB database.
	 *
	 * @param itOptions - The iterator options.
	 * @param count - The number of keys.
	 * @param dbHandleOverride - Database handle override to use instead of the
	 * transaction's database handle when called via the `NativeDatabase` with
	 * the `transaction` property set.
	 * @returns See `DBIteratorHandle::countRemaining()`.
	 */
	[[nodiscard]] CountScan getCount(
		DBIteratorOptions& itOptions,
		uint64_t& count,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);

	rocksdb::Status getSync(
		rocksdb::Slice& key,
		rocksdb::PinnableSlice& result,
		rocksdb::ReadOptions& readOptions,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);

	/**
	 * Reads `batch` through the transaction (its snapshot and its own uncommitted writes) with one
	 * `MultiGet`. The returned status covers the transaction itself; each key's is in `batch`.
	 */
	rocksdb::Status multiGetSync(
		MultiGetBatch& batch,
		rocksdb::ReadOptions& readOptions,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);

	/**
	 * Copies `keys` and creates the async work of a `multiGet()`, before the read is admitted; see
	 * `prepareGet()`.
	 */
	PendingAsyncState<AsyncTransactionMultiGetState> prepareMultiGet(
		napi_env env,
		const std::vector<rocksdb::Slice>& keys,
		napi_value resolve,
		napi_value reject
	);

	/**
	 * Queues an async `MultiGet` set up by `prepareMultiGet()` through the transaction, reading
	 * `dbHandle`'s column family; see `Database::GetMany`.
	 */
	napi_value multiGet(
		napi_env env,
		PendingAsyncState<AsyncTransactionMultiGetState>&& read,
		std::shared_ptr<DBHandle> dbHandle
	);

	/**
	 * Lazily establishes the transaction's read snapshot (unless snapshots are
	 * disabled or already set). Any read path that may satisfy a read from the
	 * Verification Table fast-path — skipping the actual `txn->Get` — must call
	 * this first, so the OptimisticTransactionDB still has a read-time snapshot
	 * baseline for commit-time conflict detection. Without it, a
	 * read-modify-write whose read is served from the VT would commit with no
	 * snapshot and concurrent writes to the same key would go undetected
	 * (lost updates).
	 */
	void ensureSnapshot();

	/**
	 * Whether `dbHandle` was closed, or reopened onto another descriptor, since this transaction was
	 * created. Only while the call is admitted.
	 */
	bool ownHandleDetached() const {
		const std::shared_ptr<DBHandle>& handle = this->dbHandle;
		// Owner thread only (`ownerDescriptor()` asserts it in debug builds); compares control blocks,
		// which `owningDescriptor` keeps alive, without touching a count.
		return handle && !this->isOwningDescriptor(handle->ownerDescriptor());
	}

	/**
	 * Returns the snapshot a read currently observes, or nullptr when reads see
	 * the latest committed state (snapshots disabled, or not yet established).
	 * Used by the VT populate path to decide whether the value just read is the
	 * latest committed version (so it can skip a re-read) or may be stale
	 * relative to a newer write (so it must re-read the latest).
	 */
	const rocksdb::Snapshot* readSnapshot() const {
		return (this->txn && this->snapshotSet && !this->disableSnapshot)
			? this->txn->GetSnapshot()
			: nullptr;
	}

	/** The relaxed retirement check is advisory; commit admission is authoritative. */
	rocksdb::Status noteTouchedColumnFamily(
		const std::shared_ptr<ColumnFamilyDescriptor>& column,
		bool& added
	);

	rocksdb::Status noteNonVerifyingWrite(const DBHandle& dbHandle, bool& added) noexcept;

	/** Abandons before fallible cleanup so a failure still refuses commit. */
	rocksdb::Status abandonForDroppedColumnFamily(
		const std::shared_ptr<ColumnFamilyDescriptor>& column
	) noexcept;

	rocksdb::Status putSync(
		rocksdb::Slice& key,
		rocksdb::Slice& value,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);

	rocksdb::Status removeSync(
		rocksdb::Slice& key,
		std::shared_ptr<DBHandle> dbHandleOverride = nullptr
	);
};

enum class TransactionLookup {
	Found,
	NotFound,
	WrongEnv
};

/**
 * Resolves a transaction by id for a call made from `env`. Every lookup by id
 * goes through here. Ownership is checked before any handle field is read,
 * since a foreign env may not read them.
 */
TransactionLookup lookupOwnedTransaction(
	DBDescriptor& descriptor,
	uint64_t txnId,
	napi_env env,
	std::shared_ptr<TransactionHandle>& txnHandle
);

std::string foreignTransactionMessage(uint64_t txnId);

/**
 * `lookupOwnedTransaction` for N-API callers: throws and returns null unless
 * the transaction was found, prefixing a not-found message with `context`.
 */
std::shared_ptr<TransactionHandle> getOwnedTransaction(
	napi_env env,
	DBDescriptor& descriptor,
	uint64_t txnId,
	const char* context
);

/**
 * Admits a synchronous call that reaches a transaction through its own wrapper, on its owning thread,
 * before the call reads `dbHandle` or `txn`. See src/binding/transaction/DESIGN.md, "Synchronous
 * admission".
 */
class TransactionOperation final {
public:
	explicit TransactionOperation(TransactionHandle& handle);
	~TransactionOperation() {
		if (this->admittedCall) {
			this->handle.exitSync();
		}
	}

	TransactionOperation(const TransactionOperation&) = delete;
	TransactionOperation& operator=(const TransactionOperation&) = delete;

	bool admitted() const { return this->admittedCall; }

	/**
	 * Null when the call may use the transaction and its own database handle; otherwise
	 * `closedMessage` (never null) for a closed transaction, or "Database not open" when the owner has
	 * since closed or reopened that handle.
	 */
	const char* refusal(const char* closedMessage) const {
		if (!this->admittedCall) {
			return closedMessage;
		}
		return this->handleDetached ? "Database not open" : nullptr;
	}

private:
	TransactionHandle& handle;
	bool admittedCall;
	bool handleDetached = false;
};

} // namespace rocksdb_js

#endif
