#include <chrono>
#include <sstream>
#include <thread>
#include "core/assert.h"
#include "database/database.h"
#include "database/db_descriptor.h"
#include "database/db_settings.h"
#include "iterator/db_iterator_handle.h"
#include "transaction/transaction_handle.h"
#include "core/test_seam.h"
#include "database/multi_get.h"
#include "napi/macros.h"

namespace rocksdb_js {

namespace {

inline void delayTransactionStagingForTesting() {
	const int timeoutMs = consumeTransactionStagingDelayForTesting();
	if (timeoutMs <= 0) {
		return;
	}
	transactionStagingDelayActive().store(true, std::memory_order_release);
	if (transactionDelayLatch().wait()) {
		transactionStagingDelayActive().store(false, std::memory_order_release);
		return;
	}
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
	while (transactionStagingDelayActive().load(std::memory_order_acquire) &&
		std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	transactionStagingDelayActive().store(false, std::memory_order_release);
}

} // namespace

/**
 * Creates a new RocksDB transaction, enables snapshots, and sets the
 * transaction id.
 */
TransactionHandle::TransactionHandle(napi_env env, std::shared_ptr<DBHandle> dbHandle, bool disableSnapshot) :
	dbHandle(dbHandle),
	owningDescriptor(dbHandle->descriptor),
	registryLink(dbHandle->descriptor->transactionRegistryLink),
	ownerEnv(env),
	disableWAL(dbHandle->disableWAL),
	disableSnapshot(disableSnapshot),
	coordinatedRetry(false),
	txn(nullptr),
	committedPosition(0, 0),
	batchAddress(0, 0) {
	this->resetTransaction(this->dbHandle->descriptor.get());
	this->id = this->dbHandle->descriptor->transactionGetNextId();

	this->startTimestamp = rocksdb_js::getMonotonicTimestamp();
	this->age = this->startTimestamp;
	this->createdAt = std::chrono::steady_clock::now();
}

void TransactionHandle::resetTransaction(DBDescriptor* descriptor) {
	// Begin the replacement before touching any state, so a throw (bad_alloc) leaves the handle on
	// its previous, still-valid transaction rather than on a deleted one.
	rocksdb::WriteOptions writeOptions;
	writeOptions.disableWAL = this->disableWAL;
	auto begin = [&](auto* db, const auto& txnOptions) {
		if (this->txn && consumeAsyncExceptionForTesting(AsyncExceptionStage::ResetTransaction)) {
			throw std::bad_alloc();
		}
		return db->BeginTransaction(writeOptions, txnOptions);
	};
	std::unique_ptr<rocksdb::Transaction> fresh;
	if (descriptor->mode == DBMode::Pessimistic) {
		auto* tdb = static_cast<rocksdb::TransactionDB*>(descriptor->db.get());
		rocksdb::TransactionOptions txnOptions;
		fresh.reset(begin(tdb, txnOptions));
	} else if (descriptor->mode == DBMode::Optimistic) {
		auto* odb = static_cast<rocksdb::OptimisticTransactionDB*>(descriptor->db.get());
		rocksdb::OptimisticTransactionOptions txnOptions;
		fresh.reset(begin(odb, txnOptions));
	} else {
		throw rocksdb_js::DBException("Invalid database");
	}

	this->closeIterators();
	if (this->txn) {
		this->txn->ClearSnapshot();
		delete this->txn;
		this->retries++;
	}
	this->txn = fresh.release();

	this->logEntryBatch.reset();
	this->touchedColumnFamilies.clear();
	this->nonVerifyingWriters.release();
	this->snapshotSet = false; // snapshot flag so it will be reapplied
	if (this->lockedVTSlots.empty()) {
		// held intents are released with the setting they were taken under
		const DBSettings& settings = DBSettings::getInstance();
		this->abortMarkers = settings.getTransactionLogAbortMarkers();
		this->agedIntents = this->abortMarkers && settings.getTransactionLogWriteIntents();
	}
}

/**
 * Destroys the handle's RocksDB transaction.
 */
TransactionHandle::~TransactionHandle() {
	this->close();
}

std::string foreignTransactionMessage(uint64_t txnId) {
	return "Transaction " + std::to_string(txnId) +
		" belongs to another thread; a transaction can only be used from the thread that created it";
}

TransactionLookup lookupOwnedTransaction(
	DBDescriptor& descriptor,
	uint64_t txnId,
	napi_env env,
	std::shared_ptr<TransactionHandle>& txnHandle
) {
	txnHandle = descriptor.transactionGet(txnId);
	if (!txnHandle) {
		return TransactionLookup::NotFound;
	}
	if (txnHandle->ownerEnv != env) {
		txnHandle.reset();
		return TransactionLookup::WrongEnv;
	}
	// A closing handle stays registered until its `txn` is deleted.
	if (txnHandle->closed.load(std::memory_order_relaxed) || !txnHandle->txn) {
		txnHandle.reset();
		return TransactionLookup::NotFound;
	}
	return TransactionLookup::Found;
}

std::shared_ptr<TransactionHandle> getOwnedTransaction(
	napi_env env,
	DBDescriptor& descriptor,
	uint64_t txnId,
	const char* context
) {
	std::shared_ptr<TransactionHandle> txnHandle;
	switch (lookupOwnedTransaction(descriptor, txnId, env, txnHandle)) {
		case TransactionLookup::Found:
			return txnHandle;
		case TransactionLookup::WrongEnv:
			::napi_throw_error(env, "ERR_TRANSACTION_WRONG_ENV", foreignTransactionMessage(txnId).c_str());
			return nullptr;
		case TransactionLookup::NotFound:
			break;
	}
	std::string message = std::string(context) + ": Transaction not found (txnId: " + std::to_string(txnId) + ")";
	::napi_throw_error(env, nullptr, message.c_str());
	return nullptr;
}

TransactionOperation::TransactionOperation(TransactionHandle& handle) :
	handle(handle),
	admittedCall(handle.enterSync()) {
	if (this->admittedCall) {
		this->handleDetached = handle.ownHandleDetached();
	}
}

/**
 * Adds a log entry to the specified transaction log store's batch.
 *
 * @example
 * ```typescript
 * await db.transaction(async (txn) => {
 *   const log = txn.useLog('foo'); // transaction log store will be bound to this transaction
 *   log.addEntry(Buffer.from('hello'));
 *   log.addEntry(Buffer.from('world'));
 * });
 * ```
 */
void TransactionHandle::addLogEntry(std::unique_ptr<TransactionLogEntry> entry) {
	DEBUG_LOG("%p TransactionHandle::addLogEntry Adding log entry to store \"%s\" for transaction %llu (size=%zu)\n",
		this, entry->store->name.c_str(), (unsigned long long)this->id, entry->size);

	// Advisory: orders the owning env's own commit transitions only (invariant 36).
	if (this->state.load() != TransactionState::Pending) {
		throw rocksdb_js::DBException("Transaction is not in pending state");
	}

	// #668 (defense in depth): the write-ahead log is write-once per transaction. If
	// committedPosition is already set, this transaction's batch was durably written by a
	// prior commit attempt (committedPosition survives resetTransaction). A commit that
	// returned IsBusy is retried by re-running the transaction body to re-drive the RocksDB
	// commit; re-staging the log here would write the records a second time at a new
	// position, orphaning the original (commitFinished is gated on !IsBusy, so the original
	// is never finalized) and pinning the committed-read watermark at it forever — silent
	// committed-read truncation (HarperFast/harper-pro#426). Higher layers are expected to
	// suppress the re-log on retry (e.g. harper's DatabaseTransaction.isRetry), but enforce
	// write-once here too so a stray re-stage from any caller cannot corrupt the watermark.
	if (this->committedPosition.logSequenceNumber > 0) {
		DEBUG_LOG("%p TransactionHandle::addLogEntry Skipping re-stage on retry for transaction %llu "
				  "(WAL already written at seq %u)\n",
			this, (unsigned long long)this->id, this->committedPosition.logSequenceNumber);
		return;
	}

	// check if this transaction is already bound to a different log store
	auto currentBoundStore = this->boundLogStore.lock();
	if (currentBoundStore) {
		// transaction is already bound to a log store
		if (currentBoundStore->name != entry->store->name) {
			std::string errorMessage = "Transaction " + std::to_string(this->id) + " is already bound to the log store \"" + currentBoundStore->name + "\"";
			throw rocksdb_js::DBException(errorMessage);
		}
	} else {
		if (!entry->store->tryBindTransaction()) {
			throw rocksdb_js::DBException("Transaction log store is closed");
		}
		this->boundLogStore = entry->store;
		DEBUG_LOG("%p TransactionHandle::addLogEntry Binding transaction %llu to log store \"%s\"\n",
			this, (unsigned long long)this->id, entry->store->name.c_str());
	}

	if (!this->logEntryBatch) {
		this->logEntryBatch = std::make_unique<TransactionLogEntryBatch>(this->startTimestamp);
	}

	this->logEntryBatch->addEntry(std::move(entry));
}

void TransactionHandle::lockVTSlot(
	const std::shared_ptr<DBHandle>& dbHandle,
	const rocksdb::Slice& key
) {
	auto* vt = DBSettings::getInstance().getVerificationTableRaw();
	if (!vt) return;

	// Use the descriptor's per-open epoch as the database identity key (not the
	// descriptor pointer, which is reused across a close/reopen of the same path).
	// All column families of the same physical DB share the same epoch, separated
	// by cfId.
	uint64_t dbId = dbHandle->descriptor->vtEpoch;
	uint32_t cfId = dbHandle->getColumnFamilyHandle()->GetID();
	auto* slot = vt->slotFor(dbId, cfId, key);
	if (!slot) return;

	// Register a write intent on the slot. lockSlotForWrite installs a new
	// LockTracker or joins an existing one as an additional holder (when another
	// transaction — or this one, via an earlier write to a colliding key —
	// already locked it), all under the VT's writer mutex. Joining is essential:
	// if a second concurrent writer skipped registering an intent, a reader
	// could repopulate the slot with a now-stale version after the first writer
	// released but before the second committed.
	LockTracker* t;
	if (this->agedIntents) {
		bool olderHolder;
		t = vt->lockSlotForWrite(slot, dbId, IntentAge{ this->age, reinterpret_cast<uintptr_t>(this) }, olderHolder);
		if (olderHolder && !this->intentConflictSlot) {
			this->intentConflictSlot = slot;
		}
	} else {
		t = vt->lockSlotForWrite(slot, dbId);
	}
	if (t) {
		lockedVTSlots.push_back(slot);
		heldTrackers.push_back(t);
	}
}

void TransactionHandle::recordPinnedTime(TransactionLogStore& store) {
	if (this->pinnedSince.time_since_epoch().count() == 0) {
		return;
	}
	auto pinned = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - this->pinnedSince);
	this->pinnedSince = {};
	store.watermarkPinnedUs.fetch_add(static_cast<uint64_t>(pinned.count()), std::memory_order_relaxed);
	store.pinnedTransactions.fetch_add(1, std::memory_order_relaxed);
}

void TransactionHandle::releaseIntent() {
	if (!lockedVTSlots.empty()) {
		// The trackers were created via the VT, so it is materialized and
		// getVerificationTableRaw() returns it. releaseWriteIntent drops this
		// transaction's holder reference under the writer mutex; the slot is
		// only cleared (and waiters woken) when the last holder releases.
		auto* vt = DBSettings::getInstance().getVerificationTableRaw();
		if (vt) {
			const IntentAge age{ this->age, reinterpret_cast<uintptr_t>(this) };
			for (size_t i = 0; i < lockedVTSlots.size(); i++) {
				vt->releaseWriteIntent(lockedVTSlots[i], heldTrackers[i], this->agedIntents ? &age : nullptr);
			}
		}
	}

	lockedVTSlots.clear();
	heldTrackers.clear();
	this->intentConflictSlot = nullptr;
}

/**
 * The JS wrapper was garbage collected, so nothing can commit, abort, or read through this handle
 * again — request its release. A commit in flight is the exception: TransactionCommitState holds
 * its own shared_ptr and closing here would cancel it mid-flight, so completeCommitWork closes it
 * instead when it settles. Other published dependents retry the close when they release.
 */
void TransactionHandle::onWrapperCollected() {
	this->wrapperCollected.store(true);
	this->closeOrphanIfUnused();
}

namespace {

[[noreturn]] void refuseDuplicateIterator() {
	ROCKSDB_JS_ASSERT(false, "Transaction iterator registered twice");
	throw std::runtime_error("Transaction iterator registered twice");
}

/** Every increment of the count also holds `iteratorsMutex`, so the caller's lock serializes this. */
uint32_t releaseBusyIteratorLocked(std::atomic<uint32_t>& count) noexcept {
	const uint32_t previous = count.load(std::memory_order_relaxed);
	if (previous > 0) {
		count.store(previous - 1, std::memory_order_relaxed);
	}
	return previous;
}

} // namespace

std::shared_ptr<DBIteratorHandle> TransactionHandle::createIterator(
	DBIteratorOptions& options,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	std::shared_ptr<DBIteratorHandle> iterator;
	bool inserted = false;
	{
		std::lock_guard<std::mutex> lock(this->iteratorsMutex);
		if (this->closed.load() || !this->txn || this->state.load() != TransactionState::Pending) {
			throw std::runtime_error("Transaction is not in pending state");
		}
		const std::shared_ptr<DBHandle>& targetHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
		if (!targetHandle || !targetHandle->opened()) {
			throw std::runtime_error("Database not open");
		}
		iterator = std::make_shared<DBIteratorHandle>(
			this->shared_from_this(),
			options,
			dbHandleOverride
		);
		inserted = this->activeIterators.emplace(iterator.get(), iterator).second;
		if (inserted) {
			iterator->transactionRegistered = true;
			this->activeIteratorCount.fetch_add(1, std::memory_order_relaxed);
		}
	}
	if (!inserted) {
		refuseDuplicateIterator();
	}
	return iterator;
}

void TransactionHandle::unregisterIterator(DBIteratorHandle* iterator, bool& checkOrphan, bool& countUnderflow) {
	checkOrphan = false;
	countUnderflow = false;
	std::lock_guard<std::mutex> lock(this->iteratorsMutex);
	// Erase even an idle entry: closeIterators() waits for the map to empty.
	if (this->activeIterators.erase(iterator) == 0 || iterator->idle) {
		return;
	}
	const uint32_t previous = releaseBusyIteratorLocked(this->activeIteratorCount);
	countUnderflow = previous == 0;
	checkOrphan = previous <= 1;
}

void TransactionHandle::reportIteratorCountUnderflow() noexcept {
	ROCKSDB_JS_ASSERT(false, "Transaction iterator count underflow");
}

void TransactionHandle::closeIterators() {
	// Never allocates: teardown paths cannot throw. A handle mid-destruction on
	// another thread cannot be pinned, but its destructor resets the RocksDB
	// iterator before erasing its entry, so wait for that before `txn` is freed.
	this->iteratorEpoch.fetch_add(1, std::memory_order_relaxed);
	for (;;) {
		std::shared_ptr<DBIteratorHandle> iterator;
		bool expired = false;
		{
			std::lock_guard<std::mutex> lock(this->iteratorsMutex);
			for (const auto& [_iterator, weakIterator] : this->activeIterators) {
				iterator = weakIterator.lock();
				if (iterator) {
					break;
				}
				expired = true;
			}
		}
		if (iterator) {
			iterator->close();
		} else if (expired) {
			std::this_thread::yield();
		} else {
			break;
		}
	}
	std::array<std::shared_ptr<DBIteratorHandle>, kIdleIteratorCapacity> idle;
	{
		std::lock_guard<std::mutex> lock(this->iteratorsMutex);
		idle.swap(this->idleIterators);
	}
}

std::shared_ptr<DBIteratorHandle> TransactionHandle::acquireIterator(
	DBIteratorOptions& options,
	std::shared_ptr<DBHandle> dbHandleOverride,
	bool& created
) {
	created = false;
	const std::shared_ptr<DBHandle>& targetHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	for (;;) {
		std::shared_ptr<DBIteratorHandle> iterator;
		std::shared_ptr<DBIteratorHandle> discarded;
		{
			std::lock_guard<std::mutex> lock(this->iteratorsMutex);
			if (this->closed.load() || !this->txn || this->state.load() != TransactionState::Pending) {
				throw std::runtime_error("Transaction is not in pending state");
			}
			if (!targetHandle || !targetHandle->opened()) {
				throw std::runtime_error("Database not open");
			}
			this->ensureSnapshot();
			// A stalling WriteBufferManager can block a synchronous write on the JS
			// thread until memory is released, and the per-macrotask trim that
			// releases idle iterators' pinned memtables runs on that same thread.
			const bool poolable = this->snapshotSet && !this->disableSnapshot && !(targetHandle->descriptor->attachedWriteBufferManager && DBSettings::getInstance().getWriteBufferManagerAllowStall());
			if (poolable) {
				for (auto& slot : this->idleIterators) {
					if (slot && slot->dbHandle == targetHandle && slot->boundsMatch(options)) {
						if (this->activeIterators.count(slot.get()) == 0) {
							// Closed while idle; destroyed outside this lock.
							discarded = std::move(slot);
							break;
						}
						iterator = std::move(slot);
						iterator->idle = false;
						iterator->poolGeneration = this->trimGeneration;
						iterator->lentEpoch = this->iteratorEpoch.load(std::memory_order_relaxed);
						break;
					}
				}
			}
			if (!iterator) {
				iterator = std::make_shared<DBIteratorHandle>(
					this->shared_from_this(),
					options,
					dbHandleOverride,
					poolable
				);
				if (!this->activeIterators.emplace(iterator.get(), iterator).second) {
					break;
				}
				iterator->transactionRegistered = true;
				iterator->poolGeneration = this->trimGeneration;
				iterator->lentEpoch = this->iteratorEpoch.load(std::memory_order_relaxed);
				iterator->writeBufferManagerAttached = targetHandle->descriptor->attachedWriteBufferManager != nullptr;
				this->activeIteratorCount.fetch_add(1, std::memory_order_relaxed);
				if (poolable) {
					created = true;
					++iteratorPoolStats.created;
				}
				return iterator;
			}
			this->activeIteratorCount.fetch_add(1, std::memory_order_relaxed);
		}

		// Busy and registered: any close from here on, ours or a foreign one,
		// decrements the busy count exactly once through unregisterIterator().
		bool reused = false;
		try {
			std::lock_guard<std::mutex> lock(iterator->iteratorMutex);
			if (iterator->iterator && iterator->readsColumnOf(targetHandle)) {
				iterator->reuse(options);
				reused = true;
			}
		} catch (...) {
			iterator->close();
			throw;
		}
		if (reused) {
			++iteratorPoolStats.reused;
			return iterator;
		}
		// Closed since it was taken, or its column family was dropped/reopened.
		iterator->close();
	}
	refuseDuplicateIterator();
}

void TransactionHandle::closeIdleIterators() noexcept {
	std::array<std::shared_ptr<DBIteratorHandle>, kIdleIteratorCapacity> idle;
	{
		std::lock_guard<std::mutex> lock(this->iteratorsMutex);
		idle.swap(this->idleIterators);
		++this->trimGeneration;
	}
	for (auto& iterator : idle) {
		if (iterator) {
			iterator->close();
		}
	}
}

bool TransactionHandle::releaseIterator(DBIteratorHandle* iterator, bool& checkOrphan, bool& countUnderflow) noexcept {
	checkOrphan = false;
	countUnderflow = false;
	uint32_t previous;
	{
		std::lock_guard<std::mutex> lock(this->iteratorsMutex);
		if (this->closed.load() || !this->txn || this->state.load() != TransactionState::Pending || (iterator->writeBufferManagerAttached && DBSettings::getInstance().getWriteBufferManagerAllowStall())) {
			return false;
		}
		auto registered = this->activeIterators.find(iterator);
		if (registered == this->activeIterators.end() || iterator->poolGeneration != this->trimGeneration) {
			// A trim ran while this one was busy: it would idle past the trim.
			return false;
		}
		std::shared_ptr<DBIteratorHandle>* freeSlot = nullptr;
		for (auto& slot : this->idleIterators) {
			if (!slot) {
				freeSlot = &slot;
				break;
			}
		}
		if (!freeSlot) {
			return false;
		}
		*freeSlot = registered->second.lock();
		if (!*freeSlot) {
			return false;
		}
		iterator->idle = true;
		previous = releaseBusyIteratorLocked(this->activeIteratorCount);
	}
	countUnderflow = previous == 0;
	checkOrphan = previous <= 1;
	return true;
}

void TransactionHandle::closeOrphanIfUnused() {
	if (!this->wrapperCollected.load() || this->closed.load()) {
		return;
	}

	if (this->state.load() == TransactionState::Committing) {
		DEBUG_LOG("%p TransactionHandle::closeOrphanIfUnused Commit in flight, deferring close (txnId=%llu)\n", this, (unsigned long long)this->id);
		return;
	}

	this->cancelAllAsyncWork();
	const int32_t activeAsyncWork = this->activeAsyncWorkCount.load();
	const uint32_t activeIterators = this->activeIteratorCount.load(std::memory_order_relaxed);
	if (activeAsyncWork > 0 || activeIterators > 0) {
		DEBUG_LOG("%p TransactionHandle::closeOrphanIfUnused Deferring close (txnId=%llu, async=%d, iterators=%u)\n",
			this, (unsigned long long)this->id, activeAsyncWork, activeIterators);
		return;
	}

	DEBUG_LOG("%p TransactionHandle::closeOrphanIfUnused Closing orphaned transaction (txnId=%llu, state=%d)\n",
		this, (unsigned long long)this->id, static_cast<int>(this->state.load()));
	// Runs on libuv and iterator-release threads too, so it never waits for a close another thread won.
	this->closeImpl(/*waitForWinner=*/false);
}

void TransactionHandle::closeDeferredAbort() noexcept {
	if (!this->abortDeferred || this->closed.load() || this->activeAsyncWorkCount.load() > 0) {
		return;
	}
	this->closeImpl(/*waitForWinner=*/false);
}

namespace {

// The close() running on this thread, so a nested close() of the same handle cannot wait on itself.
thread_local const TransactionHandle* closingOnThisThread = nullptr;

} // namespace

void TransactionHandle::close() {
	this->closeImpl(/*waitForWinner=*/true);
}

void TransactionHandle::closeImpl(bool waitForWinner) noexcept {
	// Empty in ~TransactionHandle, which can run under txnsMutex; nothing else
	// holds the handle then, so there is no registry entry or waiter to handle.
	const std::shared_ptr<TransactionHandle> self = this->weak_from_this().lock();

	if (this->closed.exchange(true)) {
		if (!waitForWinner || closingOnThisThread == this) {
			return;
		}
		uint32_t progress = CloseRunning;
		this->closeProgress.compare_exchange_strong(progress, CloseAwaited, std::memory_order_acq_rel);
		auto& closeLatch = txnCloseDrainLatch();
		closeLatch.release(closeLatch.handle, this, TransactionCloseDrainLatch::AwaitedByClose);
		while ((progress = this->closeProgress.load(std::memory_order_acquire)) != CloseFinished) {
			this->closeProgress.wait(progress, std::memory_order_acquire);
		}
		return;
	}
	const TransactionHandle* const outerClose = closingOnThisThread;
	closingOnThisThread = this;

	this->closeIterators();

	auto& closeLatch = txnCloseDrainLatch();
	bool latched = false;
	if (this->txn) {
		// cancel all active async work before closing
		this->cancelAllAsyncWork();

		// Drain BEFORE touching anything the in-flight work owns. Nothing below is
		// safe while a commit is still executing: `state` feeds the commitAborted()
		// decision, releaseIntent() mutates VT state the commit is using, and
		// `delete txn` hands RocksDB a dangling transaction. waitForAsyncWorkCompletion()
		// is unbounded (HarperFast/rocksdb-js#784) and cancelAllAsyncWork() above shares
		// a mutex with registerAsyncWork(), so this always drains to zero — there is no
		// timed-out case left to handle here; an earlier version of this close() leaked
		// the transaction on a 5s drain timeout as a stopgap for exactly this window.
		const bool draining = this->activeAsyncWorkCount.load(std::memory_order_relaxed) > 0;
		if (draining) {
			txnCloseDrainWaiting().fetch_add(1, std::memory_order_acq_rel);
		}
		this->waitForAsyncWorkCompletion();
		if (draining) {
			txnCloseDrainWaiting().fetch_sub(1, std::memory_order_acq_rel);
		}

		// Test seam: widen the PATH A vs PATH B race window.
		// This window is real in production (PATH B fires after waitForAsyncWorkCompletion
		// unblocks); the seam makes it wide enough to reproduce deterministically.
		// Noop in production.
		const int closeDelayMs = txnCloseDelayMsFlag().load(std::memory_order_relaxed);
		if (closeDelayMs > 0) {
			txnCloseDelayActive().store(true, std::memory_order_release);
			std::this_thread::sleep_for(std::chrono::milliseconds(closeDelayMs));
			txnCloseDelayActive().store(false, std::memory_order_release);
		}

		if (closeLatch.enabled.load(std::memory_order_relaxed) && this->dbHandle &&
			std::this_thread::get_id() == this->dbHandle->ownerThreadId && this->dbHandle->descriptor &&
			!this->dbHandle->descriptor->isClosing()) {
			void* unclaimed = nullptr;
			latched = closeLatch.handle.compare_exchange_strong(unclaimed, this, std::memory_order_acq_rel);
		}
		if (latched) {
			closeLatch.descriptor.store(this->dbHandle->descriptor.get(), std::memory_order_release);
			txnCloseDelayActive().store(true, std::memory_order_release);
			closeLatch.outcome.wait(TransactionCloseDrainLatch::Parked, std::memory_order_acquire);
		}

		// Only now that no native work can be running: settle the final state. A commit completion
		// on the owning thread can still be mid-transition; abort() wins over it either way.
		const bool committed = this->state.abort() == TransactionState::Committed;

		// if the transaction was aborted (either via an error, explicit abort, or was pending), we need
		// to remove the committed position from the log store
		if (!committed && this->committedPosition.logSequenceNumber > 0) {
			auto store = this->boundLogStore.lock();
			if (store) {
				if (this->cancelOnAbort && this->batchAddress.logSequenceNumber > 0) {
					// Durable before the position is released (transaction_log/DESIGN.md, "Abort markers").
					this->cancellation = store->cancelBatch(this->batchAddress, this->batchTimestamp, this->committedPosition)
						? Cancellation::Resolved
						: Cancellation::Failed;
				} else {
					store->commitAborted(this->committedPosition);
					this->cancellation = Cancellation::Released;
				}
				this->recordPinnedTime(*store);
			}
		}

		// If the transaction was bound to a log store but writeBatch() was never called (committedPosition
		// is still zero), the pendingTransactionCount was incremented at bind time but never decremented
		// by writeBatch(). Decrement it now so the store can be safely destroyed.
		//
		// Guard under transactionBindMutex and verify isClosing first: if tryClose() already closed
		// the store and reset the count to zero we must not decrement again (count would go negative).
		if (this->committedPosition.logSequenceNumber == 0) {
			auto store = this->boundLogStore.lock();
			if (store) {
				std::lock_guard<std::mutex> bindLock(store->transactionBindMutex);
				if (!store->isClosing.load(std::memory_order_relaxed)) {
					store->pendingTransactionCount--;
				}
			}
		}

		// Release any VT locks that were installed at putSync/removeSync time
		// but not yet released (e.g. transaction aborted or DB closed mid-commit).
		if (!this->lockedVTSlots.empty()) {
			this->releaseIntent();
		}

		// destroy the RocksDB transaction; deleting an unprepared one also discards
		// its writes and releases its locks, which is all an abort needs
		this->txn->ClearSnapshot();
		delete this->txn;
		this->txn = nullptr;
		this->touchedColumnFamilies.clear();
		this->nonVerifyingWriters.release();
	}

	// Note: close() is deliberately napi-free. The transaction holds no napi
	// refs (the JS database is passed to UseLog by the TS layer per-call), so
	// close is safe from any thread and any teardown phase — a weak napi_ref
	// held here and still alive at worker-env teardown crashes Node's
	// second-pass finalizer drain (HarperFast/rocksdb-js#741).

	if (latched) {
		txnCloseDelayActive().store(false, std::memory_order_release);
		closeLatch.finished.store(true, std::memory_order_release);
		closeLatch.finished.notify_all();
	}
	// Only now, so a foreign finishClose() sweep that comes first finds this handle and waits.
	if (self) {
		this->registryLink->remove(self);
	}
	this->dbHandle.reset();
	closingOnThisThread = outerClose;
	if (this->closeProgress.exchange(CloseFinished, std::memory_order_acq_rel) == CloseAwaited) {
		this->closeProgress.notify_all();
	}
}

PendingAsyncState<AsyncTransactionGetState> TransactionHandle::prepareGet(
	napi_env env,
	std::string key,
	napi_value resolve,
	napi_value reject
) {
	PendingAsyncState<AsyncTransactionGetState> read(env, nullptr);
	const auto failed = [env] { return PendingAsyncState<AsyncTransactionGetState>(env, nullptr); };
	// Racy, so only spares a closed transaction the allocations and init hook; get() decides.
	if (this->cancelled.load(std::memory_order_relaxed)) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return read;
	}
	rocksdb::ReadOptions readOptions;
	read.state = new AsyncTransactionGetState(env, this->shared_from_this(), readOptions, std::move(key));
	// Holds no registration until get() transfers one.
	read.state->completed.store(true, std::memory_order_relaxed);
	NAPI_STATUS_THROWS_RVAL(::napi_create_reference(env, resolve, 1, &read.state->resolveRef), failed());
	NAPI_STATUS_THROWS_RVAL(::napi_create_reference(env, reject, 1, &read.state->rejectRef), failed());

	napi_value name;
	NAPI_STATUS_THROWS_RVAL(::napi_create_string_utf8(env, "transaction.get", NAPI_AUTO_LENGTH, &name), failed());
	assertJavaScriptMayRun();
	NAPI_STATUS_THROWS_RVAL(::napi_create_async_work(
								env,       // node_env
								nullptr,   // async_resource
								name,      // async_resource_name
								[](napi_env doNotUse, void* data) { // execute
									auto state = reinterpret_cast<AsyncTransactionGetState*>(data);
									const int getDelayMs = txnGetDelayMsFlag().load(std::memory_order_relaxed);
									if (getDelayMs > 0 && !transactionDelayLatch().wait()) {
										std::this_thread::sleep_for(std::chrono::milliseconds(getDelayMs));
									}
									runAsyncExecute(state, [state] {
										if (!state->handle || state->handle->isCancelled()) {
											state->status = rocksdb::Status::Aborted("Database closed during transaction get operation");
										} else {
											state->status = state->handle->txn->Get(
												state->readOptions,
												state->readColumnDescriptor->column.get(),
												state->key,
												&state->value
											);
											// While the database and the caller's column family are still pinned — the completion
											// runs after teardown may have released both.
											if (state->status.ok() && state->vtSlot) {
												vtCheckAsyncGet(state, state->readDb, state->readColumnDescriptor->column.get());
											}
										}
									});
									state->readColumnDescriptor.reset();
									// signal that execute handler is complete
									state->signalExecuteCompleted();
									state->handle->closeOrphanIfUnused();
								},
								[](napi_env env, napi_status status, void* data) { // complete
									auto state = reinterpret_cast<AsyncTransactionGetState*>(data);
									state->deleteAsyncWork();

									if (status != napi_cancelled) {
										// Abandonment can happen after queueing or worker execution, before this JS completion.
										if (state->vtSlot && state->handle && state->handle->readsBypassVerificationTable()) {
											state->vtSlot = {};
										}
										runAsyncComplete(env, state, [env, state] { resolveGetResult(env, "Transaction get failed", state); });
									}

									std::shared_ptr<TransactionHandle> deferredAbort = state->handle && state->handle->abortDeferred ? state->handle : nullptr;
									delete state;
									if (deferredAbort) {
										deferredAbort->closeDeferredAbort();
									}
								},
								read.state, // data
								&read.state->asyncWork // -> result
							),
		failed());
	return read;
}

/**
 * Reads a value on the thread pool through the caller's column family.
 */
napi_value TransactionHandle::get(
	napi_env env,
	PendingAsyncState<AsyncTransactionGetState>&& read,
	std::shared_ptr<DBHandle> dbHandleOverride,
	int32_t flags,
	bool hasExpectedVersion,
	uint64_t expectedVersion,
	const std::weak_ptr<ColumnFamilyDescriptor>& readColumn
) {
	// Register before inspecting txn/state. Descriptor-wide close can select the
	// transaction before the target DBHandle, and close() must not reset txn in
	// the middle of this setup. The registration is transferred to the async
	// state; failed setup paths release it on return.
	ScopedAsyncWorkRegistration transactionRegistration(this);
	// Declared after the registration so a failed setup frees the state, and the column descriptor
	// it pins, while the registration still holds off close().
	PendingAsyncState<AsyncTransactionGetState> pendingState(std::move(read));
	AsyncTransactionGetState* state = pendingState.state;
	if (!transactionRegistration.ok() || this->isCancelled() || !this->txn) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return nullptr;
	}

	if (this->state.load() != TransactionState::Pending) {
		DEBUG_LOG("%p TransactionHandle::get Transaction is not in pending state (state=%d)\n", this, static_cast<int>(this->state.load()));
		::napi_throw_error(env, nullptr, "Transaction is not in pending state");
		return nullptr;
	}

	if (!dbHandleOverride) {
		// The caller checked its own handle before prepareGet(), whose JavaScript may have closed or
		// reopened it.
		if (!this->dbHandle) {
			::napi_throw_error(env, nullptr, "Transaction is closed");
			return nullptr;
		}
		if (this->ownHandleDetached() || !this->dbHandle->opened()) {
			::napi_throw_error(env, nullptr, "Database not open");
			return nullptr;
		}
		if (readColumn.owner_before(this->dbHandle->columnDescriptor) || this->dbHandle->columnDescriptor.owner_before(readColumn)) {
			::napi_throw_error(env, nullptr, "Database column family changed during transaction read");
			return nullptr;
		}
	}
	std::shared_ptr<DBHandle> dbHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	// Cross-column-family reads enter through another DBHandle. Register against
	// that handle while copying its descriptor so a concurrent close cannot reset
	// columnDescriptor in the gap between the caller's open check and this read.
	ScopedAsyncWorkRegistration targetHandleRegistration(dbHandleOverride.get());
	if (dbHandleOverride && (!targetHandleRegistration.ok() || dbHandle->isCancelled())) {
		::napi_throw_error(env, nullptr, "Database closed during transaction get operation");
		return nullptr;
	}
	auto readColumnDescriptor = dbHandle->columnDescriptor;
	rocksdb::DB* readDb = dbHandle->descriptor ? dbHandle->descriptor->db.get() : nullptr;
	if (!readColumnDescriptor || !readDb) {
		::napi_throw_error(env, nullptr, "Database closed during transaction get operation");
		return nullptr;
	}

	const bool wantsPopulate = readWantsPopulate(flags, dbHandle);
	VtSlotRef vtSlot;
	// An abandoned transaction's staged writes must never be published or answered FRESH.
	if ((hasExpectedVersion || wantsPopulate) && !this->readsBypassVerificationTable()) {
		vtSlot = vtSlotFor(dbHandle, DBSettings::getInstance().getVerificationTableRaw(), state->key);
	}

	this->ensureSnapshot();
	// Observed after the snapshot is established, as in getSync; the post-read CAS publishes only if
	// no write cycle changed the slot since.
	const uint64_t observedSlot = vtSlot ? vtSlot.load() : 0;

	if (this->snapshotSet) {
		state->readOptions.snapshot = this->txn->GetSnapshot();
	}
	// Resolve and pin the caller's column family on the JS thread. The worker
	// releases this descriptor before signaling completion so the native column
	// family handle cannot outlive its RocksDB database during teardown.
	state->readColumnDescriptor = std::move(readColumnDescriptor);
	state->readDb = readDb;
	state->vtSlot = vtSlot;
	state->vtObserved = observedSlot;
	state->hasExpectedVersion = hasExpectedVersion;
	state->expectedVersion = expectedVersion;
	state->wantsPopulate = wantsPopulate;
	state->vtPublish = dbHandle->enableVerificationTable;

	// Transfer the registration claimed at function entry to the queued state.
	// If queueing fails, PendingAsyncState deletes the state, whose base
	// destructor releases the registration and whose derived members release the
	// column descriptor first.
	state->completed.store(false, std::memory_order_relaxed);
	transactionRegistration.release();
	NAPI_STATUS_THROWS(::napi_queue_async_work(env, state->asyncWork));
	pendingState.release();

	napi_value returnStatus;
	NAPI_STATUS_THROWS(::napi_create_uint32(env, 1, &returnStatus));
	return returnStatus;
}

CountScan TransactionHandle::getCount(
	DBIteratorOptions& itOptions,
	uint64_t& count,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	std::shared_ptr<DBIteratorHandle> itHandle = this->createIterator(itOptions, std::move(dbHandleOverride));
	pauseTransactionReadForTesting();
	return itHandle->countRemaining(count);
}

/**
 * Get a value using the specified database handle.
 */
rocksdb::Status TransactionHandle::getSync(
	rocksdb::Slice& key,
	rocksdb::PinnableSlice& result,
	rocksdb::ReadOptions& readOptions,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	if (!this->txn) {
		return rocksdb::Status::Aborted("Transaction is closed");
	}

	if (this->state.load() != TransactionState::Pending) {
		DEBUG_LOG("%p TransactionHandle::getSync Transaction is not in pending state (state=%d)\n", this, static_cast<int>(this->state.load()));
		return rocksdb::Status::Aborted("Transaction is not in pending state");
	}

	this->ensureSnapshot();

	if (this->snapshotSet) {
		readOptions.snapshot = this->txn->GetSnapshot();
	}

	std::shared_ptr<DBHandle> dbHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	pauseTransactionReadForTesting();
	auto column = dbHandle->getColumnFamilyHandle();

	// TODO: should this be GetForUpdate?
	return this->txn->Get(readOptions, column, key, &result);
}

rocksdb::Status TransactionHandle::multiGetSync(
	MultiGetBatch& batch,
	rocksdb::ReadOptions& readOptions,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	if (!this->txn) {
		return rocksdb::Status::Aborted("Transaction is closed");
	}
	if (this->state.load() != TransactionState::Pending) {
		return rocksdb::Status::Aborted("Transaction is not in pending state");
	}

	this->ensureSnapshot();
	if (this->snapshotSet) {
		readOptions.snapshot = this->txn->GetSnapshot();
	}

	std::shared_ptr<DBHandle> dbHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	this->txn->MultiGet(
		readOptions,
		dbHandle->getColumnFamilyHandle(),
		batch.size(),
		batch.keys.data(),
		batch.values.get(),
		batch.statuses.get()
	);
	return rocksdb::Status::OK();
}

PendingAsyncState<AsyncTransactionMultiGetState> TransactionHandle::prepareMultiGet(
	napi_env env,
	const std::vector<rocksdb::Slice>& keys,
	napi_value resolve,
	napi_value reject
) {
	PendingAsyncState<AsyncTransactionMultiGetState> read(env, nullptr);
	const auto failed = [env] { return PendingAsyncState<AsyncTransactionMultiGetState>(env, nullptr); };
	// Racy, so only spares a closed transaction the allocations and init hook; multiGet() decides.
	if (this->cancelled.load(std::memory_order_relaxed)) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return read;
	}
	rocksdb::ReadOptions readOptions;
	read.state = new AsyncTransactionMultiGetState(env, this->shared_from_this(), readOptions);
	// Holds no registration until multiGet() transfers one.
	read.state->completed.store(true, std::memory_order_relaxed);
	// Before any JavaScript can run: the keys may be in a buffer that JavaScript reuses or detaches.
	if (!read.state->batch.copyKeys(keys) || !read.state->batch.allocateResults()) {
		::napi_throw_error(env, nullptr, "Transaction get many failed: out of memory");
		return failed();
	}
	NAPI_STATUS_THROWS_RVAL(::napi_create_reference(env, resolve, 1, &read.state->resolveRef), failed());
	NAPI_STATUS_THROWS_RVAL(::napi_create_reference(env, reject, 1, &read.state->rejectRef), failed());

	napi_value name;
	NAPI_STATUS_THROWS_RVAL(::napi_create_string_utf8(env, "transaction.getMany", NAPI_AUTO_LENGTH, &name), failed());
	assertJavaScriptMayRun();
	NAPI_STATUS_THROWS_RVAL(::napi_create_async_work(
								env,
								nullptr,
								name,
								[](napi_env doNotUse, void* data) { // execute
									auto state = reinterpret_cast<AsyncTransactionMultiGetState*>(data);
									const int getDelayMs = txnGetDelayMsFlag().load(std::memory_order_relaxed);
									if (getDelayMs > 0 && !transactionDelayLatch().wait()) {
										std::this_thread::sleep_for(std::chrono::milliseconds(getDelayMs));
									}
									runAsyncExecute(state, [state] {
										if (!state->handle || state->handle->isCancelled()) {
											state->status = rocksdb::Status::Aborted("Database closed during transaction get many operation");
											state->batch.values.reset();
										} else {
											state->readDb->MultiGet(
												state->readOptions,
												state->readColumnDescriptor->column.get(),
												state->misses.size(),
												state->misses.keys.data(),
												state->misses.values.get(),
												state->misses.statuses.get()
											);
											for (size_t i = 0; i < state->misses.size(); i++) {
												const size_t index = state->missingIndices[i];
												state->batch.values[index] = std::move(state->misses.values[i]);
												state->batch.statuses[index] = std::move(state->misses.statuses[i]);
											}
											finishMultiGet(state->status, state->batch, state->result);
										}
									});
									state->batch.values.reset();
									state->misses.values.reset();
									state->snapshot.reset();
									state->readColumnDescriptor.reset();
									state->signalExecuteCompleted();
									state->handle->closeOrphanIfUnused();
								},
								[](napi_env env, napi_status status, void* data) { // complete
									auto state = reinterpret_cast<AsyncTransactionMultiGetState*>(data);
									state->deleteAsyncWork();
									if (status != napi_cancelled) {
										runAsyncComplete(env, state, [env, state] { resolveMultiGetResult(env, "Transaction get many failed", state); });
									}
									std::shared_ptr<TransactionHandle> deferredAbort = state->handle && state->handle->abortDeferred ? state->handle : nullptr;
									delete state;
									if (deferredAbort) {
										deferredAbort->closeDeferredAbort();
									}
								},
								read.state,
								&read.state->asyncWork
							),
		failed());

	return read;
}

napi_value TransactionHandle::multiGet(
	napi_env env,
	PendingAsyncState<AsyncTransactionMultiGetState>&& read,
	std::shared_ptr<DBHandle> dbHandle
) {
	ScopedAsyncWorkRegistration transactionRegistration(this);
	// Declared after the registration so a failed setup frees the state, and the snapshot, column
	// descriptor and values it pins, while the registration still holds off close().
	PendingAsyncState<AsyncTransactionMultiGetState> pendingState(std::move(read));
	AsyncTransactionMultiGetState* state = pendingState.state;
	if (!transactionRegistration.ok() || this->isCancelled() || !this->txn) {
		::napi_throw_error(env, nullptr, "Transaction is closed");
		return nullptr;
	}
	if (this->state.load() != TransactionState::Pending) {
		::napi_throw_error(env, nullptr, "Transaction is not in pending state");
		return nullptr;
	}

	// Registered while its column descriptor is copied, so a concurrent close cannot reset it between
	// the caller's open check and the pin.
	ScopedAsyncWorkRegistration targetHandleRegistration(dbHandle.get());
	if (!targetHandleRegistration.ok() || dbHandle->isCancelled() || !dbHandle->columnDescriptor) {
		::napi_throw_error(env, nullptr, "Database closed during transaction get many operation");
		return nullptr;
	}
	auto readColumnDescriptor = dbHandle->columnDescriptor;
	rocksdb::DB* readDb = dbHandle->descriptor ? dbHandle->descriptor->db.get() : nullptr;
	if (!readDb) {
		::napi_throw_error(env, nullptr, "Database closed during transaction get many operation");
		return nullptr;
	}

	this->ensureSnapshot();

	rocksdb::ReadOptions readOptions;
	if (this->snapshotSet) {
		readOptions.snapshot = this->txn->GetSnapshot();
	}
	state->readColumnDescriptor = std::move(readColumnDescriptor);
	state->readDb = readDb;
	if (this->snapshotSet) {
		state->snapshot = this->txn->GetTimestampedSnapshot();
		state->readOptions.snapshot = state->snapshot.get();
	}
	// Capture staged writes/deletes and cache hits on the owning thread. Only unresolved keys
	// reach the worker, which must never touch txn: writes, commits and retries can mutate it.
	readOptions.read_tier = rocksdb::kBlockCacheTier;
	this->txn->MultiGet(
		readOptions,
		state->readColumnDescriptor->column.get(),
		state->batch.size(),
		state->batch.keys.data(),
		state->batch.values.get(),
		state->batch.statuses.get()
	);
	try {
		for (size_t i = 0; i < state->batch.size(); i++) {
			if (state->batch.statuses[i].IsIncomplete()) {
				state->misses.keys.push_back(state->batch.keys[i]);
				state->missingIndices.push_back(i);
			}
		}
	} catch (const std::bad_alloc&) {
		::napi_throw_error(env, nullptr, "Transaction get many failed: out of memory");
		return nullptr;
	}
	if (!state->misses.allocateResults()) {
		::napi_throw_error(env, nullptr, "Transaction get many failed: out of memory");
		return nullptr;
	}

	state->completed.store(false, std::memory_order_relaxed);
	transactionRegistration.release();
	NAPI_STATUS_THROWS(::napi_queue_async_work(env, state->asyncWork));
	pendingState.release();

	NAPI_RETURN_UNDEFINED();
}

void TransactionHandle::ensureSnapshot() {
	if (this->txn && !this->disableSnapshot && !this->snapshotSet) {
		this->snapshotSet = true;
		this->txn->SetSnapshot();
	}
}

void ColumnFamilySet::add(const std::shared_ptr<ColumnFamilyDescriptor>& column) {
	TouchedColumnFamily entry;
	entry.descriptor = column;
	entry.raw = column.get();
	this->entries.add(std::move(entry));
	this->last = column.get();
}

void ColumnFamilySet::removeLast(ColumnFamilyDescriptor* column) {
	const TouchedColumnFamily* tail = this->entries.last();
	if (!tail || tail->raw != column) {
		return;
	}
	this->entries.popBack();
	tail = this->entries.last();
	this->last = tail ? tail->raw : nullptr;
}

void TransactionHandle::abandonStagedWrites() {
	// First, so a failure below still refuses commit.
	this->writesAbandoned.store(true, std::memory_order_relaxed);
	this->nonVerifyingWriters.release();
	if (!this->lockedVTSlots.empty()) {
		this->releaseIntent();
	}
}

rocksdb::Status TransactionHandle::abandonForDroppedColumnFamily(
	const std::shared_ptr<ColumnFamilyDescriptor>& column
) noexcept {
	try {
		this->abandonStagedWrites();
		return rocksdb::Status::ColumnFamilyDropped("Column family \"" + column->name + "\" was dropped");
	} catch (...) {
		return rocksdb::Status::MemoryLimit();
	}
}

rocksdb::Status TransactionHandle::noteTouchedColumnFamily(
	const std::shared_ptr<ColumnFamilyDescriptor>& column,
	bool& added
) {
	added = false;
	if (!column) {
		return rocksdb::Status::Aborted("Database not open");
	}
	if (!column->droppable) {
		return rocksdb::Status::OK();
	}
	if (column->lifetime.isRetired()) {
		return this->abandonForDroppedColumnFamily(column);
	}
	try {
		if (!this->touchedColumnFamilies.contains(column.get())) {
			this->touchedColumnFamilies.add(column);
			added = true;
		}
	} catch (...) {
		return rocksdb::Status::MemoryLimit();
	}
	return rocksdb::Status::OK();
}

bool NonVerifyingWriterSet::contains(NonVerifyingWriterCount* counter) {
	if (counter == this->last) {
		return true;
	}
	bool found = false;
	this->counters.forEach([&](NonVerifyingWriterCount* entry) {
		if (entry == counter) found = true;
	});
	if (found) {
		this->last = counter;
	}
	return found;
}

void NonVerifyingWriterSet::add(NonVerifyingWriterCount* counter) {
	this->counters.add(counter);
	counter->acquire();
	this->last = counter;
}

void NonVerifyingWriterSet::removeLast(NonVerifyingWriterCount* counter) noexcept {
	NonVerifyingWriterCount* const* tail = this->counters.last();
	if (tail == nullptr || *tail != counter) {
		return;
	}
	this->counters.popBack();
	tail = this->counters.last();
	this->last = tail == nullptr ? nullptr : *tail;
	counter->release();
}

void NonVerifyingWriterSet::release() noexcept {
	this->counters.forEach([](NonVerifyingWriterCount* entry) {
		entry->release();
	});
	this->counters.clear();
	this->last = nullptr;
}

rocksdb::Status TransactionHandle::noteNonVerifyingWrite(const DBHandle& dbHandle, bool& added) noexcept {
	added = false;
	if (dbHandle.enableVerificationTable) {
		return rocksdb::Status::OK();
	}
	NonVerifyingWriterCount* counter = dbHandle.columnDescriptor->nonVerifyingWriters;
	if (this->nonVerifyingWriters.contains(counter)) {
		return rocksdb::Status::OK();
	}
	try {
		this->nonVerifyingWriters.add(counter);
		added = true;
	} catch (...) {
		return rocksdb::Status::MemoryLimit();
	}
	return rocksdb::Status::OK();
}

/**
 * Put a value using the specified database handle.
 */
rocksdb::Status TransactionHandle::putSync(
	rocksdb::Slice& key,
	rocksdb::Slice& value,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	if (!this->txn) {
		return rocksdb::Status::Aborted("Transaction is closed");
	}

	if (this->state.load() != TransactionState::Pending) {
		DEBUG_LOG("%p TransactionHandle::putSync Transaction is not in pending state (state=%d)\n", this, static_cast<int>(this->state.load()));
		return rocksdb::Status::Aborted("Transaction is not in pending state");
	}

	std::shared_ptr<DBHandle> dbHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	if (!this->disableSnapshot && !this->snapshotSet && dbHandle->descriptor->mode == DBMode::Pessimistic) {
		this->snapshotSet = true;
		this->txn->SetSnapshot();
	}

	bool addedTouch = false;
	rocksdb::Status touched = this->noteTouchedColumnFamily(dbHandle->columnDescriptor, addedTouch);
	if (!touched.ok()) {
		return touched;
	}
	bool addedWriter = false;
	rocksdb::Status counted = this->noteNonVerifyingWrite(*dbHandle, addedWriter);
	if (!counted.ok()) {
		if (addedTouch) {
			this->touchedColumnFamilies.removeLast(dbHandle->columnDescriptor.get());
		}
		return counted;
	}
	delayTransactionStagingForTesting();
	auto column = dbHandle->getColumnFamilyHandle();
	rocksdb::Status status = this->txn->Put(column, key, value);
	if (!status.ok()) {
		if (addedTouch) {
			this->touchedColumnFamilies.removeLast(dbHandle->columnDescriptor.get());
		}
		if (addedWriter) {
			this->nonVerifyingWriters.removeLast(dbHandle->columnDescriptor->nonVerifyingWriters);
		}
		if (dbHandle->columnDescriptor->lifetime.isRetiredOrdered()) {
			return this->abandonForDroppedColumnFamily(dbHandle->columnDescriptor);
		}
	}

	// Lock the VT slot for this key immediately on write. This ensures that
	// any cached version of the key is invalidated as soon as it enters the
	// transaction's write buffer — not deferred to commit time. This upholds
	// the invariant that a cached version is only trusted when there is a
	// single visible version of the record across all transactions.
	if (status.ok() && dbHandle->enableVerificationTable) {
		this->lockVTSlot(dbHandle, key);
	}

	return status;
}

/**
 * Remove a value using the specified database handle.
 */
rocksdb::Status TransactionHandle::removeSync(
	rocksdb::Slice& key,
	std::shared_ptr<DBHandle> dbHandleOverride
) {
	if (!this->txn) {
		return rocksdb::Status::Aborted("Transaction is closed");
	}

	if (this->state.load() != TransactionState::Pending) {
		DEBUG_LOG("%p TransactionHandle::removeSync Transaction is not in pending state (state=%d)\n", this, static_cast<int>(this->state.load()));
		return rocksdb::Status::Aborted("Transaction is not in pending state");
	}

	std::shared_ptr<DBHandle> dbHandle = dbHandleOverride ? dbHandleOverride : this->dbHandle;
	if (!this->disableSnapshot && !this->snapshotSet && dbHandle->descriptor->mode == DBMode::Pessimistic) {
		this->snapshotSet = true;
		this->txn->SetSnapshot();
	}

	bool addedTouch = false;
	rocksdb::Status touched = this->noteTouchedColumnFamily(dbHandle->columnDescriptor, addedTouch);
	if (!touched.ok()) {
		return touched;
	}
	bool addedWriter = false;
	rocksdb::Status counted = this->noteNonVerifyingWrite(*dbHandle, addedWriter);
	if (!counted.ok()) {
		if (addedTouch) {
			this->touchedColumnFamilies.removeLast(dbHandle->columnDescriptor.get());
		}
		return counted;
	}
	delayTransactionStagingForTesting();
	auto column = dbHandle->getColumnFamilyHandle();
	rocksdb::Status status = this->txn->Delete(column, key);
	if (!status.ok()) {
		if (addedTouch) {
			this->touchedColumnFamilies.removeLast(dbHandle->columnDescriptor.get());
		}
		if (addedWriter) {
			this->nonVerifyingWriters.removeLast(dbHandle->columnDescriptor->nonVerifyingWriters);
		}
		if (dbHandle->columnDescriptor->lifetime.isRetiredOrdered()) {
			return this->abandonForDroppedColumnFamily(dbHandle->columnDescriptor);
		}
	}

	if (status.ok() && dbHandle->enableVerificationTable) {
		this->lockVTSlot(dbHandle, key);
	}

	return status;
}

} // namespace rocksdb_js
