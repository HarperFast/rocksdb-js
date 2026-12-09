#include "database/db_descriptor.h"
#include "napi/macros.h"
#include "transaction/transaction_handle.h"
#include "transaction_log_handle.h"
#include "core/platform.h"
#include "napi/helpers.h"
#include "napi/async.h"

namespace rocksdb_js {

TransactionLogHandle::TransactionLogHandle(
	const std::shared_ptr<DBHandle>& dbHandle,
	const std::string& logName,
	bool readOnly
) : dbHandle(dbHandle), logName(logName), identityPath(dbHandle->identityPath), readOnly(readOnly), transactionId(0) {
	DEBUG_LOG("%p TransactionLogHandle::TransactionLogHandle Creating TransactionLogHandle \"%s\"\n", this, logName.c_str());
	this->store = dbHandle->descriptor->resolveTransactionLogStore(logName);
}

TransactionLogHandle::~TransactionLogHandle() {
	DEBUG_LOG("%p TransactionLogHandle::~TransactionLogHandle Closing TransactionLogHandle \"%s\"\n", this, this->logName.c_str());
	this->close();
}

void TransactionLogHandle::addEntry(
	napi_env env,
	uint64_t transactionId,
	char* data,
	uint32_t size
) {
	auto dbHandle = this->dbHandle.lock();
	if (!dbHandle) {
		throw rocksdb_js::DBException("Database has been closed");
	}

	std::shared_ptr<TransactionHandle> txnHandle;
	switch (lookupOwnedTransaction(*dbHandle->descriptor, transactionId, env, txnHandle)) {
		case TransactionLookup::Found:
			break;
		case TransactionLookup::WrongEnv:
			throw rocksdb_js::DBException("ERR_TRANSACTION_WRONG_ENV", foreignTransactionMessage(transactionId));
		case TransactionLookup::NotFound:
			DEBUG_LOG("%p TransactionLogHandle::addEntry ERROR: Transaction id %llu not found\n", this, (unsigned long long)transactionId);
			throw rocksdb_js::DBException("Transaction id " + std::to_string(transactionId) + " not found");
	}

	auto store = this->store.lock();
	if (!store || store->isClosing.load(std::memory_order_relaxed)) {
		// Store was destroyed or is being closed — resolve a fresh one.
		// (addLogEntry's bind re-checks isClosing under transactionBindMutex.)
		DEBUG_LOG("%p TransactionLogHandle::addEntry Store was destroyed or closing, re-resolving \"%s\"\n", this, this->logName.c_str());
		store = dbHandle->descriptor->resolveTransactionLogStore(this->logName);
		this->store = store; // update weak_ptr to point to new store
		if (!store) {
			throw rocksdb_js::DBException("Transaction log \"" + this->logName + "\" not found");
		}
	}

	// check if transaction is already bound to a different log store
	auto boundStore = txnHandle->boundLogStore.lock();
	if (boundStore && boundStore->name != store->name) {
		std::string errorMessage = "Transaction " + std::to_string(transactionId) + " is already bound to the log store \"" + boundStore->name + "\"";
		throw rocksdb_js::DBException(errorMessage);
	}

	auto entry = std::make_unique<TransactionLogEntry>(store, data, size);
	txnHandle->addLogEntry(std::move(entry));
}

void TransactionLogHandle::close() {
	// remove this handle from the `DBHandle`
	DEBUG_LOG("%p TransactionLogHandle::close Closing TransactionLogHandle \"%s\"\n", this, this->logName.c_str());

	auto dbHandle = this->dbHandle.lock();
	if (dbHandle) {
		dbHandle->unrefLog(this->logName);
	}
}

uint64_t TransactionLogHandle::getLogFileSize(uint32_t sequenceNumber) {
	auto store = this->store.lock();
	if (store) return store->getLogFileSize(sequenceNumber);
	return 0;
}

uint32_t TransactionLogHandle::nextSequenceAfter(uint32_t sequenceNumber) {
	auto store = this->store.lock();
	if (store) return store->nextSequenceAfter(sequenceNumber);
	return 0;
}

std::shared_ptr<MemoryMap> TransactionLogHandle::getMemoryMap(uint32_t sequenceNumber) {
	auto store = this->store.lock();
	if (store) return store->getMemoryMap(sequenceNumber);
	return nullptr;
}

LogPosition TransactionLogHandle::findPosition(double timestamp, ExactStartSpan* span) {
	auto store = this->store.lock();
	if (store) return store->findPositionByTimestamp(timestamp, span);
	return { 0, 0 };
}

double TransactionLogHandle::segmentRemovals() {
	auto store = this->store.lock();
	if (!store) return -1;
	std::lock_guard<std::mutex> lock(store->dataSetsMutex);
	return static_cast<double>(TransactionLogStore::segmentRemovals.load(std::memory_order_relaxed));
}

LogPosition TransactionLogHandle::getLastFlushed() {
	auto store = this->store.lock();
	if (store) return store->getLastFlushedPosition();
	return { 0, 0 };
}

TransactionLogStore::PurgeWatermark TransactionLogHandle::getPurgeWatermark() {
	auto store = this->store.lock();
	if (!store || store->isClosing.load(std::memory_order_relaxed)) {
		return {};
	}
	return store->getPurgeWatermark();
}

TransactionLogStore::PurgeWatermark TransactionLogHandle::setPurgeBaseline(double baseline) {
	auto store = this->store.lock();
	if (!store) {
		return {};
	}
	return store->setPurgeBaseline(baseline);
}

std::weak_ptr<LogPosition> TransactionLogHandle::getLastCommittedPosition() {
	auto store = this->store.lock();
	if (store) return store->getLastCommittedPosition();
	return std::weak_ptr<LogPosition>(); // nullptr
}

bool TransactionLogHandle::getLastCommitted(LastCommitted& out) {
	auto store = this->store.lock();
	if (!store || store->isClosing.load(std::memory_order_relaxed)) {
		return false;
	}
	out = store->getLastCommitted();
	// a close during the cold seed
	return !store->isClosing.load(std::memory_order_relaxed);
}

bool TransactionLogHandle::collectStats(TransactionLogStoreStats& out) {
	auto store = this->store.lock();
	if (!store) {
		// store was released; re-resolve from the registry so stats still reflect
		// what exists on disk (mirrors addEntry's re-resolution).
		auto dbHandle = this->dbHandle.lock();
		if (!dbHandle) {
			return false;
		}
		try {
			store = dbHandle->descriptor->resolveTransactionLogStore(this->logName);
		} catch (const std::exception&) {
			// Resolution refuses a writer a read-only-loaded store; stats are
			// not worth failing (or aborting, if a caller is on a thread with
			// no handler) over.
			return false;
		}
		this->store = store;
	}
	if (!store) {
		return false;
	}
	store->collectStats(out);
	return true;
}

} // namespace rocksdb_js
