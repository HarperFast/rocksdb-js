#ifndef __TRANSACTION_LOG_HANDLE_H__
#define __TRANSACTION_LOG_HANDLE_H__

#include <memory>
#include <string>
#include "database/db_handle.h"
#include "transaction_log_store.h"

namespace rocksdb_js {

// forward declaration
struct TransactionLogStoreStats;

struct TransactionLogHandle final : Closable {
	/**
	 * The database handle.
	 */
	std::weak_ptr<DBHandle> dbHandle;

	/**
	 * The transaction log store.
	 */
	std::weak_ptr<TransactionLogStore> store;

	/**
	 * The name of the transaction log store.
	 */
	std::string logName;

	/**
	 * A copy rather than a read through `dbHandle`, which is weak, so
	 * `TransactionLog.equals()` still answers after the database closes.
	 */
	const std::string identityPath;

	/**
	 * Whether the associated DBHandle's DBDescriptor is opened in readonly mode.
	 */
	bool readOnly;

	/**
	 * The transaction id.
	 */
	uint64_t transactionId;

	/**
	 * Creates a new transaction log handle.
	 */
	TransactionLogHandle(
		const std::shared_ptr<DBHandle>& dbHandle,
		const std::string& logName,
		bool readOnly
	);

	/**
	 * Destroys the transaction log handle.
	 */
	~TransactionLogHandle();

	/**
	 * Adds an entry to the transaction log on behalf of a call from `env`, which
	 * must have created the transaction.
	 */
	void addEntry(
		napi_env env,
		uint64_t transactionId,
		char* data,
		uint32_t size
	);

	std::shared_ptr<MemoryMap> getMemoryMap(uint32_t sequenceNumber);
	LogPosition findPosition(double timestamp, ExactStartSpan* span = nullptr);
	double segmentRemovals();
	LogPosition getLastFlushed();
	uint64_t getLogFileSize(uint32_t sequenceNumber);
	uint32_t nextSequenceAfter(uint32_t sequenceNumber);
	std::weak_ptr<LogPosition> getLastCommittedPosition();

	/** False when the store was released or is closing; never resolves a replacement store. */
	bool getLastCommitted(LastCommitted& out);

	/**
	 * Fills `out` with the store's statistics. Re-resolves the store if it has
	 * been released (mirroring addEntry). Returns false if the database has been
	 * closed and no store can be resolved.
	 */
	bool collectStats(TransactionLogStoreStats& out);

	/** Unknown when the store was released or is closing; never resolves a replacement store. */
	TransactionLogStore::PurgeWatermark getPurgeWatermark();

	/** Unknown when the store was released (the store throws once it is closing); never resolves a replacement store. */
	TransactionLogStore::PurgeWatermark setPurgeBaseline(double baseline);

	/**
	 * Closes the transaction log handle.
	 */
	void close();
};

} // namespace rocksdb_js

#endif
