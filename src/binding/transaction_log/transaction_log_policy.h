#ifndef __TRANSACTION_LOG_POLICY_H__
#define __TRANSACTION_LOG_POLICY_H__

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>

namespace rocksdb_js {

#define TRANSACTION_LOG_POLICY_RECORD_NAME "txn.policy"

/** Largest retention a policy or the database option accepts: the largest safe integer. */
constexpr uint64_t TRANSACTION_LOG_MAX_RETENTION_MS = 9007199254740991ULL;

/** The settings one log runs with. See DESIGN.md, "Per-log policy". */
struct TransactionLogPolicy final {
	uint64_t retentionMs = 0;
	uint32_t maxFileSize = 0;
	float maxAgeThreshold = 0;

	bool operator==(const TransactionLogPolicy& other) const = default;
};

/** One `transactionLogOptions` entry: the fields it names, or a clear (`null`). */
struct TransactionLogPolicyRequest final {
	bool clear = false;
	std::optional<uint64_t> retentionMs;
	std::optional<uint32_t> maxFileSize;
	std::optional<float> maxAgeThreshold;
	/**
	 * The database settings of the open that gave the entry, never the registry's, which are the first
	 * opener's. A log with no record takes the fields the entry leaves out from these, a cleared log
	 * runs with them, and their retention being off is what holds a recorded log.
	 */
	std::optional<TransactionLogPolicy> databasePolicy;

	bool operator==(const TransactionLogPolicyRequest& other) const = default;

	bool namesEveryField() const {
		return this->retentionMs && this->maxFileSize && this->maxAgeThreshold;
	}

	/**
	 * Whether the two agree on every setting both name, and on the database setting behind every
	 * one both leave out, so one log can be given both.
	 */
	bool agreesWith(const TransactionLogPolicyRequest& other) const {
		const bool bothDatabases = this->databasePolicy && other.databasePolicy;
		return this->clear == other.clear &&
			(!this->retentionMs || !other.retentionMs || *this->retentionMs == *other.retentionMs) &&
			(!this->maxFileSize || !other.maxFileSize || *this->maxFileSize == *other.maxFileSize) &&
			(!this->maxAgeThreshold || !other.maxAgeThreshold || *this->maxAgeThreshold == *other.maxAgeThreshold) &&
			(!bothDatabases || this->clear ||
				((this->retentionMs || other.retentionMs || this->databasePolicy->retentionMs == other.databasePolicy->retentionMs) &&
					(this->maxFileSize || other.maxFileSize || this->databasePolicy->maxFileSize == other.databasePolicy->maxFileSize) &&
					(this->maxAgeThreshold || other.maxAgeThreshold ||
						this->databasePolicy->maxAgeThreshold == other.databasePolicy->maxAgeThreshold)));
	}

	/** The first setting the entry leaves out that `inForce` and its opener's database options set differently. */
	const char* databaseSettingUnlike(const TransactionLogPolicy& inForce) const {
		if (!this->databasePolicy) {
			return nullptr;
		}
		if (!this->retentionMs && this->databasePolicy->retentionMs != inForce.retentionMs) {
			return "transactionLogRetention";
		}
		if (!this->maxFileSize && this->databasePolicy->maxFileSize != inForce.maxFileSize) {
			return "transactionLogMaxSize";
		}
		if (!this->maxAgeThreshold && this->databasePolicy->maxAgeThreshold != inForce.maxAgeThreshold) {
			return "transactionLogMaxAgeThreshold";
		}
		return nullptr;
	}

	void adopt(const TransactionLogPolicyRequest& other) {
		if (!this->retentionMs) {
			this->retentionMs = other.retentionMs;
		}
		if (!this->maxFileSize) {
			this->maxFileSize = other.maxFileSize;
		}
		if (!this->maxAgeThreshold) {
			this->maxAgeThreshold = other.maxAgeThreshold;
		}
		if (!this->databasePolicy) {
			this->databasePolicy = other.databasePolicy;
		} else if (other.databasePolicy && other.databasePolicy->retentionMs == 0) {
			// Either open asking for no automatic deletion holds the log. Two opens that differ here
			// agree only on a retention one of them names, or on a clear, which then returns the
			// log to no automatic deletion.
			this->databasePolicy->retentionMs = 0;
		}
	}
};

enum class TransactionLogPolicyRecordState {
	Absent,
	/** Present, and it cannot be read or does not hold a valid policy. */
	Unreadable,
	Valid,
};

constexpr uint32_t TRANSACTION_LOG_POLICY_RECORD_SIZE = 32;

/**
 * How old a segment's last write may be before the next append starts a new segment. The append
 * path and policy validation both use this, so a validated policy cannot rotate on every append.
 */
inline std::chrono::milliseconds transactionLogRotationInterval(
	std::chrono::milliseconds retention, float maxAgeThreshold
) {
	return std::chrono::duration_cast<std::chrono::milliseconds>(
		retention * (1.0 - static_cast<double>(maxAgeThreshold))
	);
}

/** Why `policy` cannot be recorded, or empty when it can. */
std::string transactionLogPolicyError(const TransactionLogPolicy& policy);

std::string encodeTransactionLogPolicyRecord(const TransactionLogPolicy& policy);

/** False for anything but exactly one record holding a policy `transactionLogPolicyError` accepts. */
bool decodeTransactionLogPolicyRecord(const char* data, size_t size, TransactionLogPolicy& policy);

TransactionLogPolicyRecordState readTransactionLogPolicyRecord(
	const std::filesystem::path& storePath, TransactionLogPolicy& policy
) noexcept;

/**
 * Replaces the record through a synced temporary file, so a crash leaves the old record or the new
 * one. Throws DBException when it cannot be made durable.
 */
void writeTransactionLogPolicyRecord(const std::filesystem::path& storePath, const TransactionLogPolicy& policy);

/**
 * The two halves of a write, for a caller changing several records: staging does all the writing
 * and returns the synced temporary file, so every record can be staged before any is replaced.
 * Publishing removes the staged file when it fails; `published` tells a failure before the record
 * was replaced from one after it (the directory sync).
 */
std::filesystem::path stageTransactionLogPolicyRecord(const std::filesystem::path& storePath, const TransactionLogPolicy& policy);
void publishStagedTransactionLogPolicyRecord(
	const std::filesystem::path& storePath, const std::filesystem::path& staged, bool* published = nullptr
);
void discardStagedTransactionLogPolicyRecord(const std::filesystem::path& staged) noexcept;

/** Throws DBException when the removal cannot be made durable. */
void removeTransactionLogPolicyRecord(const std::filesystem::path& storePath);
/** For a record left as it is; throws DBException when its directory cannot be synced. */
void confirmTransactionLogPolicyRecord(const std::filesystem::path& storePath);

bool isTransactionLogPolicyFile(const std::string& filename);

/** What a store runs with once its record and the opener's entry for it are reconciled. */
struct TransactionLogPolicyResolution final {
	enum class Action {
		None,
		Write,
		Remove,
		/**
		 * The entry asks for what is already on disk. An open that failed syncing the directory after
		 * it changed the record leaves exactly that, so the directory is synced before the retry
		 * succeeds.
		 */
		Confirm,
	};

	TransactionLogPolicy policy;
	/** A valid record is on disk once `action` is applied. */
	bool recorded = false;
	/** The record on disk cannot be read and nothing replaced it. */
	bool unreadable = false;
	/** No automatic retention for this store: an unreadable record, or the opener's retention is off. */
	bool hold = false;
	Action action = Action::None;
};

/**
 * Reconciles a log's record with the opener's entry for it. `databasePolicy` is the database-level
 * settings the path was registered with, whose retention is 0 when retention is off; an entry that
 * carries its own opener's settings is resolved against those instead. Throws DBException, before
 * anything is written, for an entry whose result cannot be recorded.
 */
TransactionLogPolicyResolution resolveTransactionLogPolicy(
	const std::string& name,
	TransactionLogPolicyRecordState state,
	const TransactionLogPolicy& recorded,
	const TransactionLogPolicyRequest* request,
	const TransactionLogPolicy& databasePolicy
);

} // namespace rocksdb_js

#endif
