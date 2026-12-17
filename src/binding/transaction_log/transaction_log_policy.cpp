#include "transaction_log_policy.h"
#include <atomic>
#include <cmath>
#include <cstring>
#include <fstream>
#include <system_error>
#include "core/encoding.h"
#include "core/exception.h"
#include "core/platform.h"
#include "transaction_log_file.h"

namespace rocksdb_js {

namespace {

constexpr uint32_t POLICY_RECORD_TOKEN = 0x544C504F; // "TLPO"
constexpr uint8_t POLICY_RECORD_VERSION = 1;
constexpr uint32_t POLICY_RECORD_CHECKED_BYTES = TRANSACTION_LOG_POLICY_RECORD_SIZE - 4;
constexpr char POLICY_RECORD_TEMP_PREFIX[] = TRANSACTION_LOG_POLICY_RECORD_NAME ".tmp-";

std::atomic<uint64_t> policyRecordTempSequence = 0;

uint32_t fnv1a(const char* data, size_t size) {
	uint32_t hash = 2166136261u;
	for (size_t i = 0; i < size; ++i) {
		hash ^= static_cast<uint8_t>(data[i]);
		hash *= 16777619u;
	}
	return hash;
}

[[noreturn]] void throwRecordError(const std::filesystem::path& file, const std::string& what) {
	throw DBException("Transaction log policy " + file.string() + " " + what);
}

} // namespace

std::string transactionLogPolicyError(const TransactionLogPolicy& policy) {
	if (policy.retentionMs == 0 || policy.retentionMs > TRANSACTION_LOG_MAX_RETENTION_MS) {
		return "retention must be a positive safe integer number of milliseconds";
	}
	if (policy.maxFileSize < TRANSACTION_LOG_ENTRY_HEADER_SIZE) {
		return "maxSize must be at least " + std::to_string(TRANSACTION_LOG_ENTRY_HEADER_SIZE) + " bytes";
	}
	if (!(policy.maxAgeThreshold >= 0.0f && policy.maxAgeThreshold <= 1.0f)) {
		return "maxAgeThreshold must be between 0.0 and 1.0";
	}
	if (policy.maxAgeThreshold > 0.0f &&
		transactionLogRotationInterval(std::chrono::milliseconds(policy.retentionMs), policy.maxAgeThreshold).count() < 1) {
		return "retention and maxAgeThreshold leave less than 1 ms before a segment is rotated by age, so "
			   "every append would start a new segment; lower maxAgeThreshold, or set it to 0 to rotate by size only";
	}
	return {};
}

std::string encodeTransactionLogPolicyRecord(const TransactionLogPolicy& policy) {
	std::string record(TRANSACTION_LOG_POLICY_RECORD_SIZE, '\0');
	char* data = record.data();
	uint32_t thresholdBits;
	std::memcpy(&thresholdBits, &policy.maxAgeThreshold, sizeof(thresholdBits));
	writeUint32BE(data, POLICY_RECORD_TOKEN);
	writeUint8(data + 4, POLICY_RECORD_VERSION);
	writeUint64BE(data + 8, policy.retentionMs);
	writeUint32BE(data + 16, policy.maxFileSize);
	writeUint32BE(data + 20, thresholdBits);
	writeUint32BE(data + POLICY_RECORD_CHECKED_BYTES, fnv1a(data, POLICY_RECORD_CHECKED_BYTES));
	return record;
}

bool decodeTransactionLogPolicyRecord(const char* data, size_t size, TransactionLogPolicy& policy) {
	if (size != TRANSACTION_LOG_POLICY_RECORD_SIZE || readUint32BE(data) != POLICY_RECORD_TOKEN ||
		readUint32BE(data + POLICY_RECORD_CHECKED_BYTES) != fnv1a(data, POLICY_RECORD_CHECKED_BYTES) ||
		readUint8(data + 4) != POLICY_RECORD_VERSION || readUint8(data + 5) != 0 || readUint8(data + 6) != 0 ||
		readUint8(data + 7) != 0 || readUint32BE(data + 24) != 0) {
		return false;
	}
	TransactionLogPolicy decoded;
	decoded.retentionMs = readUint64BE(data + 8);
	decoded.maxFileSize = readUint32BE(data + 16);
	uint32_t thresholdBits = readUint32BE(data + 20);
	std::memcpy(&decoded.maxAgeThreshold, &thresholdBits, sizeof(thresholdBits));
	if (!transactionLogPolicyError(decoded).empty()) {
		return false;
	}
	policy = decoded;
	return true;
}

TransactionLogPolicyRecordState readTransactionLogPolicyRecord(
	const std::filesystem::path& storePath, TransactionLogPolicy& policy
) noexcept {
	try {
		auto file = storePath / TRANSACTION_LOG_POLICY_RECORD_NAME;
		std::error_code statusError;
		// Not followed: a link here would read a policy from a file the store does not own.
		auto status = std::filesystem::symlink_status(file, statusError);
		if (status.type() == std::filesystem::file_type::not_found) {
			return TransactionLogPolicyRecordState::Absent;
		}
		if (statusError || status.type() != std::filesystem::file_type::regular) {
			return TransactionLogPolicyRecordState::Unreadable;
		}
		std::ifstream in(file, std::ios::binary | std::ios::in);
		if (!in.is_open()) {
			return TransactionLogPolicyRecordState::Unreadable;
		}
		// One byte more than a record, so a longer file is told apart from a whole one.
		char record[TRANSACTION_LOG_POLICY_RECORD_SIZE + 1] = {};
		in.read(record, sizeof(record));
		if (in.bad() || !decodeTransactionLogPolicyRecord(record, static_cast<size_t>(in.gcount()), policy)) {
			return TransactionLogPolicyRecordState::Unreadable;
		}
		return TransactionLogPolicyRecordState::Valid;
	} catch (...) {
		return TransactionLogPolicyRecordState::Unreadable;
	}
}

std::filesystem::path stageTransactionLogPolicyRecord(const std::filesystem::path& storePath, const TransactionLogPolicy& policy) {
	auto file = storePath / TRANSACTION_LOG_POLICY_RECORD_NAME;
	auto temp = storePath / (POLICY_RECORD_TEMP_PREFIX + std::to_string(policyRecordTempSequence.fetch_add(1, std::memory_order_relaxed)));
	std::error_code error;
	// A leftover of this name may be a link; opening it would truncate what it points at.
	std::filesystem::remove(temp, error);
	if (error) {
		throwRecordError(file, "could not be written: " + error.message());
	}
	std::string record = encodeTransactionLogPolicyRecord(policy);
	bool written = false;
	{
		std::ofstream out(temp, std::ios::binary | std::ios::trunc);
		if (out.is_open()) {
			out.write(record.data(), static_cast<std::streamsize>(record.size()));
			out.close();
			written = !out.fail();
		}
	}
	if (written && syncFile(temp)) {
		return temp;
	}
	std::filesystem::remove(temp, error);
	throwRecordError(file, "could not be written: write failed");
}

void publishStagedTransactionLogPolicyRecord(
	const std::filesystem::path& storePath, const std::filesystem::path& staged, bool* published
) {
	auto file = storePath / TRANSACTION_LOG_POLICY_RECORD_NAME;
	std::error_code error;
	std::filesystem::rename(staged, file, error);
	if (error) {
		std::string reason = error.message();
		std::filesystem::remove(staged, error);
		throwRecordError(file, "could not be written: " + reason);
	}
	if (published) {
		*published = true;
	}
	if (!syncDirectory(storePath, /*allowUnsupported=*/true)) {
		throwRecordError(file, "was written but its directory could not be synced");
	}
}

void discardStagedTransactionLogPolicyRecord(const std::filesystem::path& staged) noexcept {
	std::error_code ignored;
	std::filesystem::remove(staged, ignored);
}

void writeTransactionLogPolicyRecord(const std::filesystem::path& storePath, const TransactionLogPolicy& policy) {
	publishStagedTransactionLogPolicyRecord(storePath, stageTransactionLogPolicyRecord(storePath, policy));
}

void removeTransactionLogPolicyRecord(const std::filesystem::path& storePath) {
	auto file = storePath / TRANSACTION_LOG_POLICY_RECORD_NAME;
	std::error_code error;
	bool removed = std::filesystem::remove(file, error);
	if (error) {
		throwRecordError(file, "could not be removed: " + error.message());
	}
	if (removed && !syncDirectory(storePath, /*allowUnsupported=*/true)) {
		throwRecordError(file, "was removed but its directory could not be synced");
	}
}

void confirmTransactionLogPolicyRecord(const std::filesystem::path& storePath) {
	if (!syncDirectory(storePath, /*allowUnsupported=*/true)) {
		throwRecordError(storePath / TRANSACTION_LOG_POLICY_RECORD_NAME, "could not be confirmed: its directory could not be synced");
	}
}

bool isTransactionLogPolicyFile(const std::string& filename) {
	return filename == TRANSACTION_LOG_POLICY_RECORD_NAME || filename.rfind(POLICY_RECORD_TEMP_PREFIX, 0) == 0;
}

TransactionLogPolicyResolution resolveTransactionLogPolicy(
	const std::string& name,
	TransactionLogPolicyRecordState state,
	const TransactionLogPolicy& recorded,
	const TransactionLogPolicyRequest* request,
	const TransactionLogPolicy& databasePolicy
) {
	TransactionLogPolicyResolution resolution;
	// An entry, `null` included, answers to the open that gave it. The registry's settings are the
	// first registrant's, which may retain less or have retention off.
	const TransactionLogPolicy& openerPolicy = request && request->databasePolicy ? *request->databasePolicy : databasePolicy;
	const bool retentionOff = openerPolicy.retentionMs == 0;
	if (!request) {
		if (state == TransactionLogPolicyRecordState::Valid) {
			resolution.policy = recorded;
			resolution.recorded = true;
			resolution.hold = retentionOff;
		} else {
			resolution.policy = databasePolicy;
			resolution.unreadable = state == TransactionLogPolicyRecordState::Unreadable;
			resolution.hold = resolution.unreadable;
		}
		return resolution;
	}
	if (request->clear) {
		resolution.policy = openerPolicy;
		resolution.action = state == TransactionLogPolicyRecordState::Absent
			? TransactionLogPolicyResolution::Action::Confirm
			: TransactionLogPolicyResolution::Action::Remove;
		return resolution;
	}
	if (state == TransactionLogPolicyRecordState::Unreadable && !request->namesEveryField()) {
		// The fields the entry leaves out would have to come from the database options, which may
		// retain less than the record did.
		throw DBException("transactionLogOptions[\"" + name + "\"] names only some settings, and the policy "
															  "recorded for that log (" TRANSACTION_LOG_POLICY_RECORD_NAME ") cannot be read. Set retention, maxSize and "
															  "maxAgeThreshold to replace it, or null to clear it.");
	}
	TransactionLogPolicy merged = state == TransactionLogPolicyRecordState::Valid ? recorded : openerPolicy;
	if (request->retentionMs) {
		merged.retentionMs = *request->retentionMs;
	}
	if (request->maxFileSize) {
		merged.maxFileSize = *request->maxFileSize;
	}
	if (request->maxAgeThreshold) {
		merged.maxAgeThreshold = *request->maxAgeThreshold;
	}
	if (merged.retentionMs == 0) {
		throw DBException("transactionLogOptions[\"" + name + "\"] must set retention: the log has no recorded "
															  "policy and the database's transactionLogRetention is off");
	}
	std::string error = transactionLogPolicyError(merged);
	if (!error.empty()) {
		throw DBException("transactionLogOptions[\"" + name + "\"]: " + error);
	}
	resolution.policy = merged;
	resolution.recorded = true;
	resolution.hold = retentionOff;
	resolution.action = state != TransactionLogPolicyRecordState::Valid || merged != recorded
		? TransactionLogPolicyResolution::Action::Write
		: TransactionLogPolicyResolution::Action::Confirm;
	return resolution;
}

} // namespace rocksdb_js
