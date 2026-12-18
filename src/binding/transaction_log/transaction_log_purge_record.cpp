#include "transaction_log_purge_record.h"
#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstring>
#include <fstream>
#include <system_error>
#include <vector>
#include "core/encoding.h"
#include "core/platform.h"
#include "transaction_log_file.h"
#include "transaction_log_policy.h"

namespace rocksdb_js {

namespace {

constexpr uint32_t PURGE_RECORD_TOKEN = 0x544C5057; // "TLPW"
constexpr uint8_t PURGE_RECORD_VERSION = 1;
constexpr uint8_t PURGE_RECORD_KNOWN_FLAG = 0x01;
// Written only without KNOWN, which implies it, so a known record stays readable by 2.14.0; that
// release rejects any other flag bit and so reads a tracked-only record as unknown.
constexpr uint8_t PURGE_RECORD_TRACKED_FLAG = 0x02;
constexpr uint32_t PURGE_RECORD_CHECKED_BYTES = TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE - 4;

std::atomic<uint64_t> purgeRecordTempSequence = 0;

uint32_t fnv1a(const char* data, size_t size) {
	uint32_t hash = 2166136261u;
	for (size_t i = 0; i < size; ++i) {
		hash ^= static_cast<uint8_t>(data[i]);
		hash *= 16777619u;
	}
	return hash;
}

uint32_t slotOffset(uint64_t generation) {
	return (generation & 1) ? TRANSACTION_LOG_PURGE_RECORD_SLOT_STRIDE : 0;
}

bool overwriteSlot(const std::filesystem::path& file, uint64_t generation, const char* slot) {
	std::fstream out(file, std::ios::binary | std::ios::in | std::ios::out);
	if (!out.is_open()) {
		return false;
	}
	out.seekp(slotOffset(generation));
	out.write(slot, TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE);
	out.flush();
	bool written = static_cast<bool>(out);
	out.close();
	return written && !out.fail() && syncFile(file);
}

bool createRecordFile(
	const std::filesystem::path& storePath,
	const std::filesystem::path& file,
	const TransactionLogPurgeRecord& record
) {
	auto temp = file;
	temp += ".tmp-" + std::to_string(purgeRecordTempSequence.fetch_add(1, std::memory_order_relaxed));
	std::string image = encodeTransactionLogPurgeRecordImage(record);
	{
		std::ofstream out(temp, std::ios::binary | std::ios::trunc);
		if (!out.is_open()) {
			return false;
		}
		out.write(image.data(), static_cast<std::streamsize>(image.size()));
		out.close();
		if (out.fail()) {
			std::error_code ignored;
			std::filesystem::remove(temp, ignored);
			return false;
		}
	}
	std::error_code renameError;
	if (!syncFile(temp)) {
		std::filesystem::remove(temp, renameError);
		return false;
	}
	std::filesystem::rename(temp, file, renameError);
	if (renameError) {
		std::error_code ignored;
		std::filesystem::remove(temp, ignored);
		return false;
	}
	// A name that cannot be made durable is removed, so the next write creates it again instead of
	// overwriting a slot whose file a crash can still lose: an absent record reads as a store that
	// predates the record. A filesystem without directory sync forfeits the name.
	if (!syncDirectory(storePath, /*allowUnsupported=*/true)) {
		std::error_code ignored;
		std::filesystem::remove(file, ignored);
		return false;
	}
	return true;
}

} // namespace

void encodeTransactionLogPurgeRecordSlot(char* slot, const TransactionLogPurgeRecord& record) {
	std::memset(slot, 0, TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE);
	writeUint32BE(slot, PURGE_RECORD_TOKEN);
	writeUint8(slot + 4, PURGE_RECORD_VERSION);
	writeUint8(slot + 5, record.known ? PURGE_RECORD_KNOWN_FLAG : record.tracked ? PURGE_RECORD_TRACKED_FLAG
																				 : 0);
	writeUint64BE(slot + 8, record.generation);
	writeUint32BE(slot + 16, record.throughSequence);
	writeDoubleBE(slot + 20, record.watermark);
	writeUint32BE(slot + PURGE_RECORD_CHECKED_BYTES, fnv1a(slot, PURGE_RECORD_CHECKED_BYTES));
}

bool decodeTransactionLogPurgeRecordSlot(const char* slot, TransactionLogPurgeRecord& record) {
	if (readUint32BE(slot) != PURGE_RECORD_TOKEN ||
		readUint32BE(slot + PURGE_RECORD_CHECKED_BYTES) != fnv1a(slot, PURGE_RECORD_CHECKED_BYTES) ||
		readUint8(slot + 4) != PURGE_RECORD_VERSION ||
		(readUint8(slot + 5) != 0 && readUint8(slot + 5) != PURGE_RECORD_KNOWN_FLAG &&
			readUint8(slot + 5) != PURGE_RECORD_TRACKED_FLAG) ||
		readUint8(slot + 6) != 0 || readUint8(slot + 7) != 0) {
		return false;
	}
	uint64_t generation = readUint64BE(slot + 8);
	double watermark = readDoubleBE(slot + 20);
	// NaN would compare false against every resume key and read as "nothing purged".
	if (generation == 0 || std::isnan(watermark) || watermark < 0) {
		return false;
	}
	record.known = readUint8(slot + 5) == PURGE_RECORD_KNOWN_FLAG;
	record.tracked = readUint8(slot + 5) != 0;
	record.generation = generation;
	record.throughSequence = readUint32BE(slot + 16);
	record.watermark = watermark;
	return true;
}

TransactionLogPurgeRecordState decodeTransactionLogPurgeRecordImage(
	const char* data, size_t size, TransactionLogPurgeRecord& record, bool* otherSlotDamaged
) {
	TransactionLogPurgeRecord slots[2];
	bool valid[2] = { false, false };
	bool zero[2] = { true, true };
	const uint32_t offsets[2] = { 0, TRANSACTION_LOG_PURGE_RECORD_SLOT_STRIDE };
	for (size_t i = 0; i < 2; ++i) {
		if (size <= offsets[i]) {
			continue;
		}
		const char* slot = data + offsets[i];
		size_t available = std::min<size_t>(size - offsets[i], TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE);
		zero[i] = std::all_of(slot, slot + available, [](char byte) { return byte == 0; });
		if (available == TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE) {
			valid[i] = decodeTransactionLogPurgeRecordSlot(slot, slots[i]);
		}
	}
	if (!valid[0] && !valid[1]) {
		return TransactionLogPurgeRecordState::Corrupt;
	}
	size_t current = !valid[0] || (valid[1] && slots[1].generation > slots[0].generation) ? 1 : 0;
	record = slots[current];
	if (otherSlotDamaged) {
		*otherSlotDamaged = !valid[1 - current] && !zero[1 - current];
	}
	return TransactionLogPurgeRecordState::Valid;
}

std::string encodeTransactionLogPurgeRecordImage(const TransactionLogPurgeRecord& record) {
	std::string image(TRANSACTION_LOG_PURGE_RECORD_FILE_SIZE, '\0');
	encodeTransactionLogPurgeRecordSlot(image.data() + slotOffset(record.generation), record);
	return image;
}

TransactionLogPurgeRecordState readTransactionLogPurgeRecord(
	const std::filesystem::path& storePath, TransactionLogPurgeRecord& record, bool* otherSlotDamaged
) noexcept {
	try {
		auto file = storePath / TRANSACTION_LOG_PURGE_RECORD_NAME;
		std::error_code statusError;
		auto status = std::filesystem::status(file, statusError);
		if (status.type() == std::filesystem::file_type::not_found) {
			return TransactionLogPurgeRecordState::Absent;
		}
		// A read of a directory returns no bytes on some platforms, which would decode as Corrupt.
		if (statusError || status.type() != std::filesystem::file_type::regular) {
			return TransactionLogPurgeRecordState::Unreadable;
		}
		std::ifstream in(file, std::ios::binary | std::ios::in);
		if (!in.is_open()) {
			return TransactionLogPurgeRecordState::Unreadable;
		}
		char image[TRANSACTION_LOG_PURGE_RECORD_FILE_SIZE] = {};
		in.read(image, sizeof(image));
		if (in.bad()) {
			return TransactionLogPurgeRecordState::Unreadable;
		}
		return decodeTransactionLogPurgeRecordImage(image, static_cast<size_t>(in.gcount()), record, otherSlotDamaged);
	} catch (...) {
		return TransactionLogPurgeRecordState::Unreadable;
	}
}

bool writeTransactionLogPurgeRecord(
	const std::filesystem::path& storePath, const TransactionLogPurgeRecord& record
) noexcept {
	try {
		auto file = storePath / TRANSACTION_LOG_PURGE_RECORD_NAME;
		std::error_code existsError;
		bool exists = std::filesystem::exists(file, existsError);
		if (existsError) {
			return false;
		}
		if (!exists) {
			return createRecordFile(storePath, file, record);
		}
		char slot[TRANSACTION_LOG_PURGE_RECORD_SLOT_SIZE];
		encodeTransactionLogPurgeRecordSlot(slot, record);
		return overwriteSlot(file, record.generation, slot);
	} catch (...) {
		return false;
	}
}

void removeTransactionLogStoreDirectory(const std::filesystem::path& storePath, bool keepRecord) {
	if (!std::filesystem::exists(storePath)) {
		return;
	}
	// A store directory that is a link (a symlink, or a junction on Windows) can point at a directory
	// holding files the store never wrote, so only the store's own files are removed there, and then
	// the link.
	bool link = std::filesystem::symlink_status(storePath).type() != std::filesystem::file_type::directory;
	std::vector<std::filesystem::path> others;
	for (const auto& entry : std::filesystem::directory_iterator(storePath)) {
		auto name = entry.path().filename().string();
		if (name == TRANSACTION_LOG_PURGE_RECORD_NAME) {
			continue;
		}
		// Kept by a store that outlives this sweep, and otherwise removed after the segments: without
		// it the next open would apply the database retention to whatever is left or written next.
		if (name == TRANSACTION_LOG_POLICY_RECORD_NAME) {
			continue;
		}
		// A record an open is staging for that store, which it renames into place next.
		if (keepRecord && isTransactionLogPolicyFile(name)) {
			continue;
		}
		uint32_t sequence = 0;
		if (link && (entry.symlink_status().type() != std::filesystem::file_type::regular || (!parseTransactionLogSegmentName(name, sequence) && name != "txn.state" && name.rfind(TRANSACTION_LOG_PURGE_RECORD_NAME ".tmp-", 0) != 0 && !isTransactionLogPolicyFile(name)))) {
			continue;
		}
		others.push_back(entry.path());
	}
	for (const auto& other : others) {
		std::filesystem::remove_all(other);
	}
	if (keepRecord) {
		return;
	}
	auto policyPath = storePath / TRANSACTION_LOG_POLICY_RECORD_NAME;
	if (!link || std::filesystem::symlink_status(policyPath).type() == std::filesystem::file_type::regular) {
		std::filesystem::remove(policyPath);
	}
	std::filesystem::remove(storePath / TRANSACTION_LOG_PURGE_RECORD_NAME);
	std::error_code rmdirError;
	std::filesystem::remove(storePath, rmdirError);
	if (rmdirError) {
		// Something appeared after the sweep (a concurrent open, a delete-pending file on Windows), so
		// the directory outlives its record: put back an unknown one, best effort.
		TransactionLogPurgeRecord unknown;
		unknown.generation = 1;
		writeTransactionLogPurgeRecord(storePath, unknown);
		throw std::filesystem::filesystem_error("Failed to remove transaction log store directory", storePath, rmdirError);
	}
}

} // namespace rocksdb_js
