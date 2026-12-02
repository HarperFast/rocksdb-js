#include <cerrno>
#include <charconv>
#include <cmath>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>
#include "core/test_seam.h"
#include "core/encoding.h"
#include "core/platform.h"
#include "napi/global_events.h"
#include "transaction_log_entry.h"
#include "transaction_log_file.h"
#include "transaction_log_recovery.h"

// include platform-specific implementation
#ifdef PLATFORM_WINDOWS
	#include "transaction_log_file_windows.cpp"
#else
	#include "transaction_log_file_posix.cpp"
#endif

namespace rocksdb_js {

namespace {

std::chrono::milliseconds transactionLogRecoveryScanBudget() {
	static const std::chrono::milliseconds budget(parseDurationMs(
		::getenv("ROCKSDB_JS_TRANSACTION_LOG_RECOVERY_SCAN_MS"),
		/*defaultMs=*/2000,
		/*maxMs=*/24ULL * 60ULL * 60ULL * 1000ULL
	));
	return budget;
}

} // namespace

bool parseTransactionLogSegmentName(const std::string& filename, uint32_t& sequenceNumber) {
	constexpr std::string_view extension = ".txnlog";
	if (filename.size() <= extension.size() ||
		filename.compare(filename.size() - extension.size(), extension.size(), extension) != 0) {
		return false;
	}
	const char* first = filename.data();
	const char* last = first + (filename.size() - extension.size());
	if (first == last || (last - first > 1 && *first == '0')) {
		return false;
	}
	uint64_t parsed = 0;
	auto [stop, error] = std::from_chars(first, last, parsed);
	if (stop != last || error != std::errc() || parsed == 0 ||
		parsed > std::numeric_limits<uint32_t>::max()) {
		return false;
	}
	sequenceNumber = static_cast<uint32_t>(parsed);
	return true;
}

std::filesystem::path transactionLogAppendBoundaryMarkerPath(
	const std::filesystem::path& logPath
) {
	auto storePath = logPath.parent_path();
	auto markerRoot = storePath.parent_path() / ".append-boundaries" / storePath.filename();
	return markerRoot / (logPath.filename().string() + ".boundary");
}

std::string unsupportedVersionMessage(const std::filesystem::path& logPath, unsigned version) {
	return "Transaction log segment " + logPath.string() + " has format version " + std::to_string(version) +
		", which this build cannot read; it was written by a newer release of rocksdb-js";
}

bool checkTransactionLogSegmentVersion(const std::filesystem::path& logPath) {
	std::ifstream in(logPath, std::ios::binary);
	char header[TRANSACTION_LOG_FILE_HEADER_SIZE];
	in.read(header, sizeof(header));
	const auto headerBytes = in.gcount();
	if (headerBytes < TRANSACTION_LOG_FILE_HEADER_SIZE || readUint32BE(header) != TRANSACTION_LOG_TOKEN) {
		return false;
	}
	uint8_t version = readUint8(header + 4);
	if (version > TRANSACTION_LOG_FORMAT_VERSION) {
		throw TransactionLogVersionException(unsupportedVersionMessage(logPath, version));
	}
	return version == TRANSACTION_LOG_FORMAT_VERSION;
}

uint32_t readTransactionLogAppendBoundaryMarker(const std::filesystem::path& logPath) {
	auto markerPath = transactionLogAppendBoundaryMarkerPath(logPath);
	std::error_code existsError;
	if (!std::filesystem::exists(markerPath, existsError)) {
		if (existsError) {
			throw rocksdb_js::TransactionLogAppendBoundaryException(
				"Failed to inspect transaction log append-boundary marker: " + markerPath.string()
			);
		}
		return 0;
	}

	char bytes[TRANSACTION_LOG_APPEND_BOUNDARY_MARKER_SIZE];
	std::ifstream marker(markerPath, std::ios::binary | std::ios::in);
	marker.read(bytes, sizeof(bytes));
	if (!marker || marker.peek() != std::ifstream::traits_type::eof()) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Invalid transaction log append-boundary marker: " + markerPath.string()
		);
	}
	uint32_t token = readUint32BE(bytes);
	uint32_t boundary = readUint32BE(bytes + 4);
	uint32_t boundaryComplement = readUint32BE(bytes + 8);
	if (token != TRANSACTION_LOG_APPEND_BOUNDARY_MARKER_TOKEN ||
		boundaryComplement != ~boundary) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Corrupt transaction log append-boundary marker: " + markerPath.string()
		);
	}
	if (boundary != 0 && boundary < TRANSACTION_LOG_FILE_HEADER_SIZE) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Invalid transaction log append boundary " + std::to_string(boundary) +
			" for " + logPath.string()
		);
	}
	return boundary;
}

std::atomic<bool> TransactionLogFile::madvColdUnsupported{ false };

std::atomic<int64_t> MemoryMap::liveCount{ 0 };

#ifdef ROCKSDB_JS_NATIVE_TESTS
std::atomic<int64_t> TransactionLogFile::forcedBytesLandedForTests{ INT64_MIN };
std::atomic<bool> TransactionLogFile::forceMapFailureForTests{ false };

void TransactionLogFile::resetAdviseColdSupportForTests() {
	madvColdUnsupported.store(false, std::memory_order_relaxed);
}
#endif

TransactionLogFile::~TransactionLogFile() {
	this->close();
}

bool TransactionLogFile::removeFile() {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	return this->removeFileLocked();
}

std::error_code TransactionLogFile::getLastRemoveError() {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	return this->lastRemoveError;
}

void TransactionLogFile::downgradeMapToFrozen() {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	if (this->memoryMap) {
		this->publishReadableExtentLocked();
		// The file is no longer the current (actively-written) log, so drop the
		// strong reference. Keep a weak handle for handout dedup; the mapping now
		// lives exactly as long as the JS external buffer (if any reader mapped it
		// while it was current) — once that is released, it is unmapped instead of
		// staying pinned for the life of this TransactionLogFile.
		this->frozenMapCache = this->memoryMap;
		this->memoryMap.reset();
	}
}

std::chrono::system_clock::time_point TransactionLogFile::getLastWriteTime() {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	// Check if file exists first to avoid exceptions from deleted files
	if (!std::filesystem::exists(this->path)) {
		throw std::filesystem::filesystem_error(
			"File does not exist",
			this->path,
			std::make_error_code(std::errc::no_such_file_or_directory)
		);
	}
	try {
		auto mtime = std::filesystem::last_write_time(this->path);
		return convertFileTimeToSystemTime(mtime);
	} catch (const std::filesystem::filesystem_error&) {
		// Re-throw filesystem errors as-is
		throw;
	} catch (const std::exception& e) {
		// Convert other standard exceptions to filesystem_error
		throw std::filesystem::filesystem_error(
			std::string("Failed to get last write time: ") + e.what(),
			this->path,
			std::make_error_code(std::errc::io_error)
		);
	} catch (...) {
		// Convert any other exception to filesystem_error
		throw std::filesystem::filesystem_error(
			"Unknown error getting last write time",
			this->path,
			std::make_error_code(std::errc::io_error)
		);
	}
}

void TransactionLogFile::open(const double latestTimestamp) {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	try {
		(void)this->openLocked(latestTimestamp);
	} catch (...) {
		// A rejected file must not keep its handle — or, on Windows, the mapping
		// openFile()'s index scan created — or retain an unvalidated extent that a
		// later caller could mistake for a successfully opened segment.
		this->closeLocked();
		this->size.store(0, std::memory_order_relaxed);
		throw;
	}
}

bool TransactionLogFile::openExisting(const double latestTimestamp) {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	try {
		return this->openLocked(latestTimestamp, false);
	} catch (...) {
		this->closeLocked();
		this->size.store(0, std::memory_order_relaxed);
		throw;
	}
}

bool TransactionLogFile::openLocked(const double latestTimestamp, bool createIfMissing) {
	// A creating writer publishes its append marker before its segment. A read
	// probe must first atomically open the existing segment, or it could create a
	// marker for a pathname that purge removed between discovery and this call.
	if (createIfMissing && this->appendBoundaryMarkerEnabled) {
		this->ensureAppendBoundaryMarker();
	}
	if (!this->openFile(createIfMissing)) {
		return false;
	}
	if (!createIfMissing && this->appendBoundaryMarkerEnabled) {
		this->ensureAppendBoundaryMarker();
	}
	uint32_t physicalExtent = this->size.load(std::memory_order_relaxed);
	uint32_t retiredBoundary = this->retiredAppendBoundary.load(std::memory_order_relaxed);
	if (retiredBoundary > physicalExtent) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Transaction log append boundary exceeds physical extent: " + this->path.string()
		);
	}

	// Cache the file's effective last-write time now, once, so writeBatch can
	// check the maxAgeThreshold without a stat() syscall on every commit.
	if (this->size == 0) {
		this->fileLastWriteTime.store(std::chrono::system_clock::now(), std::memory_order_relaxed);
	} else {
		try {
			this->fileLastWriteTime.store(convertFileTimeToSystemTime(std::filesystem::last_write_time(this->path)), std::memory_order_relaxed);
		} catch (...) {
			this->fileLastWriteTime.store(std::chrono::system_clock::now(), std::memory_order_relaxed);
		}
	}

	// read the file header
	char buffer[TRANSACTION_LOG_FILE_HEADER_SIZE];
	if (this->size == 0 && this->readOnly) {
		// nothing readable, and initializing the header is the writer's job
		throw rocksdb_js::TransactionLogFormatException(
			"File is too small to be a valid transaction log file: " + this->path.string()
		);
	}
	if (this->size == 0) {
		// file is empty, initialize it
		DEBUG_LOG("%p TransactionLogFile::open Initializing empty file: %s (timestamp=%f)\n", this, this->path.string().c_str(), latestTimestamp);
		writeUint32BE(buffer, TRANSACTION_LOG_TOKEN);
		writeUint8(buffer + 4, this->version);
		this->timestamp = latestTimestamp;
		writeDoubleBE(buffer + TRANSACTION_LOG_FILE_TIMESTAMP_POSITION, this->timestamp);

		// A header that lands short leaves a size in (0, HEADER_SIZE), which fails
		// the "too small" check below on every future open — freeing disk space
		// would not heal it — so discard the file instead.
		int64_t headerBytes = this->writeToFile(buffer, TRANSACTION_LOG_FILE_HEADER_SIZE);
		if (headerBytes != static_cast<int64_t>(TRANSACTION_LOG_FILE_HEADER_SIZE)) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Failed to write file header: %s (wrote=%lld)\n",
				this, this->path.string().c_str(), static_cast<long long>(headerBytes));
			this->removeFileLocked();
			throw rocksdb_js::DBException("Failed to write transaction log file header: " + this->path.string());
		}
		this->size = TRANSACTION_LOG_FILE_HEADER_SIZE;
		this->appendMaxKey = 0;
		this->appendMaxExact = true;
	} else if (this->size < TRANSACTION_LOG_FILE_HEADER_SIZE) {
		DEBUG_LOG("%p TransactionLogFile::open ERROR: File is too small to be a valid transaction log file: %s\n", this, this->path.string().c_str());
		throw rocksdb_js::TransactionLogFormatException("File is too small to be a valid transaction log file: " + this->path.string());
	} else {
		// try to read the token and version from the log file
		int64_t result = this->readFromFile(buffer, TRANSACTION_LOG_FILE_HEADER_SIZE, 0);
		if (result < 0) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Failed to read version from file: %s\n", this, this->path.string().c_str());
			throw rocksdb_js::DBException("Failed to read version from file: " + this->path.string());
		}

		// token
		uint32_t token = readUint32BE(buffer);
		if (token != TRANSACTION_LOG_TOKEN) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Invalid transaction log file: %s\n", this, this->path.string().c_str());
			throw rocksdb_js::TransactionLogFormatException("Invalid transaction log file: " + this->path.string());
		}

		// version
		result = this->readFromFile(buffer, 1, 4);
		if (result < 0) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Failed to read version from file: %s\n", this, this->path.string().c_str());
			throw rocksdb_js::DBException("Failed to read version from file: " + this->path.string());
		}
		// Validated before it is stored: a refused file object can be reused to create the segment
		// later, and must then write the current version.
		uint8_t version = readUint8(buffer);
		if (version != TRANSACTION_LOG_FORMAT_VERSION) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Unsupported transaction log file version: %s\n", this, this->path.string().c_str());
			if (version > TRANSACTION_LOG_FORMAT_VERSION) {
				throw rocksdb_js::TransactionLogVersionException(unsupportedVersionMessage(this->path, version));
			}
			throw rocksdb_js::TransactionLogFormatException(
				"Invalid transaction log file version " + std::to_string(version) + ": " + this->path.string()
			);
		}
		this->version = version;

		// file timestamp
		result = this->readFromFile(buffer, 8, 5);
		if (result < 0) {
			DEBUG_LOG("%p TransactionLogFile::open ERROR: Failed to read file timestamp from file: %s\n", this, this->path.string().c_str());
			throw rocksdb_js::DBException("Failed to read file timestamp from file: " + this->path.string());
		}
		this->timestamp = readDoubleBE(buffer);

		DEBUG_LOG("%p TransactionLogFile::open Opened file %s (size=%zu, version=%u, timestamp=%f)\n",
			this, this->path.string().c_str(), this->size.load(std::memory_order_relaxed), this->version, this->timestamp);
	}

	if (retiredBoundary > 0) {
		this->size.store(retiredBoundary, std::memory_order_relaxed);
		this->appendBoundaryLost.store(true, std::memory_order_relaxed);
		this->publishReadableExtentLocked();
	}
	return true;
}

void TransactionLogFile::loadAppendBoundaryMarkerReadOnly() {
	// readTransactionLogAppendBoundaryMarker returns 0 for an absent marker and
	// fails closed on a stat error, so it needs no exists() gate.
	try {
		this->retiredAppendBoundary.store(
			readTransactionLogAppendBoundaryMarker(this->path), std::memory_order_relaxed
		);
	} catch (const TransactionLogAppendBoundaryException&) {
		// A marker whose segment is gone belongs to a generation this reader
		// cannot see; anything else is a marker it must not read past.
		if (std::filesystem::exists(this->path)) {
			throw;
		}
	}
}

void TransactionLogFile::persistAppendBoundaryRetirement() {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	if (this->readOnly) {
		// The marker tree belongs to the writer, which may be live in another
		// process (invariant 19). A reader has nothing to retire — it never
		// appends — so reaching here is a caller bug, not a recoverable state.
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Cannot retire a read-only transaction log segment: " + this->path.string()
		);
	}
	if (!this->appendBoundaryMarkerEnabled) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Cannot persist append-boundary retirement for unmanaged transaction log: " +
			this->path.string()
		);
	}
	uint32_t boundary = this->size.load(std::memory_order_relaxed);
	if (boundary < TRANSACTION_LOG_FILE_HEADER_SIZE) {
		throw rocksdb_js::TransactionLogAppendBoundaryException(
			"Cannot persist invalid transaction log append boundary for: " + this->path.string()
		);
	}
	this->writeAppendBoundaryMarker(boundary);
	this->retiredAppendBoundary.store(boundary, std::memory_order_relaxed);
}

bool TransactionLogFile::readBytes(uint32_t offset, void* dest, uint32_t n) {
	auto* out = static_cast<char*>(dest);
	uint32_t remaining = n;
	uint32_t at = offset;
	while (remaining > 0) {
#ifdef PLATFORM_POSIX
		errno = 0;
#endif
		int64_t got = this->readFromFile(out, remaining, static_cast<int64_t>(at));
		if (got < 0) {
#ifdef PLATFORM_POSIX
			if (errno == EINTR) {
				continue;
			}
#endif
			return false;
		}
		if (got == 0) {
			return false;
		}
		out += got;
		at += static_cast<uint32_t>(got);
		remaining -= static_cast<uint32_t>(got);
	}
	return true;
}

RecoveryScan TransactionLogFile::scanRecoveryLocked(
	double plausibleBound,
	std::optional<std::chrono::steady_clock::time_point> deadline
) {
	uint32_t fileSize = this->size.load(std::memory_order_relaxed);
	return scanTransactionLogForRecovery(
		fileSize,
		[](void* context, uint32_t offset, void* dest, uint32_t n) {
			return static_cast<TransactionLogFile*>(context)->readBytes(offset, dest, n);
		},
		this,
		plausibleBound,
		deadline
	);
}

uint32_t TransactionLogFile::scanForLastCompleteTransactionEnd() {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);

	if (this->version != 1) {
		return 0;
	}

	uint32_t fileSize = this->size.load(std::memory_order_relaxed);
	if (fileSize <= TRANSACTION_LOG_FILE_HEADER_SIZE) {
		return 0; // header-only or empty: no transactions at all
	}

	RecoveryScan scan;
	try {
		scan = this->scanRecoveryLocked();
	} catch (const DBException& error) {
		throw DBException(std::string(error.what()) + ": " + this->path.string());
	}
	this->lastCompleteTransactionEnd.store(scan.lastCompleteTransactionEnd, std::memory_order_relaxed);
	this->lastValidEnd.store(scan.validEnd, std::memory_order_relaxed);
	return scan.lastCompleteTransactionEnd;
}

TransactionLogFile::MaxEntryScan TransactionLogFile::scanMaxEntryTimestamp(
	double plausibleBound,
	std::optional<std::chrono::steady_clock::time_point> deadline
) {
	// openFile()'s index scan shortens the append-owned `size` to the first
	// zero-timestamp word, which would hide any suffix past it.
	RecoveryScan scan = scanTransactionLogForFloor(
		this->path,
		this->retiredAppendBoundary.load(std::memory_order_relaxed),
		plausibleBound,
		deadline
	);

	MaxEntryScan result;
	result.maxTimestamp = scan.maxTimestamp;
	result.maxImplausibleTimestamp = scan.maxImplausibleTimestamp;
	result.kind = scan.kind;
	result.validEnd = scan.validEnd;
	result.scannedBytes = scan.bytesRead;
	return result;
}

bool TransactionLogFile::knownMaxEntryKey(double& maxKey) {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	if (this->appendMaxExact) {
		maxKey = this->appendMaxKey;
		return true;
	}
	// Appends only grow `size`, so an unchanged size means nothing was appended since the scan.
	if (this->maxKeyScanned &&
		(this->scannedExtent == 0 || this->scannedExtent == this->size.load(std::memory_order_relaxed))) {
		maxKey = this->scannedMaxKey;
		return true;
	}
	return false;
}

void TransactionLogFile::recordScannedMaxKey(double maxKey, uint32_t extent) {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	this->scannedMaxKey = maxKey;
	this->scannedExtent = extent;
	this->maxKeyScanned = true;
}

void TransactionLogFile::recoverTail(uint32_t protectedPosition) {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);

	if (this->version != 1) {
		return;
	}

	uint32_t fileSize = this->size.load(std::memory_order_relaxed);
	if (fileSize <= TRANSACTION_LOG_FILE_HEADER_SIZE) {
		return; // header-only or empty: nothing to recover
	}

	RecoveryScan scan;
	try {
		scan = this->scanRecoveryLocked(
			std::numeric_limits<double>::infinity(),
			std::chrono::steady_clock::now() + transactionLogRecoveryScanBudget()
		);
	} catch (const DBException& error) {
		throw DBException(std::string(error.what()) + ": " + this->path.string());
	}
	// Publish the complete-transaction boundary from this same scan so the store can
	// seed its committed watermark without re-reading the file.
	this->lastCompleteTransactionEnd.store(scan.lastCompleteTransactionEnd, std::memory_order_relaxed);
	this->lastValidEnd.store(scan.validEnd, std::memory_order_relaxed);
	switch (scan.kind) {
		case RecoveryScan::Kind::Clean:
#ifdef PLATFORM_POSIX
			if (scan.validEnd < fileSize) {
				// scanRecoveryLocked() proved the whole suffix zero. A POSIX fd is
				// O_APPEND, so leave none of that copied Windows padding behind:
				// the next acknowledged entry would otherwise land after the marker
				// and be invisible to every reader.
				if (!this->truncateFile(scan.validEnd)) {
					throw DBException(
						"Failed to durably normalize zero-padded transaction log before append: " +
						this->path.string()
					);
				}
				this->size.store(scan.validEnd, std::memory_order_relaxed);
				if (this->lastFlushedSize > scan.validEnd) {
					this->lastFlushedSize = scan.validEnd;
				}
				this->resetTimestampIndex();
			}
#endif
			this->discardUnclosedTransaction(scan, scan.validEnd, protectedPosition);
			return;

		case RecoveryScan::Kind::MidFileCorruption: {
			// A generic framing break can be left for the reader's resync protocol,
			// but a zero end-of-entries marker is different: an O_APPEND write after
			// it is invisible. scanRecoveryLocked() reaches Clean at such a marker
			// only after proving the entire suffix zero, so this unproved marker must
			// reject a writable open rather than merely warn and append past it.
			char marker[sizeof(double)];
			if (!this->readBytes(scan.validEnd, marker, sizeof(marker))) {
				throw DBException(
					"Failed to reread transaction-log recovery break: " + this->path.string()
				);
			}
			if (readDoubleBE(marker) == 0) {
				throw DBException(
					"Cannot prove that bytes after a transaction-log end marker are zero; "
					"refusing writable open before append: " +
					this->path.string()
				);
			}
			// Leave the file intact: entries are still framed after the break, so
			// truncating would discard committed/replicated transactions. Surface
			// it so an operator can repair the file; the reader's per-entry bounds
			// checks refuse to return the broken frame.
			DEBUG_LOG("%p TransactionLogFile::recoverTail Mid-file corruption at offset %u in %s (size=%u), leaving intact\n",
				this, scan.validEnd, this->path.string().c_str(), fileSize);

			std::ostringstream msg;
			msg << "Transaction log " << this->path.string()
				<< " has a framing break at offset " << std::hex << scan.validEnd << std::dec
				<< " with " << (fileSize - scan.validEnd)
				<< " byte(s) of further data; leaving it intact to avoid discarding committed entries. "
				   "Reads past this point will fail until the file is repaired.";
			DEBUG_LOG("%p TransactionLogFile::recoverTail WARNING: %s\n", this, msg.str().c_str());
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));

			return;
		}

		case RecoveryScan::Kind::Incomplete:
			throw DBException(
				"Timed out proving transaction-log recovery before append "
				"(ROCKSDB_JS_TRANSACTION_LOG_RECOVERY_SCAN_MS=" +
				std::to_string(transactionLogRecoveryScanBudget().count()) + "ms): " +
				this->path.string()
			);

		case RecoveryScan::Kind::TruncateTail:
			if (scan.validEnd >= fileSize) {
				return;
			}
			if (scan.validEnd < protectedPosition) {
				std::ostringstream msg;
				msg << "Transaction log " << this->path.string()
					<< " has a torn tail before the flushed position " << protectedPosition
					<< "; leaving it intact to preserve durable log history.";
				DEBUG_LOG("%p TransactionLogFile::recoverTail WARNING: %s\n", this, msg.str().c_str());
				emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
				return;
			}
			DEBUG_LOG("%p TransactionLogFile::recoverTail Torn tail in %s: truncating %u -> %u bytes\n",
				this, this->path.string().c_str(), fileSize, scan.validEnd);
			bool wasRetired = this->appendBoundaryLost.load(std::memory_order_relaxed);
			bool repaired = this->truncateFile(scan.validEnd) ||
				this->zeroTailLocked(scan.validEnd, fileSize);
			// A zero-fill that could not finish retires the segment instead.
			// That is the same boundary move as a repair and owes the same
			// bookkeeping — the pre-recovery index in particular still maps
			// timestamps into the discarded range.
			bool retired = !repaired && !wasRetired &&
				this->appendBoundaryLost.load(std::memory_order_relaxed);
			if (repaired || retired) {
				// A retired segment cannot erase anything, so its logical
				// boundary — the marker, which is what readers, purge counting,
				// backups and strict validation all use (invariant 5) — is the
				// only eraser it has. Retire at the last complete transaction
				// rather than at the framing end, or the unclosed prefix left
				// here is glued onto the next segment's first batch by that
				// batch's flag, merging two source transactions into one
				// (invariant 14, which spans rotations).
				uint32_t newSize = retired
					? this->unclosedTransactionBoundary(scan, scan.validEnd, protectedPosition)
					: scan.validEnd;
				this->size.store(newSize, std::memory_order_relaxed);
				this->publishReadableExtentLocked();
				if (this->lastFlushedSize > newSize) {
					this->lastFlushedSize = newSize;
				}
				this->resetTimestampIndex();

				std::ostringstream msg;
				msg << "Transaction log " << this->path.string()
					<< " had a torn tail; dropped " << (fileSize - newSize)
					<< " byte(s) back to the last valid entry (new size=" << newSize << ")";
				if (retired) {
					msg << ", and could not be made appendable again: the segment is retired and the "
						   "store will rotate to a new one";
				}
				msg << ".";
				DEBUG_LOG("%p TransactionLogFile::recoverTail WARNING: %s\n", this, msg.str().c_str());
				emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));

				// The partial bytes are gone; whole entries of the same interrupted
				// batch can still precede them.
				if (repaired) {
					this->discardUnclosedTransaction(scan, scan.validEnd, protectedPosition);
				}
			} else {
				DEBUG_LOG("%p TransactionLogFile::recoverTail Truncate failed (or unsupported on this platform) for %s\n",
					this, this->path.string().c_str());
			}
			return;
	}
}

uint32_t TransactionLogFile::unclosedTransactionBoundary(
	const RecoveryScan& scan, uint32_t entriesEnd, uint32_t protectedPosition
) {
	uint32_t boundary = scan.lastCompleteTransactionEnd;
	if (entriesEnd <= boundary) {
		return entriesEnd; // the file ends on a transaction boundary
	}
	if (boundary < protectedPosition) {
		std::ostringstream msg;
		msg << "Transaction log " << this->path.string()
			<< " has an unclosed transaction crossing the flushed position " << protectedPosition
			<< "; leaving it intact to preserve durable log history.";
		DEBUG_LOG("%p TransactionLogFile::unclosedTransactionBoundary WARNING: %s\n",
			this, msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		return entriesEnd;
	}

	// A zero boundary means no entry in this file closed a transaction. Either the
	// whole file is the tail of a batch that began in an earlier one, or it predates
	// the last-entry flag entirely — neither is safe to discard from here, so leave
	// the bytes and let the store fall back to seeding its watermark from an older
	// file. A non-zero boundary is the proof that this writer sets the flag.
	if (boundary == 0) {
		DEBUG_LOG("%p TransactionLogFile::unclosedTransactionBoundary No closed transaction in %s; leaving %u trailing entries intact\n",
			this, this->path.string().c_str(), scan.unclosedTailEntries);
		return entriesEnd;
	}

	if (!scan.unclosedTailIsOneTransaction) {
		std::ostringstream msg;
		msg << "Transaction log " << this->path.string() << " ends with " << scan.unclosedTailEntries
			<< " unflagged entries spanning more than one timestamp after offset " << boundary
			<< "; leaving them intact rather than discarding what may be complete transactions "
			   "written before the last-entry flag existed.";
		DEBUG_LOG("%p TransactionLogFile::unclosedTransactionBoundary WARNING: %s\n", this, msg.str().c_str());
		emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		return entriesEnd;
	}

	return boundary;
}

void TransactionLogFile::discardUnclosedTransaction(
	const RecoveryScan& scan, uint32_t entriesEnd, uint32_t protectedPosition
) {
	uint32_t boundary = this->unclosedTransactionBoundary(scan, entriesEnd, protectedPosition);
	if (boundary >= entriesEnd) {
		return;
	}

	// The trailing run is one transaction whose final entry never reached disk, so
	// its RocksDB commit never ran either: writeBatch() completes before
	// Transaction::Commit() in every commit path, and both lanes of the commit
	// thread preserve dispatch order, so an interrupted log write is always the
	// newest thing in the log and nothing durable depends on it. Dropping it is what
	// keeps the "a log never holds an unclosed transaction" invariant enforceable
	// rather than merely observed by the watermark: the bytes cannot later be
	// swallowed into the next batch's group by that batch's flag.
	// An erase that fails can still have retired the segment (the Windows
	// zero-fill drops `size` to the boundary and refuses further appends rather
	// than leaving a premature end-of-entries marker above live bytes). That is
	// the same boundary move and owes the same bookkeeping — the pre-recovery
	// index in particular still maps timestamps into the discarded range, and a
	// query through it would start past the end and return nothing.
	bool wasRetired = this->appendBoundaryLost.load(std::memory_order_relaxed);
	bool erased = this->eraseTail(boundary, entriesEnd);
	bool retired = !erased && !wasRetired &&
		this->appendBoundaryLost.load(std::memory_order_relaxed);
	if (!erased && !retired) {
		DEBUG_LOG("%p TransactionLogFile::discardUnclosedTransaction Erase failed (or unsupported on this platform) for %s\n",
			this, this->path.string().c_str());
		return;
	}

	this->size.store(boundary, std::memory_order_relaxed);
	this->publishReadableExtentLocked();
	if (this->lastFlushedSize > boundary) {
		this->lastFlushedSize = boundary;
	}
	this->resetTimestampIndex();

	std::ostringstream msg;
	msg << "Transaction log " << this->path.string() << " ended mid-transaction; dropped "
		<< scan.unclosedTailEntries << " entry(s) (" << (entriesEnd - boundary)
		<< " bytes) of a transaction that never closed, back to the last complete transaction (new size="
		<< boundary << ")";
	if (retired) {
		msg << ", and could not be made appendable again: the segment is retired and the store "
			   "will rotate to a new one";
	}
	msg << ".";
	DEBUG_LOG("%p TransactionLogFile::discardUnclosedTransaction WARNING: %s\n", this, msg.str().c_str());
	emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
}

void TransactionLogFile::resetTimestampIndex() {
	std::lock_guard<std::mutex> indexLock(this->indexMutex);
	this->positionByTimestampIndex.clear();
	this->lastIndexedPosition = TRANSACTION_LOG_FILE_TIMESTAMP_POSITION;
	this->resyncSearchedExtent = 0;
	this->minOutOfOrderTimestamp = std::numeric_limits<double>::infinity();
	this->lastOutOfOrderEnd = 0;
	this->lastIndexedBatchEnd = TRANSACTION_LOG_FILE_HEADER_SIZE;
	this->batchEndBeforeIndexedBreak = 0;
	this->lastIndexedBreak = 0;
}

uint32_t TransactionLogFile::countEntries() const {
	// Counting must never abort a purge, so swallow every failure (I/O errors and
	// a std::bad_alloc from the whole-file buffer below) and report 0.
	try {
		std::error_code ec;
		auto onDiskSize = std::filesystem::file_size(this->path, ec);
		if (ec || onDiskSize <= TRANSACTION_LOG_FILE_HEADER_SIZE) {
			// missing, empty, or header-only: no entries
			return 0;
		}
		if (onDiskSize > std::numeric_limits<uint32_t>::max()) {
			// transaction log files are bounded well under 4 GiB; refuse an absurd size
			DEBUG_LOG("%p TransactionLogFile::countEntries File too large to count: %s (size=%llu)\n",
				this, this->path.string().c_str(), static_cast<unsigned long long>(onDiskSize));
			return 0;
		}

		auto fileSize = static_cast<uint32_t>(onDiskSize);
		uint32_t retiredBoundary = this->retiredAppendBoundary.load(std::memory_order_relaxed);
		if (retiredBoundary > 0) {
			fileSize = std::min(fileSize, retiredBoundary);
		}
		std::vector<char> buffer(fileSize);

		// Read through a fresh handle rather than this->fd: old purgeable files are
		// never opened (only the current sequence file is), and the read must work
		// regardless. POSIX/Windows both share read access, so this is safe even when
		// the file is concurrently open.
		std::ifstream stream(this->path, std::ios::binary);
		if (!stream) {
			DEBUG_LOG("%p TransactionLogFile::countEntries Failed to open file for counting: %s\n",
				this, this->path.string().c_str());
			return 0;
		}
		stream.read(buffer.data(), fileSize);
		auto bytesRead = stream.gcount();
		if (bytesRead < 0) {
			return 0;
		}
		if (static_cast<uint32_t>(bytesRead) != fileSize) {
			// short read (e.g. the file shrank); count only what we actually read
			DEBUG_LOG("%p TransactionLogFile::countEntries Short read while counting: %s (read=%lld, size=%u)\n",
				this, this->path.string().c_str(), static_cast<long long>(bytesRead), fileSize);
			fileSize = static_cast<uint32_t>(bytesRead);
		}

		return countTransactionLogEntries(buffer.data(), fileSize);
	} catch (...) {
		DEBUG_LOG("%p TransactionLogFile::countEntries Failed to count entries: %s\n",
			this, this->path.string().c_str());
		return 0;
	}
}

uint32_t TransactionLogFile::writeEntries(TransactionLogEntryBatch& batch, const uint32_t maxFileSize, double latestTimestamp) {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	if (!this->isOpen()) {
		try {
			this->openLocked(latestTimestamp);
		} catch (const TransactionLogVersionException&) {
			// Not an open failure to rotate past: appending after a newer-format segment would
			// put older-format segments above it.
			this->closeLocked();
			this->size.store(0, std::memory_order_relaxed);
			throw;
		} catch (const std::exception& e) {
			this->closeLocked();
			this->size.store(0, std::memory_order_relaxed);
			throw TransactionLogOpenException(e.what());
		} catch (...) {
			this->closeLocked();
			this->size.store(0, std::memory_order_relaxed);
			throw;
		}
#ifdef ROCKSDB_JS_NATIVE_TESTS
		if (this->afterLazyOpenForTests) {
			this->afterLazyOpenForTests();
		}
#endif
	}
	DEBUG_LOG("%p TransactionLogFile::writeEntries Writing batch with %zu entries, current entry index=%zu (timestamp=%f, maxFileSize=%u, currentSize=%u)\n",
		this, batch.entries.size(), batch.currentEntryIndex, batch.timestamp, maxFileSize, this->size.load(std::memory_order_relaxed));

	// Mark that appends are now occurring on this file (regardless of format version), so a concurrent
	// reader's index build will no longer treat a transiently-zero (not-yet-visible) entry as
	// end-of-file and truncate this->size (see findPositionByTimestamp and hasAppendedSinceOpen). Set
	// before writing so a reader racing this first append observes it (it is read after this->size).
	this->hasAppendedSinceOpen.store(true);

	// branch based on file format version
	if (this->version == 1) {
		return this->writeEntriesV1(batch, maxFileSize);
	} else {
		DEBUG_LOG("%p TransactionLogFile::writeEntries Unsupported transaction log file version: %s\n", this, this->path.string().c_str());
		throw rocksdb_js::DBException("Unsupported transaction log file version: " + std::to_string(this->version));
	}
}

uint32_t TransactionLogFile::writeEntriesV1(TransactionLogEntryBatch& batch, const uint32_t maxFileSize) {
	if (this->appendBoundaryLost.load(std::memory_order_relaxed)) {
		DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 Append boundary lost, refusing write: %s\n",
			this, this->path.string().c_str());
		throw rocksdb_js::DBException(
			"Transaction log segment has a retired append boundary: " + this->path.string()
		);
	}

	uint64_t totalSizeToWrite = 0;
	for (size_t i = batch.currentEntryIndex; i < batch.entries.size(); ++i) {
		totalSizeToWrite += batch.entries[i]->size;
	}
	uint32_t numEntriesToWrite = static_cast<uint32_t>(batch.entries.size() - batch.currentEntryIndex);
	uint32_t currentSize = this->size.load(std::memory_order_relaxed);
	if (totalSizeToWrite > std::numeric_limits<uint32_t>::max() - currentSize) {
		throw rocksdb_js::DBException("Transaction log batch exceeds the maximum supported file size: " + this->path.string());
	}

	if (numEntriesToWrite == 0 ||
		(this->readerCapacity > 0 && currentSize + totalSizeToWrite > this->readerCapacity) ||
		(maxFileSize > 0 && currentSize > TRANSACTION_LOG_FILE_HEADER_SIZE &&
			(currentSize >= maxFileSize ||
				totalSizeToWrite > static_cast<uint64_t>(maxFileSize - currentSize)))) {
		DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 Batch is empty or exceeds segment capacity (entries=%u, bytes=%llu, size=%u, readerCapacity=%u, maxFileSize=%u)\n",
			this, numEntriesToWrite, static_cast<unsigned long long>(totalSizeToWrite),
			currentSize, this->readerCapacity, maxFileSize);
		return 0;
	}

	DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 Writing %u entries to file (%llu bytes)\n",
		this, numEntriesToWrite, static_cast<unsigned long long>(totalSizeToWrite));

	// Use a stack buffer for small batches to avoid a heap alloc per commit.
	iovec stackIovecs[8];
	auto heapIovecs = numEntriesToWrite > 8 ? std::make_unique<iovec[]>(numEntriesToWrite) : nullptr;
	iovec* iovecs = heapIovecs ? heapIovecs.get() : stackIovecs;
	size_t iovecsIndex = 0;
	uint32_t startEntryIndex = batch.currentEntryIndex;
	uint64_t attemptedBytes = 0;

	// write the transaction headers and entry data to the iovecs
	for (uint32_t i = 0; i < numEntriesToWrite; ++i) {
		auto& entry = batch.entries[batch.currentEntryIndex];
		auto data = entry->data.get();

		// Write the timestamp into the transaction header
		// Note: the rest of the transaction header is written in the
		// `TransactionLogEntry` constructor
		writeDoubleBE(data, batch.timestamp); // actual timestamp
		if (batch.currentEntryIndex == batch.entries.size() - 1) {
			// Last entry in batch, set the last entry flag
			uint8_t flags = readUint8(data + 12);
			writeUint8(data + 12, flags | TRANSACTION_LOG_ENTRY_LAST_FLAG);
		}

		// add the entry data to the iovecs
		iovecs[iovecsIndex++] = { data, entry->size };
		attemptedBytes += entry->size;

		++batch.currentEntryIndex;
	}

	int64_t bytesLanded = 0;
	int64_t bytesWritten = this->writeBatchToFile(iovecs, static_cast<int>(iovecsIndex), bytesLanded);
	if (bytesWritten < 0) {
#ifdef ROCKSDB_JS_NATIVE_TESTS
		int64_t forcedBytesLanded = forcedBytesLandedForTests.load(std::memory_order_relaxed);
		if (forcedBytesLanded != INT64_MIN) {
			bytesLanded = forcedBytesLanded;
		}
#endif
		DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 ERROR: Failed to write transaction log entries to file: %s (%lld byte(s) landed)\n",
			this, this->path.string().c_str(), static_cast<long long>(bytesLanded));

		// Restore before warning construction or delivery can throw: the batch must
		// never claim entries that did not reach a complete append.
		batch.currentEntryIndex = startEntryIndex;

		// Nothing can have landed beyond what we handed the OS, so a larger figure
		// means the platform mis-reported and the extent is as good as unknown.
		bool extentUnknown = bytesLanded < 0 || bytesLanded > static_cast<int64_t>(attemptedBytes);

		// A positive or unknown landed extent makes the append boundary unsafe. Never
		// truncate here: a reader may own a mapping that spans the old extent. Retire
		// the segment so the store rotates it and the orphan remains a trailing partial.
		if (extentUnknown || bytesLanded > 0) {
			uint32_t committedSize = this->size.load(std::memory_order_relaxed);
			this->appendBoundaryLost.store(true, std::memory_order_relaxed);

			std::ostringstream msg;
			msg << "Transaction log " << this->path.string() << " kept ";
			if (extentUnknown) {
				msg << "an unknown number of";
			} else {
				msg << bytesLanded;
			}
			msg << " orphaned byte(s) from a failed append at offset " << committedSize
				<< "; this segment is retired and no further entries will be written to it.";
			DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 WARNING: %s\n", this, msg.str().c_str());
			emitGlobalEvent("log.warn", ListenerData::fromStrings({ msg.str() }));
		}

		throw rocksdb_js::DBException("Failed to write transaction log entries to file: " + this->path.string());
	}

	this->size += static_cast<uint32_t>(bytesWritten);
	if (batch.timestamp > this->appendMaxKey) {
		this->appendMaxKey = batch.timestamp;
	}
#if TRANSACTION_LOG_ENABLE_ANONYMOUS_OVERLAY
	this->updateMemoryMapOverlay();
#endif
	this->publishReadableExtentLocked();
	DEBUG_LOG("%p TransactionLogFile::writeEntriesV1 Wrote %lld bytes to log file (size=%u, batch state: entryIndex=%zu)\n",
		this, bytesWritten, this->size.load(std::memory_order_relaxed), batch.currentEntryIndex);
	return currentSize;
}

// Public entry point: acquire fileMutex (the guard for memoryMap) and delegate to
// the platform getMemoryMapLocked(). Callers that already hold fileMutex (the open
// path, via findPositionByTimestamp) must call getMemoryMapLocked() directly.
std::shared_ptr<MemoryMap> TransactionLogFile::getMemoryMap(uint32_t fileSize, bool isCurrent) {
	std::lock_guard<std::mutex> fileLock(this->fileMutex);
	auto map = this->getMemoryMapLocked(fileSize, isCurrent);
	if (map) {
		this->readerCapacity = this->readerCapacity > 0
			? std::min(this->readerCapacity, map->fileSize)
			: map->fileSize;
	}
	return map;
}

void TransactionLogFile::publishReadableExtentLocked() {
	// Runs on every append; avoid a shared_ptr refcount for the common live-map
	// case. weak_ptr::lock() has no raw-pointer equivalent, so the frozen
	// fallback still needs one.
	std::shared_ptr<MemoryMap> frozen;
	MemoryMap* map = this->memoryMap.get();
	if (!map) {
		frozen = this->frozenMapCache.lock();
		map = frozen.get();
	}
	if (map) {
		map->readableExtent.store(std::min(this->size.load(std::memory_order_relaxed), map->mapSize),
			std::memory_order_release);
	}
}

/**
 * Find the start position for a forward scan of all transactions with timestamp >= the given one:
 * the position of the first entry whose timestamp is >= `timestamp`, such that no entry BEFORE it
 * has a timestamp >= `timestamp` (a tight lower bound to begin scanning). This is a running-maxima
 * index, so it gives no UPPER bound — on an out-of-order log, entries with timestamp >= `timestamp`
 * may still appear after the returned position, and an absent `timestamp` scans to end-of-log. The
 * caller filters each entry and is responsible for any stop condition.
 * @param timestamp - the timestamp to find the start position for
 * @param mapSize - the size of the memory map to search in
 * @return the position of the first entry >= timestamp, or zero if it precedes this log file's
 *         header timestamp, or 0xFFFFFFFF if it follows every entry in this log file
 */
uint32_t TransactionLogFile::findPositionByTimestamp(
	double timestamp, uint32_t mapSize, bool isCurrent, bool fileMutexHeld, TimestampSpan* span
) {
	DEBUG_LOG("%p TransactionLogFile::findPositionByTimestamp Finding position for timestamp=%f, mapSize=%u\n", this, timestamp, mapSize);

	// getMemoryMapLocked() (re)assigns this->memoryMap and so must run under
	// fileMutex. The open() -> openFile() -> here path already holds it; every
	// other caller does not. Take fileMutex only for the mapping call and release
	// it before the scan: the scan reads through the pinned shared_ptr copy and
	// must stay concurrent with appends (a zero timestamp mid-scan is a not-yet-
	// visible append, not EOF — see hasAppendedSinceOpen; HarperFast/harper#1148).
	// Acquiring fileMutex before indexMutex (and never the reverse) keeps the
	// fileMutex -> indexMutex order; the open path nests them in that same order.
	std::shared_ptr<MemoryMap> memoryMap;
	uint32_t sizeAtMapping;
	if (fileMutexHeld) {
		memoryMap = this->getMemoryMapLocked(mapSize, isCurrent);
		sizeAtMapping = this->size.load(std::memory_order_relaxed);
	} else {
		std::lock_guard<std::mutex> fileLock(this->fileMutex);
		memoryMap = this->getMemoryMapLocked(mapSize, isCurrent);
		sizeAtMapping = this->size.load(std::memory_order_relaxed);
	}

	// An empty file (size 0) has no mapping and every timestamp comes after it. A file with
	// entries that could not be mapped is a failure to report, not a position: the sentinel
	// would start the reader at this file's end, past every unread entry.
	if (!memoryMap) {
		if (sizeAtMapping == 0) {
			DEBUG_LOG("%p TransactionLogFile::findPositionByTimestamp memoryMap is null, returning 0xFFFFFFFF\n", this);
			return 0xFFFFFFFF;
		}
		throw rocksdb_js::DBException("Failed to memory map transaction log file: " + this->path.string());
	}
#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->afterIndexMapAcquiredForTests) {
		this->afterIndexMapAcquiredForTests();
	}
#endif

	std::unique_lock<std::mutex> indexLock(this->indexMutex);

	// we use our memory maps for fast access to the data
	char* mappedFile = (char*)memoryMap->map;
	// We begin by indexing the file, so we can use fast ordered std::map access O(log n). We only need to index the file
	// that hasn't been indexed yet, so we start at the last indexed position. Note that there may be a slight benefit
	// to using an ordered vector with binary search for faster lookups, but std::map is simpler for now is very close in performance
	// Set when indexing stops early at a committed-but-not-yet-visible tail (a concurrent append we
	// couldn't read this pass); used below to start the scan at lastIndexedPosition rather than EOF.
	bool stoppedAtUnindexedTail = false;
	bool correctStartupExtent = false;
	while (true) {
		uint32_t writtenExtent = this->size.load(std::memory_order_relaxed);
		if (this->lastIndexedPosition >= writtenExtent) {
			break;
		}
		// The header's own timestamp slot is not an entry, so a legitimate value of exactly
		// zero there (e.g. an unset/epoch file timestamp) must not be mistaken for the
		// zero-padding end-of-data marker below — that heuristic only applies once we're
		// scanning actual entries past the header. Record it and advance to the first entry
		// unconditionally, before the end-of-data check gets a chance to truncate this->size
		// back into the header itself.
		if (TRANSACTION_LOG_FILE_TIMESTAMP_POSITION == this->lastIndexedPosition) {
			// specifically record the log file timestamp as the first entry with a position of zero
			positionByTimestampIndex.insert({ readDoubleBE(mappedFile + this->lastIndexedPosition), 0 });
			this->lastIndexedPosition = TRANSACTION_LOG_FILE_HEADER_SIZE; // move to the first transaction entry
			continue;
		}
		if (static_cast<uint64_t>(this->lastIndexedPosition) + TRANSACTION_LOG_ENTRY_HEADER_SIZE > memoryMap->mapSize) {
			stoppedAtUnindexedTail = true;
			break;
		}
		double entryTimestamp = readDoubleBE(mappedFile + this->lastIndexedPosition);
		if (entryTimestamp == 0) {
			// A zero timestamp marks the end of the written data. Only correct this->size down to the
			// true written extent when no entries have been appended since (re)open — i.e. during
			// startup replay, where the on-disk size can include memory-map zero-padding (Windows
			// extends files to the map size) and there are no concurrent writers. Once appends have
			// begun, a zero here is a transient artifact of this reader's memory-map view lagging a
			// concurrent append (size is bumped only after the bytes are written): mutating the
			// append-owned size would truncate it and freeze the index, intermittently hiding
			// committed entries (HarperFast/harper#1148). Reads during writes are bounded by the
			// committed position, so we just stop indexing here and resume from lastIndexedPosition
			// on a later call once the bytes are visible.
			if (!this->hasAppendedSinceOpen.load()) {
				correctStartupExtent = true;
			} else {
				stoppedAtUnindexedTail = true;
			}
			break;
		}
		uint32_t entryLength = readUint32BE(mappedFile + this->lastIndexedPosition + 8);
		if (entryLength == 0 ||
			static_cast<uint64_t>(this->lastIndexedPosition) + TRANSACTION_LOG_ENTRY_HEADER_SIZE + entryLength > writtenExtent) {
			// A framing break, not an in-flight append: size is bumped only after the bytes
			// land, so a nonzero header below the written extent is a complete entry.
			if (this->lastIndexedBreak == 0) {
				this->batchEndBeforeIndexedBreak = this->lastIndexedBatchEnd;
			}
			this->lastIndexedBreak = this->lastIndexedPosition;
			uint32_t searchable = std::min(writtenExtent, static_cast<uint32_t>(memoryMap->mapSize));
			bool searchedWholeExtent = searchable == writtenExtent;
			if (searchable <= this->resyncSearchedExtent) {
				// These bytes already failed to yield a resume for this same break; only a larger
				// map can change the answer, and the search spans the whole corrupt gap under the
				// store's dataSetsMutex, so repeating it per seek would stall the store.
				stoppedAtUnindexedTail = true;
				break;
			}
#ifdef ROCKSDB_JS_NATIVE_TESTS
			++this->resyncSearchCountForTests;
#endif
			// A chain landing on the end of a short map lands on an arbitrary cut, not on the
			// end of the data, so only the frame-run signal is trustworthy there.
			uint32_t resume = findFramingResumeOffset(
				mappedFile, searchable, this->lastIndexedPosition + 1, searchedWholeExtent
			);
			if (resume != 0) {
				this->lastIndexedPosition = resume;
				this->resyncSearchedExtent = 0;
				continue;
			}
			if (!searchedWholeExtent) {
				// The map stops short of the written extent, so "nothing resumes" only rules out
				// the bytes we could read. Parking at the written extent would strand the rest
				// permanently — a later, larger map resumes from lastIndexedPosition and would
				// never look below it, so entries there stay unindexed and seeks past them report
				// past-file. Stop at the break instead (the same treatment the header bound-check
				// above gives a tail the map doesn't cover) and re-search once the map grows.
				this->resyncSearchedExtent = searchable;
				stoppedAtUnindexedTail = true;
				break;
			}
			// The whole written extent was searchable and nothing resumes: a torn tail. Park at
			// the written extent so later appends are still indexed; the torn bytes never are.
			this->lastIndexedPosition = writtenExtent;
			this->resyncSearchedExtent = 0;
			continue;
		}
		// check that the timestamp is greater than any previously indexed timestamp,
		// otherwise we don't record it, because we want to start at the first position with a timestamp that
		// is greater than the requested timestamp:
		double runningMaximum = positionByTimestampIndex.rbegin()->first;
		uint32_t entryEnd = this->lastIndexedPosition + TRANSACTION_LOG_ENTRY_HEADER_SIZE + entryLength;
		if (entryTimestamp > runningMaximum) {
			// insert with a hint to go at the end (constant time?)
			positionByTimestampIndex.insert(positionByTimestampIndex.end(), { entryTimestamp, this->lastIndexedPosition });
		} else if (entryTimestamp < runningMaximum) {
			// Entries equal to the maximum (the rest of a batch) need no record: the next maximum
			// key's position already bounds them.
			this->minOutOfOrderTimestamp = std::min(this->minOutOfOrderTimestamp, entryTimestamp);
			this->lastOutOfOrderEnd = entryEnd;
		}
		if (readUint8(mappedFile + this->lastIndexedPosition + 12) & TRANSACTION_LOG_ENTRY_LAST_FLAG) {
			this->lastIndexedBatchEnd = entryEnd;
		}
		this->lastIndexedPosition = entryEnd;
	}
	if (correctStartupExtent) {
		// Re-check under fileMutex so the first append cannot publish a larger
		// committed extent and then be overwritten by this startup correction.
		std::unique_lock<std::mutex> fileLock;
		if (!fileMutexHeld) {
			indexLock.unlock();
			fileLock = std::unique_lock<std::mutex>(this->fileMutex);
			indexLock.lock();
		}
		if (!this->hasAppendedSinceOpen.load()) {
			this->size = this->lastIndexedPosition;
			this->publishReadableExtentLocked();
		}
	}
	// now do the actual search: just a search for the lower bound
	auto it = this->positionByTimestampIndex.lower_bound(timestamp);
	if (span) {
		// Every entry before the first maximum above the timestamp has a running maximum at or
		// below it; past that point only an out-of-order entry can.
		auto above = it;
		if (above != this->positionByTimestampIndex.end() && above->first == timestamp) {
			++above;
		}
		uint32_t lastAtOrBelow = above == this->positionByTimestampIndex.end() ? this->lastIndexedPosition : above->second;
		if (lastAtOrBelow <= TRANSACTION_LOG_FILE_HEADER_SIZE) {
			lastAtOrBelow = 0;
		}
		if (this->minOutOfOrderTimestamp <= timestamp) {
			lastAtOrBelow = std::max(lastAtOrBelow, this->lastOutOfOrderEnd);
		}
		span->lastAtOrBelow = lastAtOrBelow;
		// A complete walk ended on the written extent, which only ever advances by whole batches
		// (writeEntriesV1 appends a batch in one write before bumping size).
		span->complete = !stoppedAtUnindexedTail && this->lastIndexedPosition >= this->size.load(std::memory_order_relaxed);
		span->indexedBatchEnd = span->complete ? this->lastIndexedPosition : this->lastIndexedBatchEnd;
		span->lastBreak = this->lastIndexedBreak;
		span->batchEndBeforeBreak = this->batchEndBeforeIndexedBreak;
	}
	if (it != this->positionByTimestampIndex.end()) {
		return it->second;
	}
	// The timestamp is past every indexed entry. If indexing stopped early at a committed-but-not-yet-
	// visible tail (a concurrent append), start the scan at lastIndexedPosition so the iterator covers
	// those just-committed entries — bounded by the committed position — rather than reporting the
	// timestamp as past EOF and missing them (HarperFast/harper#1148). Otherwise the timestamp genuinely
	// comes after this log file.
	return stoppedAtUnindexedTail ? this->lastIndexedPosition : 0xFFFFFFFF;
}

void TransactionLogFile::flush() {
	std::lock_guard<std::mutex> syncLock(this->syncMutex);
	this->flushSyncHeld();
}

void TransactionLogFile::syncThrough(uint64_t generation) {
	if (testConsumeAbortMarkFailure()) {
		throw DBException("Injected abort marker sync failure (test seam): " + this->path.string());
	}
	std::lock_guard<std::mutex> syncLock(this->syncMutex);
	{
		std::lock_guard<std::mutex> lock(this->fileMutex);
		if (this->failedGeneration >= generation) {
			throw DBException("An earlier sync of " + this->path.string() + " failed after this abort marker was written");
		}
		if (this->lastFlushedGeneration >= generation) {
			return;
		}
	}
	this->flushSyncHeld();
}

uint64_t TransactionLogFile::markEntryAborted(uint32_t offset, double expectedTimestamp) {
	std::lock_guard<std::mutex> lock(this->fileMutex);
	if (this->readOnly) {
		throw DBException("Cannot mark an aborted batch in a read-only transaction log: " + this->path.string());
	}
	if (this->version != TRANSACTION_LOG_FORMAT_VERSION) {
		throw DBException(unsupportedVersionMessage(this->path, this->version));
	}
#ifdef ROCKSDB_JS_NATIVE_TESTS
	if (this->beforeMarkForTests) {
		this->beforeMarkForTests();
	}
#endif
	uint32_t extent = this->size.load(std::memory_order_relaxed);
	if (offset < TRANSACTION_LOG_FILE_HEADER_SIZE || extent < TRANSACTION_LOG_ENTRY_HEADER_SIZE ||
		offset > extent - TRANSACTION_LOG_ENTRY_HEADER_SIZE) {
		throw DBException("Abort marker offset " + std::to_string(offset) + " is outside the written extent of " +
			this->path.string());
	}
	this->writeAbortMarkerLocked(offset, extent, expectedTimestamp);
	return ++this->mutationGeneration;
}

void TransactionLogFile::checkAbortMarkerHeader(
	const char* header, uint32_t offset, uint32_t extent, double expectedTimestamp
) {
	double timestamp = readDoubleBE(header);
	uint32_t length = readUint32BE(header + 8);
	if (timestamp != expectedTimestamp ||
		static_cast<uint64_t>(offset) + TRANSACTION_LOG_ENTRY_HEADER_SIZE + length > extent) {
		throw DBException("Abort marker at offset " + std::to_string(offset) + " of " + this->path.string() +
			" does not name the first entry of its batch");
	}
}

} // namespace rocksdb_js
