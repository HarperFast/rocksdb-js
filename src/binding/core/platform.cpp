#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstring>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <limits>
#include <string>
#include <thread>
#include "core/debug.h"
#include "core/exception.h"
#include "core/platform.h"
#ifdef _WIN32
#include <windows.h>
#else
#include <dlfcn.h>
#include <fcntl.h>
#include <unistd.h>
#endif
#if defined(__linux__)
#include <sys/syscall.h>
#include <sys/resource.h>
#include <pthread.h>
#elif defined(__APPLE__)
#include <pthread.h>
#include <sys/resource.h>
#include <sys/sysctl.h>
#endif

namespace rocksdb_js {

size_t getThreadId() {
#ifdef _WIN32
	return static_cast<size_t>(GetCurrentThreadId());
#elif defined(__linux__)
	return static_cast<size_t>(gettid());
#elif defined(__APPLE__)
	uint64_t tid;
	pthread_threadid_np(nullptr, &tid);
	return static_cast<size_t>(tid);
#else
	return std::hash<std::thread::id>{}(std::this_thread::get_id());
#endif
}

uint64_t getEffectiveOpenFileLimit() {
#ifdef _WIN32
	return 0;
#else
	struct rlimit limit;
	if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
		return 0;
	}
	// An unlimited soft rlimit is "no rlimit constraint", not "unknown": it
	// still flows through the macOS kernel cap below and the derivation
	// ceiling in deriveMaxOpenFiles.
	uint64_t effectiveLimit = limit.rlim_cur == RLIM_INFINITY
		? std::numeric_limits<uint64_t>::max()
		: static_cast<uint64_t>(limit.rlim_cur);
	#ifdef __APPLE__
	// macOS enforces kern.maxfilesperproc even when the rlimit is higher
	int32_t maxFilesPerProc = 0;
	size_t size = sizeof(maxFilesPerProc);
	if (::sysctlbyname("kern.maxfilesperproc", &maxFilesPerProc, &size, nullptr, 0) == 0 &&
		maxFilesPerProc > 0 &&
		static_cast<uint64_t>(maxFilesPerProc) < effectiveLimit) {
		effectiveLimit = static_cast<uint64_t>(maxFilesPerProc);
	}
	#endif
	return effectiveLimit;
#endif
}

int32_t deriveMaxOpenFiles(uint64_t effectiveOpenFileLimit) {
	if (effectiveOpenFileLimit == 0) {
		return -1;
	}
	constexpr uint64_t minBudget = 1024;
	constexpr uint64_t maxBudget = 262144;
	uint64_t budget = effectiveOpenFileLimit / 8;
	if (budget < minBudget) {
		budget = minBudget;
	} else if (budget > maxBudget) {
		budget = maxBudget;
	}
	return static_cast<int32_t>(budget);
}

void setThreadName(const char* name) {
#if defined(__linux__)
	// Linux caps thread names at 16 bytes including the null terminator;
	// longer names fail with ERANGE (not truncated), so truncate ourselves.
	char truncated[16];
	::strncpy(truncated, name, sizeof(truncated) - 1);
	truncated[sizeof(truncated) - 1] = '\0';
	::pthread_setname_np(::pthread_self(), truncated);
#elif defined(__APPLE__)
	::pthread_setname_np(name);
#elif defined(_WIN32)
	int len = ::MultiByteToWideChar(CP_UTF8, 0, name, -1, nullptr, 0);
	if (len > 0) {
		std::wstring wide(static_cast<size_t>(len), L'\0');
		::MultiByteToWideChar(CP_UTF8, 0, name, -1, wide.data(), len);
		::SetThreadDescription(::GetCurrentThread(), wide.c_str());
	}
#else
	(void)name;
#endif
}

std::chrono::system_clock::time_point convertFileTimeToSystemTime(
	const std::filesystem::file_time_type& fileTime
) {
#ifdef _WIN32
	constexpr auto epoch_diff = std::chrono::seconds(11644473600);
	return std::chrono::system_clock::time_point(
		std::chrono::duration_cast<std::chrono::system_clock::duration>(
			fileTime.time_since_epoch() - epoch_diff
		)
	);
#else
	#if defined(__cpp_lib_chrono) && __cpp_lib_chrono >= 201907L
	return std::chrono::clock_cast<std::chrono::system_clock>(fileTime);
	#else
	using file_clock = std::filesystem::file_time_type::clock;
	static const auto offset = []() -> std::chrono::nanoseconds {
		auto sys_now = std::chrono::system_clock::now();
		auto file_now = file_clock::now();
		auto sys_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(sys_now.time_since_epoch());
		auto file_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(file_now.time_since_epoch());
		return sys_ns - file_ns;
	}();
	auto file_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(fileTime.time_since_epoch());
	auto sys_ns = file_ns + offset;
	return std::chrono::system_clock::time_point(
		std::chrono::duration_cast<std::chrono::system_clock::duration>(sys_ns)
	);
	#endif
#endif
}

static std::atomic<double> lastTimestamp{ 0.0 };

double getWallClockTimestamp() {
	int64_t now = std::chrono::duration_cast<std::chrono::nanoseconds>(
		std::chrono::system_clock::now().time_since_epoch()
	)
					  .count();
	return static_cast<double>(now) / 1000000.0;
}

double getMonotonicTimestamp() {
	double result = getWallClockTimestamp();

	double last = lastTimestamp.load(std::memory_order_acquire);
	if (result <= last) {
		result = std::nextafter(last, std::numeric_limits<double>::infinity());
	}

	while (!lastTimestamp.compare_exchange_strong(last, result, std::memory_order_acq_rel)) {
		if (result <= last) {
			result = std::nextafter(last, std::numeric_limits<double>::infinity());
		}
	}

	return result;
}

double steadyClockMilliseconds(std::chrono::steady_clock::duration sinceOrigin) {
	return std::chrono::duration<double, std::milli>(sinceOrigin).count();
}

double getSteadyClockNow() {
	return steadyClockMilliseconds(std::chrono::steady_clock::now().time_since_epoch());
}

std::filesystem::path resolveIdentityPath(const std::string& path) {
	if (path.empty()) {
		// Never resolve nothing into something: libc++ implements
		// `absolute("")` as the standard's `current_path() / p`, which hands back
		// the process CWD with no error, and a caller that then deletes what it
		// resolved would delete the working directory. libstdc++ errors instead.
		return {};
	}
	std::error_code error;
	auto resolved = std::filesystem::weakly_canonical(path, error);
	if (!error && !resolved.empty()) {
		return resolved;
	}
	error.clear();
	auto absolute = std::filesystem::absolute(path, error);
	if (error) {
		return std::filesystem::path(path).lexically_normal();
	}
	return absolute.lexically_normal();
}

bool pinModuleContaining(const void* address) {
#ifdef _WIN32
	HMODULE module = nullptr;
	return ::GetModuleHandleExW(
			   GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_PIN,
			   reinterpret_cast<LPCWSTR>(address),
			   &module
		   ) != 0;
#else
	Dl_info info;
	if (::dladdr(address, &info) == 0 || info.dli_fname == nullptr) {
		return false;
	}
	return ::dlopen(info.dli_fname, RTLD_LAZY | RTLD_NOLOAD | RTLD_NODELETE) != nullptr;
#endif
}

bool isPathWithin(const std::filesystem::path& parent, const std::filesystem::path& child) {
	// Case sensitivity is a property of the volume, not the OS (APFS can be
	// case-sensitive, Windows directories can be), so file identity is the only
	// comparison that is right on both kinds.
	std::error_code error;
	if (std::filesystem::exists(parent, error) && !error) {
		for (auto probe = child; !probe.empty();) {
			error.clear();
			if (std::filesystem::exists(probe, error) && !error) {
				error.clear();
				if (std::filesystem::equivalent(parent, probe, error) && !error) {
					return true;
				}
			}
			auto next = probe.parent_path();
			if (next == probe) {
				break; // reached the root
			}
			probe = next;
		}
	}

	// A path that does not exist (yet) has no identity to compare, so fall back
	// to a lexical, case-preserving prefix test.
	std::string parentStr = parent.generic_string();
	std::string childStr = child.generic_string();
	if (parentStr.empty() || parentStr == childStr) {
		return parentStr == childStr;
	}
	if (childStr.size() <= parentStr.size() ||
		childStr.compare(0, parentStr.size(), parentStr) != 0) {
		return false;
	}
	// A root ("/", "c:/") already ends in the separator, so requiring another
	// one there would report every path on the volume as unrelated to it.
	return parentStr.back() == '/' || childStr[parentStr.size()] == '/';
}

bool raiseMonotonicTimestampFloor(double floor) {
	return raiseMonotonicTimestampFloor(floor, getWallClockTimestamp() + MAX_CLOCK_FLOOR_SKEW_MS);
}

const char* timestampFloorRejection(double floor, double plausibleBound) {
	if (!std::isfinite(floor)) {
		return "must be a finite number";
	}
	if (floor <= 0) {
		return "must be greater than 0";
	}
	if (floor >= MAX_TIMESTAMP_MS) {
		return "must be less than 8.64e15, the largest valid Date";
	}
	if (floor > plausibleBound) {
		return "is implausibly far ahead of the wall clock";
	}
	return nullptr;
}

bool raiseMonotonicTimestampFloor(double floor, double plausibleBound) {
	if (timestampFloorRejection(floor, plausibleBound) != nullptr) {
		return false;
	}

	double last = lastTimestamp.load(std::memory_order_acquire);
	while (last < floor) {
		if (lastTimestamp.compare_exchange_weak(last, floor, std::memory_order_acq_rel)) {
			return true;
		}
	}
	return false;
}

uint64_t parseDurationMs(const char* raw, uint64_t defaultMs, uint64_t maxMs) {
	if (raw == nullptr || *raw == '\0') {
		return defaultMs;
	}
	const char* end = raw + std::strlen(raw);
	unsigned long long parsed = 0;
	// from_chars on an unsigned type rejects a sign and leading whitespace
	// outright, so "-1" and " 5" land on the default rather than being read as
	// magnitudes.
	auto [stop, error] = std::from_chars(raw, end, parsed);
	if (stop != end) {
		return defaultMs;
	}
	if (error == std::errc::result_out_of_range) {
		return maxMs;
	}
	if (error != std::errc()) {
		return defaultMs;
	}
	return parsed > maxMs ? maxMs : static_cast<uint64_t>(parsed);
}

bool budgetNearlyExhausted(uint64_t elapsedMs, uint64_t budgetMs) {
	if (budgetMs == 0) {
		return false;
	}
	return static_cast<double>(elapsedMs) >=
		static_cast<double>(budgetMs) * BUDGET_PRESSURE_FRACTION;
}

#ifndef _WIN32
int syncDescriptor(int fd, bool dataOnly) {
	int result;
	do {
#ifdef __APPLE__
		(void)dataOnly;
		result = ::fcntl(fd, F_FULLFSYNC);
		// Only an unsupported F_FULLFSYNC falls back: after an I/O error the pages may already be
		// clean, so a following fsync would report success for lost data.
		if (result < 0 && (errno == ENOTSUP || errno == EOPNOTSUPP || errno == EINVAL || errno == ENOTTY)) {
			result = ::fsync(fd);
		}
#else
		result = dataOnly ? ::fdatasync(fd) : ::fsync(fd);
#endif
	} while (result < 0 && errno == EINTR);
	return result;
}
#endif

bool syncFile(const std::filesystem::path& path) {
#ifdef _WIN32
	// FlushFileBuffers requires GENERIC_WRITE access.
	HANDLE handle = ::CreateFileW(
		path.c_str(),
		GENERIC_WRITE,
		FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
		nullptr,
		OPEN_EXISTING,
		FILE_ATTRIBUTE_NORMAL,
		nullptr
	);
	if (handle == INVALID_HANDLE_VALUE) {
		return false;
	}
	BOOL ok = ::FlushFileBuffers(handle);
	::CloseHandle(handle);
	return ok;
#else
	int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
	if (fd < 0) {
		return false;
	}
	int rc = syncDescriptor(fd, /*dataOnly=*/false);
	::close(fd);
	return rc == 0;
#endif
}

std::atomic<int> directorySyncErrnoForTesting{ 0 };

bool syncDirectory(const std::filesystem::path& path, bool allowUnsupported, int* openErrno) {
	if (openErrno) {
		*openErrno = 0;
	}
#ifndef _WIN32
	int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
	if (fd < 0) {
		if (openErrno) {
			*openErrno = errno;
		}
		return false;
	}
	int rc = syncDescriptor(fd, /*dataOnly=*/false);
	int syncErrno = errno;
	::close(fd);
	if (int forced = directorySyncErrnoForTesting.load(std::memory_order_relaxed)) {
		rc = -1;
		syncErrno = forced;
	}
	if (rc != 0 && !(allowUnsupported && (syncErrno == EINVAL || syncErrno == ENOTSUP || syncErrno == EOPNOTSUPP))) {
		return false;
	}
#endif
	return true;
}

void tryCreateDirectory(const std::filesystem::path& path, std::filesystem::perms permissions, uint8_t retries) {
	if (std::filesystem::exists(path)) {
		return;
	}

	for (uint8_t i = 0; i < retries; i++) {
		try {
			std::filesystem::create_directories(path);
			std::filesystem::permissions(path, permissions);
			return;
		} catch (const std::filesystem::filesystem_error& e) {
			DEBUG_LOG("ERROR: Attempt %u to create directory failed: %s (error=%s)", i, path.string().c_str(), e.what());
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		} catch (const std::exception& e) {
			DEBUG_LOG("ERROR: Attempt %u to create directory failed: %s (error=%s)", i, path.string().c_str(), e.what());
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		} catch (...) {
			DEBUG_LOG("ERROR: Attempt %u to create directory failed: %s (unknown error)", i, path.string().c_str());
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
	}

	throw rocksdb_js::DBException("Failed to create directory: " + path.string());
}

} // namespace rocksdb_js
