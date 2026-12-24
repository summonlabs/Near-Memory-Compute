#pragma once
// Replaces a file as a whole: the new content is written to a file of its own, flushed,
// read back and moved over the old one. The old file stays until then and after a failure.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#  define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#  define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <cerrno>
#  include <fcntl.h>
#  include <unistd.h>
#endif

namespace nmc::state_file {

#if defined(_WIN32)
inline bool write_durably(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
  const HANDLE h = ::CreateFileW(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, nullptr);
  if (h == INVALID_HANDLE_VALUE) return false;
  bool good = true;
  for (std::size_t at = 0; good && at < bytes.size();) {
    const DWORD part = static_cast<DWORD>(std::min<std::size_t>(bytes.size() - at, 1u << 20));
    DWORD done = 0;
    good = ::WriteFile(h, bytes.data() + at, part, &done, nullptr) && done == part;
    at += done;
  }
  good = good && ::FlushFileBuffers(h);
  return ::CloseHandle(h) && good;
}
inline bool replace(const std::filesystem::path& from, const std::filesystem::path& to) {
  // A reader or a virus scanner may hold the old file for a moment.
  for (int attempt = 0;; ++attempt) {
    if (::MoveFileExW(from.c_str(), to.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) return true;
    const DWORD why = ::GetLastError();
    if ((why != ERROR_ACCESS_DENIED && why != ERROR_SHARING_VIOLATION) || attempt == 50) return false;
    ::Sleep(10);
  }
}
inline std::uint64_t process_number() { return ::GetCurrentProcessId(); }
#else
inline bool write_durably(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
  const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
  if (fd < 0) return false;
  bool good = true;
  for (std::size_t at = 0; good && at < bytes.size();) {
    const ssize_t done = ::write(fd, bytes.data() + at, bytes.size() - at);
    if (done < 0 && errno == EINTR) continue;
    good = done > 0;
    if (good) at += static_cast<std::size_t>(done);
  }
  good = good && ::fsync(fd) == 0;
  return ::close(fd) == 0 && good;
}
inline bool replace(const std::filesystem::path& from, const std::filesystem::path& to) {
  if (::rename(from.c_str(), to.c_str()) != 0) return false;
  const std::filesystem::path dir = to.has_parent_path() ? to.parent_path() : std::filesystem::path(".");
  const int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) return true;
  const bool synced = ::fsync(fd) == 0;
  ::close(fd);
  return synced;
}
inline std::uint64_t process_number() { return static_cast<std::uint64_t>(::getpid()); }
#endif

inline bool holds(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
  std::ifstream in(path, std::ios::binary);
  std::vector<std::uint8_t> back(bytes.size());
  in.read(reinterpret_cast<char*>(back.data()), static_cast<std::streamsize>(back.size()));
  return in && in.peek() == std::ifstream::traits_type::eof() && back == bytes;
}

// What went wrong; nullptr when the file now holds `bytes`.
inline const char* save(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
  static std::atomic<std::uint64_t> sequence{0};
  std::filesystem::path tmp = path;
  tmp += ".tmp." + std::to_string(process_number()) + "." + std::to_string(sequence.fetch_add(1));
  std::error_code ec;
  std::filesystem::remove(tmp, ec);   // left behind by an earlier process of the same number
  const char* failed = nullptr;
  if (!write_durably(tmp, bytes)) failed = "cannot write the temporary state file";
  else if (!holds(tmp, bytes)) failed = "the temporary state file does not hold what was written";
  else if (!replace(tmp, path)) failed = "cannot replace the state file";
  if (failed) std::filesystem::remove(tmp, ec);
  return failed;
}

} // namespace nmc::state_file
