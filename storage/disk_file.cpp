#include "storage/wal.h"
#include <cerrno>
#include <fcntl.h>
#include <filesystem>
#include <system_error>
#include <unistd.h>

namespace raftkv {
namespace {
[[noreturn]] void error(const char* op) {
    throw std::system_error(errno, std::generic_category(), op);
}
}

DiskFile::DiskFile(const std::string& path)
    : directory(std::filesystem::absolute(path).parent_path()),
      fd(::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0600)) {
    if (fd < 0) error("open WAL");
}

DiskFile::~DiskFile() { ::close(fd); }

std::string DiskFile::readAll() {
    std::string bytes;
    char buffer[8192];
    for (;;) {
        auto n = ::pread(fd, buffer, sizeof buffer, bytes.size());
        if (n == 0) return bytes;
        if (n < 0) {
            if (errno == EINTR) continue;
            error("read WAL");
        }
        bytes.append(buffer, n);
    }
}

void DiskFile::append(std::string_view bytes) {
    while (!bytes.empty()) {
        auto n = ::write(fd, bytes.data(), bytes.size());
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) error("write WAL");
        if (n == 0) throw std::runtime_error("short WAL write");
        bytes.remove_prefix(n);
    }
}

void DiskFile::truncateTo(std::size_t length) {
    if (::ftruncate(fd, length) < 0) error("truncate WAL");
}

void DiskFile::sync() {
    if (::fsync(fd) < 0) error("fsync WAL");
}

void DiskFile::syncDirectory() {
    int dir = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) error("open WAL directory");
    int result = ::fsync(dir);
    int saved = errno;
    ::close(dir);
    if (result < 0) throw std::system_error(saved, std::generic_category(), "fsync directory");
}

} // namespace raftkv
