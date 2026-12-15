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
    : directory(std::filesystem::absolute(path).parent_path()), name(path),
      fd(::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0600)) {
    if (fd < 0) error("open WAL");
    if (::unlink((name + ".tmp").c_str()) < 0 && errno != ENOENT) {
        int err = errno;
        ::close(fd);
        throw std::system_error(err, std::generic_category(), "discard temp");
    }
}

DiskFile::~DiskFile() {
    ::close(fd);
    if (temp >= 0) ::close(temp);
}

static std::string readBytes(int fd) {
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

static void writeBytes(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        auto n = ::write(fd, bytes.data(), bytes.size());
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) error("write WAL");
        if (n == 0) throw std::runtime_error("short WAL write");
        bytes.remove_prefix(n);
    }
}

std::string DiskFile::readAll() { return readBytes(fd); }
void DiskFile::append(std::string_view bytes) { writeBytes(fd, bytes); }

std::string DiskFile::readSnapshot() {
    int input = ::open((name + ".snap").c_str(), O_RDONLY | O_CLOEXEC);
    if (input < 0) {
        if (errno == ENOENT) return {};
        error("open snapshot");
    }
    std::string image;
    try {
        image = readBytes(input);
    } catch (...) {
        ::close(input);
        throw;
    }
    ::close(input);
    if (image.empty()) throw std::runtime_error("empty snapshot");
    return image;
}

void DiskFile::stage(std::string_view bytes) {
    temp = ::open((name + ".tmp").c_str(), O_RDWR | O_CREAT | O_EXCL | O_APPEND | O_CLOEXEC, 0600);
    if (temp < 0) error("create temp");
    writeBytes(temp, bytes);
}

void DiskFile::syncTemp() {
    if (::fsync(temp) < 0) error("fsync temp");
}

void DiskFile::replace(bool snapshot) {
    auto destination = snapshot ? name + ".snap" : name;
    if (::rename((name + ".tmp").c_str(), destination.c_str()) < 0) error("rename");
    if (!snapshot) std::swap(temp, fd);
    ::close(temp);
    temp = -1;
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
