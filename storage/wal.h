#pragma once
#include "raft/node.h"
#include <string_view>

namespace raftkv {

// One writer per WAL. All operations either finish or throw.
struct File {
    // Optional observer for process interruption during atomic replacement.
    std::function<void(bool, const char*)> boundary;
    virtual std::string readSnapshot() = 0;
    virtual void stage(std::string_view bytes) = 0;
    virtual void syncTemp() = 0;
    virtual void replace(bool snapshot) = 0;
    virtual ~File() = default;
    virtual std::string readAll() = 0;
    virtual void append(std::string_view bytes) = 0;
    virtual void truncateTo(std::size_t length) = 0;
    virtual void sync() = 0;
    virtual void syncDirectory() = 0;
};

class DiskFile final : public File {
public:
    explicit DiskFile(const std::string& path);
    ~DiskFile() override;
    DiskFile(const DiskFile&) = delete;
    DiskFile& operator=(const DiskFile&) = delete;
    std::string readSnapshot() override;
    void stage(std::string_view bytes) override;
    void syncTemp() override;
    void replace(bool snapshot) override;
    std::string readAll() override;
    void append(std::string_view bytes) override;
    void truncateTo(std::size_t length) override;
    void sync() override;
    void syncDirectory() override;
private:
    std::string directory, name;
    int temp = -1;
    int fd;
};

std::uint32_t crc32(std::string_view bytes);

class Wal {
public:
    explicit Wal(File& file);
    const HardState& recovered() const { return durable; }
    void persist(const HardState& state);
private:
    File& file;
    HardState durable;
};

} // namespace raftkv
