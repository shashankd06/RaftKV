#pragma once
#include "storage/wal.h"
#include <functional>
#include <stdexcept>
#include <system_error>

namespace raftkv {

struct PowerLoss : std::runtime_error {
    PowerLoss() : std::runtime_error("power loss") {}
};

enum class Boundary { BeforeWrite, AfterWrite, BeforeSync, AfterSync, BeforeDir, AfterDir };

struct FaultFile final : File {
    std::string bytes, stable;
    bool linked = false;
    bool failSync = false;
    unsigned syncAttempts = 0;
    std::function<void(Boundary)> visit = [](Boundary) {};

    std::string readAll() override { return bytes; }
    void append(std::string_view data) override {
        visit(Boundary::BeforeWrite);
        bytes.append(data);
        visit(Boundary::AfterWrite);
    }
    void truncateTo(std::size_t length) override {
        visit(Boundary::BeforeWrite);
        bytes.resize(length);
        visit(Boundary::AfterWrite);
    }
    void sync() override {
        ++syncAttempts;
        visit(Boundary::BeforeSync);
        if (failSync) throw std::system_error(std::make_error_code(std::errc::io_error));
        stable = bytes;
        visit(Boundary::AfterSync);
    }
    void syncDirectory() override {
        visit(Boundary::BeforeDir);
        linked = true;
        visit(Boundary::AfterDir);
    }
    // Retain exactly a prefix of the in-flight append. The default drops it.
    void crash(std::size_t retain = 0) {
        if (!linked) stable.clear();
        else if (bytes.size() > stable.size())
            stable.append(bytes, stable.size(), retain);
        bytes = stable;
    }
};

} // namespace raftkv
