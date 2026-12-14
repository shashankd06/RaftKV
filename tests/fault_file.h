#pragma once
#include "storage/wal.h"
#include <functional>
#include <stdexcept>

namespace raftkv {

struct PowerLoss : std::runtime_error {
    PowerLoss() : std::runtime_error("power loss") {}
};

enum class Boundary { BeforeWrite, AfterWrite, BeforeSync, AfterSync, BeforeDir, AfterDir };

struct FaultFile final : File {
    std::string bytes, stable;
    bool linked = false;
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
        visit(Boundary::BeforeSync);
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
