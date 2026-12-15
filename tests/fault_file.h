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
    std::string snapshot, stableSnapshot, temp, syncedTemp;
    bool staging = false, renamed = false, replacingSnapshot = false;
    std::function<void(const char*)> point = [](const char*) {};

    std::string readSnapshot() override { return snapshot; }
    void stage(std::string_view data) override {
        staging = true;
        point("before write");
        temp = data;
        point("after write");
    }
    void syncTemp() override {
        point("before file sync");
        syncedTemp = temp;
        point("after file sync");
    }
    void replace(bool image) override {
        point("before rename");
        replacingSnapshot = image;
        renamed = true;
        (image ? snapshot : bytes) = temp;
        point("after rename");
    }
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
        if (staging) {
            point("before directory sync");
            (replacingSnapshot ? stableSnapshot : stable) = syncedTemp;
            staging = renamed = false;
            temp.clear();
            syncedTemp.clear();
            point("after directory sync");
            return;
        }
        visit(Boundary::BeforeDir);
        linked = true;
        visit(Boundary::AfterDir);
    }
    // Retain exactly a prefix of the in-flight append. The default drops it.
    void crash(std::size_t retain = 0, bool keepRename = false) {
        if (renamed && keepRename) (replacingSnapshot ? stableSnapshot : stable) = syncedTemp;
        snapshot = stableSnapshot;
        if (staging) bytes = stable;
        temp.clear();
        syncedTemp.clear();
        staging = renamed = false;
        if (!linked) stable.clear();
        else if (bytes.size() > stable.size())
            stable.append(bytes, stable.size(), retain);
        bytes = stable;
    }
};

} // namespace raftkv
