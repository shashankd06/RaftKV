#include "tests/cluster.h"
#include <gtest/gtest.h>

namespace raftkv {
TEST(Snapshot, Canonical) {
    SCOPED_TRACE("seed 801");
    Machine a, b;
    std::vector<Args> writes;
    for (int i = 0; i < 40; ++i) {
        auto key = std::string("k\0", 2) + std::to_string(i);
        writes.push_back({"RAFTKV.REQ",key,"42","SET",key,key});
    }
    for (const auto& args : writes) a.apply(encode(args));
    std::reverse(writes.begin(), writes.end());
    for (const auto& args : writes) b.apply(encode(args));
    auto bytes = a.snapshot(40, 3);
    EXPECT_EQ(bytes, b.snapshot(40, 3));
    auto restored = Machine::restore(bytes, 40, 3);
    for (const auto& args : writes) EXPECT_TRUE(restored.apply(encode(args)).duplicate);
    EXPECT_THROW(Machine::restore(bytes, 41, 3), std::runtime_error);
    bytes.back() ^= 1;
    EXPECT_THROW(Machine::restore(bytes, 40, 3), std::runtime_error);
}

TEST(Snapshot, GenerationAndSuffix) {
    SCOPED_TRACE("seed 802");
    FaultFile file;
    Wal wal(file);
    HardState state{3, 1};
    state.log.push_back({2, "a"});
    wal.persist(state);
    state.log.push_back({3, "b"});
    wal.persist(state);
    state.log = {{2, ""}, {3, "b"}};
    state.base = 1;
    state.snapshot = Machine{}.snapshot(1, 2);
    file.point = [&](const char* point) {
        if (std::string(point) == "before rename") {
            EXPECT_EQ(file.temp, file.syncedTemp);
            if (file.temp.substr(0, 4) == "WAL5") EXPECT_FALSE(file.stableSnapshot.empty());
        }
    };
    wal.persist(state);
    file.point = [](const char*) {};
    state.log.push_back({3, "c"});
    wal.persist(state);
    file.crash();
    Wal restarted(file);
    ASSERT_EQ(restarted.recovered().log, state.log);
    EXPECT_EQ(restarted.recovered().votedFor, 1);
    EXPECT_EQ(restarted.recovered().snapshot, state.snapshot);
    file.snapshot.back() ^= 1;
    EXPECT_THROW({ Wal broken(file); }, std::runtime_error);
}
} // namespace raftkv
