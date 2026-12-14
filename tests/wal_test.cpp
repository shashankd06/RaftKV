#include "tests/fault_file.h"
#include "transport/splitmix64.h"
#include <gtest/gtest.h>
#include <filesystem>
#include <unistd.h>

namespace raftkv {

TEST(Wal, EveryByteCutAndResume) {
    SCOPED_TRACE("seed 601");
    EXPECT_EQ(crc32("123456789"), 0xcbf43926u);
    FaultFile file;
    Wal wal(file);
    HardState a{1, 0};
    a.log.push_back({1, "old"});
    wal.persist(a);
    auto prefix = file.stable;
    HardState b{2, 1};
    b.log.push_back({2, std::string("new\0value", 9) + std::to_string(SplitMix64(601).next())});
    wal.persist(b);
    auto suffix = file.stable.substr(prefix.size());
    ASSERT_FALSE(suffix.empty());
    for (std::size_t cut = 0; cut <= suffix.size(); ++cut) {
        SCOPED_TRACE(cut);
        FaultFile disk;
        disk.linked = true;
        disk.stable = prefix;
        disk.bytes = prefix + suffix;
        disk.crash(cut);
        Wal restart(disk);
        auto& expected = cut == suffix.size() ? b : a;
        EXPECT_EQ(restart.recovered().log, expected.log);
        EXPECT_EQ(restart.recovered().votedFor, expected.votedFor);
        EXPECT_EQ(disk.stable.size(), cut == suffix.size() ? file.stable.size() : prefix.size());
        restart.persist(b);
        disk.crash();
        Wal again(disk);
        EXPECT_EQ(again.recovered().log, b.log);
    }
}

TEST(Wal, BadFinalChecksum) {
    SCOPED_TRACE("seed 602");
    FaultFile file;
    Wal wal(file);
    HardState state{2, 1};
    wal.persist(state);
    auto good = file.bytes;
    state.log.push_back({2, "payload"});
    wal.persist(state);
    file.bytes.back() ^= 1 << SplitMix64(602).range(0, 7);
    Wal restart(file);
    EXPECT_EQ(file.stable, good);
    EXPECT_EQ(restart.recovered().log.size(), 1u);
}

TEST(Wal, CorruptMiddleFailsClosed) {
    SCOPED_TRACE("seed 603");
    FaultFile file;
    Wal wal(file);
    HardState state{2, 1};
    wal.persist(state);
    auto start = file.bytes.size();
    state.log.push_back({2, "middle"});
    wal.persist(state);
    auto end = file.bytes.size();
    state.log.push_back({2, "last"});
    wal.persist(state);
    SplitMix64 rng(603);
    for (auto i = start; i < end; ++i) {
        auto disk = file;
        disk.bytes[i] ^= 1 << rng.range(0, 7);
        EXPECT_THROW({ Wal restart(disk); }, std::runtime_error) << i;
        EXPECT_EQ(disk.bytes.size(), file.bytes.size());
    }
}

TEST(Wal, RealFileReopenAndTailRepair) {
    char path[] = "/tmp/raftkv-XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    std::string name = std::string(path) + "/data.wal";
    HardState state{7, 2};
    state.log.push_back({7, "value"});
    {
        DiskFile file(name);
        Wal wal(file);
        wal.persist(state);
        file.append("abc");
    }
    {
        DiskFile file(name);
        Wal wal(file);
        EXPECT_EQ(wal.recovered().log, state.log);
        EXPECT_EQ(wal.recovered().term, 7u);
        EXPECT_EQ(wal.recovered().votedFor, 2);
    }
    std::filesystem::remove(name);
    std::filesystem::remove(path);
}

} // namespace raftkv
