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
} // namespace raftkv
