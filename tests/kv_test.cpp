#include "kv/machine.h"
#include "transport/splitmix64.h"
#include <gtest/gtest.h>

namespace raftkv {
TEST(KV, Alice42) {
    Machine m;
    m.apply(encode({"SET","visits","6"}));
    auto request = encode({"RAFTKV.REQ","alice","42","INCR","visits"});
    EXPECT_EQ(m.apply(request).reply, ":7");
    EXPECT_EQ(m.apply(encode({"INCR","visits"})).reply, ":8");
    auto retry = m.apply(request);
    EXPECT_TRUE(retry.duplicate);
    EXPECT_EQ(retry.reply, ":7");
    EXPECT_EQ(m.read({"GET","visits"}), "$8");
    EXPECT_EQ(m.apply(encode({"RAFTKV.REQ","alice","42","DEL","visits"})).reply,
              "-ERR request ID reused");
    EXPECT_EQ(m.apply(encode({"RAFTKV.REQ","alice","41","INCR","visits"})).reply,
              "-ERR stale request");
    EXPECT_EQ(m.apply(encode({"RAFTKV.REQ","alice","44","DEL","visits"})).reply, ":1");
    EXPECT_EQ(m.read({"EXISTS","visits"}), ":0");
    EXPECT_EQ(m.read({"PING"}), "+PONG");
    EXPECT_EQ(validate({"RAFTKV.REQ","alice","45","GET","visits"}),
              "-ERR RAFTKV.REQ requires a write command");
}

TEST(KV, SavedErrorsAndBinaryValues) {
    Machine m;
    std::string key("x\0y", 3);
    int id = 0;
    for (auto bad : {"x","1.0","9223372036854775807","-9223372036854775809",""}) {
        m.apply(encode({"SET",key,bad}));
        auto cmd = encode({"RAFTKV.REQ","c",std::to_string(++id),"INCR",key});
        auto failed = m.apply(cmd);
        ASSERT_EQ(failed.reply.front(), '-');
        EXPECT_EQ(m.read({"GET",key}), "$" + std::string(bad));
        m.apply(encode({"SET",key,"5"}));
        EXPECT_EQ(m.apply(cmd).reply, failed.reply);
        EXPECT_EQ(m.read({"GET",key}), "$5");
    }
    m.apply(encode({"SET",key,"-9223372036854775808"}));
    EXPECT_EQ(m.apply(encode({"INCR",key})).reply, ":-9223372036854775807");
}

TEST(KV, DeterministicMalformedInput) {
    Machine a, b;
    SplitMix64 random(701);
    for (int i = 0; i < 1000; ++i) {
        auto valid = encode({"SET","key",std::to_string(random.next())});
        auto truncated = valid.substr(0, random.range(1, int(valid.size()) - 1));
        EXPECT_EQ(a.apply(truncated).reply, "-ERR malformed command");
        EXPECT_EQ(a.apply(valid + "x").reply, "-ERR malformed command");
        EXPECT_EQ(a.apply(valid).reply, b.apply(valid).reply);
        EXPECT_EQ(a.read({"GET","key"}), b.read({"GET","key"}));
    }
    EXPECT_NE(encode({}), "");
    EXPECT_EQ(a.apply("").reply, "");
    EXPECT_EQ(a.apply(encode({"INCR"})).reply, "-ERR malformed command");
}
} // namespace raftkv
