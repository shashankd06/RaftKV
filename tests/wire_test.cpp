#include "transport/wire.h"
#include "storage/codec.h"
#include <gtest/gtest.h>

namespace raftkv::wire {
TEST(Wire, Identity) {
    auto h = hello("blue", 1, 2);
    auto payload = take(h).value();
    EXPECT_EQ(handshake(payload, "blue", 2, -1), 1);
    EXPECT_THROW(handshake(payload, "red", 2, -1), std::runtime_error);
    EXPECT_THROW(handshake(payload, "blue", 0, -1), std::runtime_error);
    EXPECT_THROW(handshake(payload, "blue", 2, 0), std::runtime_error);
}

TEST(Wire, Limit) {
    std::string input = "RK01";
    codec::put(input, maxFrame+1, 4);
    EXPECT_THROW(take(input), std::runtime_error);
    input = "RK00abcd";
    EXPECT_THROW(take(input), std::runtime_error);
}

TEST(Wire, Truncated) {
    Message append{Kind::AppendEntries, 9, 42, false, 7, 6, 5, Entry{9,std::string("x\0y",3)}};
    auto wire = encodeMessage(append);
    for (std::size_t i = 0; i < wire.size(); ++i) {
        auto partial = wire.substr(0,i);
        EXPECT_FALSE(take(partial));
        EXPECT_EQ(partial, wire.substr(0,i));
        partial += wire.substr(i) + wire;
        auto payload = take(partial).value();
        EXPECT_EQ(decodeMessage(payload).entry, append.entry);
        EXPECT_EQ(partial, wire);
        if (i >= 8) EXPECT_THROW(decodeMessage(payload.substr(0,i-8)), std::runtime_error);
    }
}

TEST(Wire, Backpressure) {
    Queue queue;
    auto full = frame(std::string(maxFrame, 'a'));
    ASSERT_TRUE(queue.push(full));
    ASSERT_TRUE(queue.push(full));
    EXPECT_FALSE(queue.push("overflow"));
    queue.sent(11);
    ASSERT_TRUE(queue.push("tail"));
    EXPECT_EQ(queue.pending().substr(0, 3), "aaa");
    queue.sent(maxQueue-11);
    EXPECT_EQ(queue.pending(), "tail");
}
}
