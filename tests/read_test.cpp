#include "kv/service.h"
#include "tests/fault_file.h"
#include "transport/splitmix64.h"
#include <gtest/gtest.h>

namespace raftkv {
namespace {
struct Fixture {
    FaultFile disk;
    Outbox out;
    int timeout;
    Replica node;
    Service api;

    explicit Fixture(unsigned seed)
        : timeout(SplitMix64(seed).range(15, 30)),
          node(0, 3, [this] { return timeout; }, disk, [this](const Outbox& o) { out = o; }),
          api(node) {}

    void elect() {
        for (int i = 0; i < timeout; ++i) node.tick();
        node.receive(1, {Kind::PreVoteReply, 0, 1, true});
        node.receive(1, {Kind::VoteReply, 1, 0, true});
        ASSERT_EQ(node.role(), Role::Leader);
    }
    void ack(Counter index) {
        node.receive(1, {Kind::AppendReply, 1, Counter(timeout), true, index});
    }
    void apply() {
        for (const auto& entry : node.takeCommitted()) api.apply(entry);
    }
    Message response() {
        auto msg = out.at(0).message;
        msg.kind = Kind::AppendReply;
        msg.granted = true;
        return msg;
    }
};

TEST(Read, NeedsCurrentTerm) {
    Fixture f(711);
    f.elect();
    auto ticket = f.api.start({"GET","a"});
    // Even an otherwise valid heartbeat quorum cannot replace the no-op.
    if (ticket->round) f.node.receive(1, f.response());
    auto response = f.api.poll(ticket);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->reply, "-TRYAGAIN");
    EXPECT_EQ(f.node.state().log.size(), 2u);
}

TEST(Read, RejectFollower) {
    Fixture f(712);
    f.node.receive(2, {Kind::AppendEntries, 3});
    auto ticket = f.api.start({"GET","a"});
    EXPECT_EQ(f.api.poll(ticket).value().reply, "-NOTLEADER");
    EXPECT_EQ(f.api.poll(ticket).value().leader, 2);
    auto write = f.api.start({"INCR","a"});
    EXPECT_EQ(f.api.poll(write).value().reply, "-NOTLEADER");
    auto invalid = f.api.start({"RAFTKV.REQ","c","1","GET","a"});
    EXPECT_EQ(f.api.poll(invalid).value().reply, "-ERR RAFTKV.REQ requires a write command");
}

TEST(Read, RequiresFreshRound) {
    Fixture f(713);
    f.elect();
    f.ack(1);
    f.apply();
    auto first = f.api.start({"GET","a"});
    auto stale = f.response();
    auto second = f.api.start({"EXISTS","a"});
    auto fresh = f.response();
    EXPECT_FALSE(f.api.poll(second));
    f.node.receive(1, stale);
    EXPECT_EQ(f.api.poll(first).value().reply, "_");
    EXPECT_FALSE(f.api.poll(second));
    f.node.receive(1, fresh);
    EXPECT_EQ(f.api.poll(second).value().reply, ":0");
    EXPECT_EQ(f.node.state().log.size(), 2u);
}

TEST(Read, WaitForApplication) {
    Fixture f(714);
    f.elect();
    f.ack(1);
    f.apply();
    auto set = f.api.start({"SET","a","new"});
    f.ack(2);
    auto read = f.api.start({"GET","a"});
    f.node.receive(1, f.response());
    EXPECT_FALSE(f.api.poll(read));
    f.apply();
    EXPECT_EQ(f.api.poll(set).value().reply, "+OK");
    EXPECT_EQ(f.api.poll(read).value().reply, "$new");
}

TEST(Read, PlainAndWrappedRetries) {
    Fixture f(716);
    f.elect();
    f.ack(1);
    f.apply();
    auto write = [&](const Args& request) {
        auto ticket = f.api.start(request);
        EXPECT_EQ(f.node.state().log.back().command, encode(request));
        f.ack(ticket->index);
        f.apply();
        return f.api.poll(ticket).value();
    };
    Args wrapped{"RAFTKV.REQ","alice","42","INCR","a"};
    EXPECT_EQ(write(wrapped).reply, ":1");
    EXPECT_EQ(write({"INCR","a"}).reply, ":2");
    EXPECT_EQ(write({"INCR","a"}).reply, ":3");
    auto result = write(wrapped);
    EXPECT_TRUE(result.duplicate);
    EXPECT_EQ(result.reply, ":1");
}

TEST(Read, AbortOnStepDown) {
    Fixture f(715);
    f.elect();
    f.ack(1);
    f.apply();
    auto read = f.api.start({"GET","a"});
    f.node.receive(1, f.response());
    f.node.receive(2, {Kind::AppendEntries, 2});
    EXPECT_EQ(f.api.poll(read).value().reply, "-NOTLEADER");
}
} // namespace
} // namespace raftkv
