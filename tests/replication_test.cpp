#include "tests/cluster.h"
#include <gtest/gtest.h>

namespace raftkv {
namespace {

// Choose messages from real outboxes. Unselected messages are lost.
Message to(const Outbox& out, int id) {
    for (const auto& send : out)
        if (send.to == id) return send.message;
    throw std::logic_error("expected outbound RPC");
}

Outbox exchange(Cluster& c, int candidate, int peer, const Outbox& out) {
    auto reply = c.step(peer, candidate, to(out, peer));
    return c.step(candidate, peer, to(reply, candidate));
}

Outbox campaign(Cluster& c, int id, int a, int b, int notify = -1) {
    // Restart between terms to clear recent contact while retaining logs/votes.
    for (int i = 0; i < 5; ++i) {
        c.crash(i);
        c.restart(i);
    }
    Outbox probes;
    for (int i = 0; i < 30 && probes.empty(); ++i) probes = c.tickOne(id);
    exchange(c, id, a, probes);
    auto requests = exchange(c, id, b, probes);
    // The next candidate learns this term even if it denies the vote.
    if (notify >= 0) c.step(notify, id, to(requests, notify));
    exchange(c, id, a, requests);
    auto replication = exchange(c, id, b, requests);
    EXPECT_TRUE(c.isLeader(id));
    return replication;
}

TEST(Replication, FigureEight) {
    for (bool commitNoOp : {false, true}) {
        SCOPED_TRACE("seed 408");
        Cluster c(5, 408);
        // Figure 8a. All nodes have index 1. S1 and S2 alone have (2,2).
        auto first = campaign(c, 0, 1, 2);
        for (int peer : {1, 2, 3, 4}) exchange(c, 0, peer, first);
        auto second = campaign(c, 0, 1, 2, 4);
        exchange(c, 0, 1, second);
        exchange(c, 0, 1, c.proposeOne(0, "alpha"));
        ASSERT_TRUE(c.applied[0].empty());

        // 8b. S5 wins with S3 and S4 and keeps its (2,3) private.
        campaign(c, 4, 2, 3, 0);
        c.proposeOne(4, "beta");
        ASSERT_EQ(c.saved[4].log.at(2).term, 3u);

        // 8c. S1 wins again. S3 backs up to index 1, then receives
        // both term-2 entries. Keep the term-4 no-op in flight.
        auto fourth = campaign(c, 0, 1, 2, 4);
        // S2 acknowledges through index 4. Only two copies of the no-op exist.
        exchange(c, 0, 1, fourth);
        auto retry = exchange(c, 0, 2, fourth);
        retry = exchange(c, 0, 2, retry);
        ASSERT_EQ(to(retry, 2).index, 1u);
        auto pending = exchange(c, 0, 2, retry);
        pending = exchange(c, 0, 2, pending);
        ASSERT_EQ(c.saved[2].log.at(2).term, 2u);
        // Do not stop a mutated run here. Observe the later conflicting apply.
        auto earlier = c.applied[0];
        ASSERT_EQ(to(pending, 2).entry.value().term, 4u);

        if (commitNoOp) {
            // 8e. A current-term majority indirectly commits index 2.
            exchange(c, 0, 2, pending);
            ASSERT_EQ(c.applied[0].size(), 4u);
            EXPECT_EQ(c.applied[0][1].term, 2u);
            EXPECT_EQ(c.applied[0][2].command, "alpha");
            EXPECT_EQ(c.applied[0][3].term, 4u);
            EXPECT_TRUE(c.applied[0][3].command.empty());
        } else {
            // 8d. S5 can win term 5 and replace S3's uncommitted index 2.
            auto fifth = campaign(c, 4, 2, 3);
            for (int peer : {2, 3}) {
                auto rpc = fifth;
                while (!rpc.empty()) rpc = exchange(c, 4, peer, rpc);
            }
            ASSERT_EQ(c.applied[4].at(2).command, "beta");
            EXPECT_EQ(c.saved[2].log.at(2).term, 3u);
            EXPECT_TRUE(c.truncated);
        }
        EXPECT_TRUE(earlier.empty());
    }
}

TEST(Replication, MinorityDivergence) {
    SCOPED_TRACE("seed 509");
    Cluster c(5, 509);
    auto first = campaign(c, 0, 1, 2, 4);
    exchange(c, 0, 1, first);
    exchange(c, 0, 1, c.proposeOne(0, "minority"));
    auto second = campaign(c, 4, 2, 3);
    for (int peer : {2, 3}) exchange(c, 4, peer, second);
    auto command = c.proposeOne(4, "majority");
    for (int peer : {2, 3}) exchange(c, 4, peer, command);
    EXPECT_EQ(c.applied[4].back().command, "majority");
}

TEST(Replication, UnverifiedSuffix) {
    SCOPED_TRACE("seed 510");
    Cluster c(5, 510);
    auto first = campaign(c, 0, 1, 2, 4);
    for (int peer : {1, 2, 3, 4}) exchange(c, 0, peer, first);
    c.proposeOne(0, "stranded");
    auto second = campaign(c, 4, 2, 3);
    for (int peer : {2, 3}) exchange(c, 4, peer, second);
    // A new leader may start a retry at the beginning of the common prefix.
    // Only index 1 is proved. Index 2 on S1 is a different, abandoned write.
    Message retry{Kind::AppendEntries, 2};
    retry.entry = c.saved[4].log[1];
    retry.leaderCommit = 2;
    c.step(0, 4, retry);
    ASSERT_EQ(c.applied[0].size(), 1u);
}

TEST(Replication, RestartRebuildsFromZero) {
    Cluster c(3, 504);
    c.run(100);
    int leader = c.soleLeader();
    ASSERT_GE(leader, 0);
    c.propose(leader, "replay");
    c.run(50);
    int follower = (leader + 1) % 3;
    auto expected = c.applied[follower];
    ASSERT_EQ(expected.size(), 2u);
    c.crash(follower);
    c.restart(follower);
    EXPECT_TRUE(c.applied[follower].empty());
    c.run(10);
    EXPECT_EQ(c.applied[follower], expected);
}

TEST(Replication, MinorityCannotCommit) {
    SCOPED_TRACE("seed 501");
    Cluster c(5, 501);
    auto first = campaign(c, 0, 1, 2);
    exchange(c, 0, 1, first);
    exchange(c, 0, 1, first);
    EXPECT_TRUE(c.applied[0].empty());
    exchange(c, 0, 2, first);
    EXPECT_EQ(c.applied[0].size(), 1u);
}

TEST(Replication, DelayedAppendPreservesSuffix) {
    SCOPED_TRACE("seed 502");
    Cluster c(5, 502);
    auto first = campaign(c, 0, 1, 2);
    exchange(c, 0, 1, first);
    auto second = campaign(c, 0, 1, 2);
    exchange(c, 0, 1, second);
    Message duplicate = to(second, 1);
    // Replay a valid earlier probe in the same term after a longer append.
    c.propose(0, "third");
    Outbox heartbeat;
    for (int i = 0; i < Node::heartbeatInterval; ++i) heartbeat = c.tickOne(0);
    exchange(c, 0, 1, heartbeat);
    c.step(1, 0, duplicate);
    ASSERT_EQ(c.saved[1].log.size(), 4u);
    EXPECT_EQ(c.saved[1].log.back().command, "third");
}

TEST(Replication, FollowerCatchesUpAfterPartition) {
    SCOPED_TRACE("seed 503");
    Cluster c(3, 503);
    c.run(100);
    int leader = c.soleLeader();
    ASSERT_GE(leader, 0);
    int lagging = (leader + 1) % 3;
    c.isolate(lagging);
    c.net.configure({15, 30, 1, 5});
    for (int i = 0; i < 8; ++i) {
        c.propose(leader, std::to_string(i));
        c.run(5);
    }
    c.run(100);
    std::vector<std::string> writes;
    for (const auto& entry : c.applied[leader])
        if (!entry.command.empty()) writes.push_back(entry.command);
    ASSERT_EQ(writes, (std::vector<std::string>{"0", "1", "2", "3", "4", "5", "6", "7"}));
    EXPECT_EQ(c.applied[lagging].size(), 1u);
    c.net.heal();
    c.run(200);
    EXPECT_EQ(c.applied[lagging], c.applied[leader]);
}

} // namespace
} // namespace raftkv
