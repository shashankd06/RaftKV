#include "raft/node.h"
#include <gtest/gtest.h>

namespace raftkv {

TEST(Node, RecentHeartbeatBlocksPreVoteUntilTimeout) {
    Node follower(0, 3, [] { return 12; });
    follower.receive(1, {Kind::AppendEntries, 4});
    for (int i = 0; i < 11; ++i) follower.tick();
    const Message probe{Kind::PreVote, 4, 1};
    EXPECT_FALSE(follower.receive(2, probe).at(0).message.granted);
    follower.receive(1, {Kind::AppendEntries, 4});
    for (int i = 0; i < 11; ++i) follower.tick();
    EXPECT_EQ(follower.role(), Role::Follower);
    EXPECT_FALSE(follower.receive(2, probe).at(0).message.granted);
    follower.tick();
    EXPECT_TRUE(follower.receive(2, probe).at(0).message.granted);
    EXPECT_EQ(follower.state().term, 4u);
    EXPECT_EQ(follower.state().votedFor, -1);
}

TEST(Node, VoteSurvivesSimulatedRestartAndHeartbeat) {
    Node first(0, 3, [] { return 12; });
    ASSERT_TRUE(first.receive(1, {Kind::RequestVote, 4}).at(0).message.granted);
    Node restored(0, 3, [] { return 12; }, first.state());
    restored.receive(1, {Kind::AppendEntries, 4});
    EXPECT_FALSE(restored.receive(2, {Kind::RequestVote, 4}).at(0).message.granted);
    EXPECT_TRUE(restored.receive(1, {Kind::RequestVote, 4}).at(0).message.granted);
    EXPECT_FALSE(restored.receive(2, {Kind::RequestVote, 3}).at(0).message.granted);
}

TEST(Node, DistinctVotesAndHigherTermStepDown) {
    Node node(0, 5, [] { return 12; });
    for (int i = 0; i < 12; ++i) node.tick();
    ASSERT_EQ(node.role(), Role::PreCandidate);
    EXPECT_EQ(node.state().term, 0u);
    node.receive(1, {Kind::PreVoteReply, 0, 1, true});
    node.receive(1, {Kind::PreVoteReply, 0, 1, true});
    node.receive(2, {Kind::PreVoteReply, 0, 0, true});
    EXPECT_EQ(node.role(), Role::PreCandidate);
    node.receive(2, {Kind::PreVoteReply, 0, 1, true});
    ASSERT_EQ(node.role(), Role::Candidate);
    node.receive(1, {Kind::VoteReply, 1, 0, true});
    node.receive(1, {Kind::VoteReply, 1, 0, true});
    node.receive(2, {Kind::VoteReply, 0, 0, true});
    EXPECT_EQ(node.role(), Role::Candidate);
    auto heartbeats = node.receive(2, {Kind::VoteReply, 1, 0, true});
    ASSERT_EQ(node.role(), Role::Leader);
    ASSERT_EQ(heartbeats.size(), 4u);
    EXPECT_EQ(heartbeats.front().message.kind, Kind::AppendEntries);
    node.receive(3, {Kind::AppendReply, 2});
    EXPECT_EQ(node.role(), Role::Follower);
    EXPECT_EQ(node.state().term, 2u);
}

TEST(Node, ReplayedHeartbeatReplyCannotExtendQuorum) {
    Node node(0, 3, [] { return 12; });
    for (int i = 0; i < 12; ++i) node.tick();
    node.receive(1, {Kind::PreVoteReply, 0, 1, true});
    auto initial = node.receive(1, {Kind::VoteReply, 1, 0, true});
    auto stamp = initial.at(0).message.token;
    for (int i = 0; i < 12; ++i) {
        ASSERT_EQ(node.role(), Role::Leader);
        node.receive(1, {Kind::AppendReply, 1, stamp, true});
        node.tick();
    }
    EXPECT_EQ(node.role(), Role::Follower);
}

} // namespace raftkv

namespace raftkv {

TEST(Node, RejectWrongPrefixAndPreserveMatchingSuffix) {
    Node n(1, 3, [] { return 15; });
    Message append{Kind::AppendEntries, 3};
    append.entry = Entry{1, "first"};
    ASSERT_TRUE(n.receive(0, append).at(0).message.granted);
    append.index = 1;
    append.logTerm = 2;
    append.entry = Entry{3, "second"};
    EXPECT_FALSE(n.receive(0, append).at(0).message.granted);
    append.logTerm = 1;
    ASSERT_TRUE(n.receive(0, append).at(0).message.granted);
    append.entry.reset();
    append.leaderCommit = 2;
    n.receive(0, append);
    EXPECT_EQ(n.state().log.size(), 3u);
    EXPECT_EQ(n.commitIndex(), 1u);
    EXPECT_EQ(n.takeCommitted(), (std::vector<Entry>{{1, "first"}}));
    EXPECT_TRUE(n.takeCommitted().empty());
}

TEST(Node, VoteOrdersByLastTermThenLength) {
    HardState state{3, -1};
    state.log.push_back({3, "x"});
    Node n(1, 3, [] { return 15; }, state);
    Message vote{Kind::RequestVote, 4};
    vote.index = 10;
    vote.logTerm = 2;
    EXPECT_FALSE(n.receive(0, vote).at(0).message.granted);
    vote.index = 0;
    vote.logTerm = 3;
    EXPECT_FALSE(n.receive(0, vote).at(0).message.granted);
    vote.index = 1;
    EXPECT_TRUE(n.receive(0, vote).at(0).message.granted);
}

} // namespace raftkv
