#include "storage/replica.h"
#include "tests/fault_file.h"
#include "transport/splitmix64.h"
#include <gtest/gtest.h>

namespace raftkv {
namespace {

// Cut power at the instant the transport could first see the output.
HardState reboot(FaultFile disk) {
    disk.visit = [](Boundary) {};
    disk.crash();
    Wal recovered(disk);
    return recovered.recovered();
}

TEST(Ordering, VoteBeforeReply) {
    SCOPED_TRACE("seed 611");
    Counter term = SplitMix64(611).range(1, 100);
    FaultFile disk;
    Replica voter(0, 3, [] { return 12; }, disk, [&](const Outbox& out) {
        ASSERT_TRUE(out.at(0).message.granted);
        auto image = reboot(disk);
        EXPECT_EQ(image.term, term);
        EXPECT_EQ(image.votedFor, 1);
    });
    voter.receive(1, {Kind::RequestVote, term});
    disk.crash();
    Replica restarted(0, 3, [] { return 12; }, disk, [](const Outbox& out) {
        EXPECT_FALSE(out.at(0).message.granted);
    });
    restarted.receive(2, {Kind::RequestVote, term});
}

TEST(Ordering, SelfVoteBeforeCampaign) {
    SCOPED_TRACE("seed 612");
    int timeout = SplitMix64(612).range(15, 30);
    FaultFile disk;
    Outbox sent;
    Replica candidate(0, 3, [timeout] { return timeout; }, disk, [&](const Outbox& out) {
        sent = out;
        if (out.empty()) return;
        auto image = reboot(disk);
        if (out.front().message.kind == Kind::PreVote) {
            EXPECT_EQ(image.term, 0u);
            EXPECT_EQ(image.votedFor, -1);
        } else {
            EXPECT_EQ(image.term, 1u);
            EXPECT_EQ(image.votedFor, 0);
        }
    });
    for (int i = 0; i < timeout; ++i) candidate.tick();
    ASSERT_EQ(sent.at(0).message.kind, Kind::PreVote);
    candidate.receive(1, {Kind::PreVoteReply, 0, 1, true});
    ASSERT_EQ(sent.at(0).message.kind, Kind::RequestVote);
}

TEST(Ordering, AppendBeforeSuccess) {
    SCOPED_TRACE("seed 613");
    const auto command = std::to_string(SplitMix64(613).next());
    FaultFile disk;
    bool sent = false;
    Replica follower(0, 3, [] { return 12; }, disk, [&](const Outbox& out) {
        sent = true;
        ASSERT_TRUE(out.at(0).message.granted);
        auto image = reboot(disk);
        ASSERT_EQ(image.log.size(), 2u);
        EXPECT_EQ(image.log.back().command, command);
    });
    Message msg{Kind::AppendEntries, 4};
    msg.entry = Entry{4, command};
    follower.receive(1, msg);
    EXPECT_TRUE(sent);
}

TEST(Ordering, LeaderSyncBeforeCountingSelf) {
    SCOPED_TRACE("seed 614");
    int timeout = SplitMix64(614).range(15, 30);
    FaultFile disk;
    Replica leader(0, 3, [timeout] { return timeout; }, disk, [&](const Outbox& out) {
        for (const auto& send : out) {
            const auto& m = send.message;
            if (m.kind != Kind::AppendEntries || !m.entry) continue;
            auto image = reboot(disk);
            ASSERT_GT(image.log.size(), m.index + 1);
            EXPECT_EQ(image.log[m.index + 1], *m.entry);
        }
    });
    for (int i = 0; i < timeout; ++i) leader.tick();
    leader.receive(1, {Kind::PreVoteReply, 0, 1, true});
    leader.receive(1, {Kind::VoteReply, 1, 0, true});
    leader.receive(1, {Kind::AppendReply, 1, Counter(timeout), true, 1});
    ASSERT_EQ(leader.commitIndex(), 1u);
    leader.propose("durable");
    leader.receive(1, {Kind::AppendReply, 1, Counter(timeout), true, 2});
    ASSERT_EQ(leader.commitIndex(), 2u);
    EXPECT_EQ(reboot(disk).log, leader.state().log);

    disk.visit = [](Boundary b) { if (b == Boundary::BeforeSync) throw PowerLoss(); };
    EXPECT_THROW(leader.propose("lost"), PowerLoss);
    EXPECT_THROW(leader.receive(1, {Kind::AppendReply, 1, Counter(timeout), true, 3}), std::logic_error);
    EXPECT_THROW(leader.takeCommitted(), std::logic_error);
    EXPECT_EQ(reboot(disk).log.size(), 3u);
}

TEST(Ordering, ConflictReplacementSurvives) {
    SCOPED_TRACE("seed 615");
    FaultFile disk;
    Replica follower(0, 3, [] { return 12; }, disk, [](const Outbox&) {});
    Message msg{Kind::AppendEntries, 1};
    msg.entry = Entry{1, "old"};
    follower.receive(1, msg);
    auto before = disk.stable;
    msg.term = 2;
    msg.entry = Entry{2, std::to_string(SplitMix64(615).next())};
    follower.receive(2, msg);
    ASSERT_GT(disk.stable.size(), before.size());
    EXPECT_EQ(reboot(disk).log, follower.state().log);
    for (std::size_t n = before.size(); n < disk.stable.size(); ++n) {
        auto interrupted = disk;
        interrupted.stable.resize(n);
        EXPECT_EQ(reboot(interrupted).log.back().command, "old");
    }
}

TEST(Ordering, FsyncErrorRequiresNewHandle) {
    FaultFile file;
    int replies = 0;
    {
        Replica node(0, 3, [] { return 12; }, file, [&](const Outbox&) { ++replies; });
        node.receive(1, {Kind::RequestVote, 3});
        file.failSync = true;
        auto before = file.syncAttempts;
        EXPECT_THROW(node.receive(2, {Kind::RequestVote, 4}), std::system_error);
        EXPECT_THROW(node.tick(), std::logic_error);
        EXPECT_THROW(node.receive(2, {Kind::RequestVote, 4}), std::logic_error);
        EXPECT_THROW(node.takeCommitted(), std::logic_error);
        EXPECT_EQ(replies, 1);
        EXPECT_EQ(file.syncAttempts, before + 1);
    }
    FaultFile reopened;
    reopened.linked = true;
    reopened.bytes = reopened.stable = file.stable;
    Replica restored(0, 3, [] { return 12; }, reopened, [](const Outbox&) {});
    EXPECT_EQ(restored.state().term, 3u);
    EXPECT_EQ(restored.state().votedFor, 1);
}

TEST(Ordering, DirectoryBeforeFirstReply) {
    SCOPED_TRACE("seed 616");
    FaultFile disk;
    Replica follower(0, 3, [] { return 12; }, disk, [&](const Outbox&) {
        EXPECT_TRUE(disk.linked);
    });
    follower.receive(SplitMix64(616).range(1, 2), {Kind::RequestVote, 1});
    EXPECT_TRUE(disk.linked);
}

TEST(Ordering, CrashDuringTailRepairAndDirectorySync) {
    SCOPED_TRACE("seed 617");
    FaultFile original;
    Wal wal(original);
    wal.persist({1, 2});
    original.stable += "torn";
    for (auto cut : {Boundary::BeforeWrite, Boundary::AfterWrite, Boundary::BeforeSync,
                     Boundary::AfterSync, Boundary::BeforeDir, Boundary::AfterDir}) {
        auto disk = original;
        disk.crash();
        disk.visit = [cut](Boundary b) { if (cut == b) throw PowerLoss(); };
        EXPECT_THROW({ Wal recovery(disk); }, PowerLoss);
        EXPECT_EQ(reboot(disk).votedFor, 2);
    }
}

} // namespace
} // namespace raftkv
