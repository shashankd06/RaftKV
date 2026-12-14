#include "tests/cluster.h"
#include <gtest/gtest.h>
#include <iostream>
#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <vector>

namespace raftkv {
namespace {

TEST(Election, StableLeaderInThreeAndFive) {
    for (int size : {3, 5}) {
        Cluster c(size, 42);
        c.run(150);
        int leader = c.soleLeader();
        ASSERT_GE(leader, 0);
        c.run(150);
        EXPECT_EQ(c.soleLeader(), leader);
        EXPECT_EQ(c.winners.size(), 1u);
    }
}

TEST(Election, ReplaceCrashedLeaderAndRestart) {
    for (int size : {3, 5}) {
        Cluster c(size, 87);
        c.run(150);
        int old = c.soleLeader();
        ASSERT_GE(old, 0);
        c.crash(old);
        c.run(200);
        int replacement = c.soleLeader();
        ASSERT_GE(replacement, 0);
        EXPECT_NE(replacement, old);
        EXPECT_GT(c.term(replacement), c.term(old));
        c.restart(old);
        c.run(150);
        EXPECT_EQ(c.soleLeader(), replacement);
        EXPECT_EQ(c.term(old), c.term(replacement));
    }
}

TEST(Election, PreVoteProtectsLeaderOnRejoin) {
    SCOPED_TRACE("seed 73");
    Cluster c(3, 73);
    c.run(150);
    int leader = c.soleLeader();
    ASSERT_GE(leader, 0);
    int isolated = (leader + 1) % 3;
    auto original = c.term(leader);
    c.isolate(isolated);
    c.run(500);
    EXPECT_EQ(c.term(isolated), original);
    c.net.heal();
    c.run(150);
    EXPECT_EQ(c.soleLeader(), leader);
    EXPECT_EQ(c.term(leader), original);
    EXPECT_EQ(c.winners.size(), 1u);
}

TEST(Election, IsolatedLeaderStepsDownAndMajorityElects) {
    Cluster c(5, 125);
    c.run(150);
    int old = c.soleLeader();
    ASSERT_GE(old, 0);
    c.isolate(old);
    c.run(150);
    int leader = c.soleLeader();
    ASSERT_GE(leader, 0);
    EXPECT_NE(leader, old);
    EXPECT_GT(c.term(leader), c.term(old));
}

TEST(Election, SendingHeartbeatsAloneDoesNotMaintainLeadership) {
    SCOPED_TRACE("seed 8");
    Cluster c(3, 8);
    c.run(150);
    int leader = c.soleLeader();
    ASSERT_GE(leader, 0);
    for (int i = 0; i < 3; ++i)
        if (i != leader) c.net.partition(i, leader);
    // The leader's deadline is at most 30 ticks. Followers heard its last
    // heartbeat less than 30 ticks ago, but might already be campaigning.
    c.run(30);
    EXPECT_FALSE(c.isLeader(leader));
    c.net.heal();
    c.run(150);
    EXPECT_GE(c.soleLeader(), 0);
}

TEST(Election, SeededSafety) {
    int completed = 0;
    int three = 0;
    int five = 0;
    std::size_t termsWithLeader = 0;
    std::vector<int> elections;
    int restarts = 0, conflicts = 0;
    std::vector<int> commits;
    Counter checks = 0;
    int cuts[4]{};
    Counter images[6]{};
    const char* selected = std::getenv("RAFTKV_SEED");
    unsigned first = selected ? std::stoul(selected) : 0;
    ASSERT_LT(first, 1000u);
    std::ofstream trace;
    if (const char* path = std::getenv("RAFTKV_TRACE")) {
        ASSERT_NE(selected, nullptr);
        trace.open(path);
        ASSERT_TRUE(trace.is_open());
    }
    for (unsigned seed = first; seed < (selected ? first + 1 : 1000); ++seed) {
        SCOPED_TRACE(seed);
        try {
            int size = seed % 2 ? 5 : 3;
            Cluster c(size, seed, trace.is_open() ? &trace : nullptr);
            SplitMix64 faults(seed + 2);
            c.run(100);
            ASSERT_GE(c.soleLeader(), 0);
            // Force a real divergent suffix before the randomized schedule.
            int isolated = c.soleLeader();
            c.isolate(isolated);
            c.propose(isolated, "stranded");
            c.run(100);
            c.proposeToLeaders();
            c.net.heal();
            c.run(50);
            for (int point = 0; point < 4; ++point) {
                c.arm(static_cast<Boundary>(point));
                c.proposeToLeaders();
                c.run(100);
                ASSERT_FALSE(c.armed);
            }
            for (int round = 0; round < 6; ++round) {
                c.net.heal();
                int drop = faults.range(5, 35);
                c.net.configure({drop, 20, 1, 6});
                // A nonempty proper subset creates two disconnected components.
                int mask = faults.range(1, (1 << size) - 2);
                c.log("partition", mask, drop);
                for (int a = 0; a < size; ++a)
                    for (int b = 0; b < size; ++b)
                        if (((mask >> a) & 1) != ((mask >> b) & 1))
                            c.net.partition(a, b);
                int victim = faults.range(0, size - 1);
                int before = faults.range(1, 25);
                int downtime = faults.range(5, 25);
                c.proposeToLeaders();
                c.arm(static_cast<Boundary>(faults.range(0, 3)));
                c.run(before);
                c.crash(victim);
                c.proposeToLeaders();
                c.run(downtime);
                c.restart(victim);
                ++restarts;
                c.run(50 - before - downtime);
                c.log("heal");
                c.net.heal();
                c.proposeToLeaders();
                c.run(30);
            }
            c.log("reliable");
            c.net.configure({});
            c.run(150);
            ASSERT_GE(c.soleLeader(), 0);
            c.propose(c.soleLeader(), "final");
            c.run(100);
            for (const auto& history : c.applied) {
                ASSERT_EQ(history, c.applied.front());
                ASSERT_FALSE(history.empty());
                ASSERT_EQ(history.back().command, "final");
            }
            for (int i = 0; i < 4; ++i) cuts[i] += c.powerCuts[i];
            for (int i = 0; i < 6; ++i) images[i] += c.images[i];
            commits.push_back(c.applied.front().size());
            conflicts += c.truncated;
            checks += c.events;
            ASSERT_GE(c.soleLeader(), 0);
            ASSERT_FALSE(HasFailure());
            termsWithLeader += c.winners.size();
            elections.push_back(c.winners.size());
            if (size == 3) ++three;
            else ++five;
            ++completed;
        } catch (const std::exception& error) {
            FAIL() << error.what();
        }
    }
    if (trace.is_open()) {
        trace.close();
        ASSERT_TRUE(trace.good());
    }
    std::cout << "Crash images before/after write, fsync, directory fsync:";
    for (auto count : images) {
        EXPECT_GT(count, 0u);
        std::cout << ' ' << count;
    }
    std::cout << '\n';
    std::cout << "Power cuts before/after write, before/after fsync: "
              << cuts[0] << '/' << cuts[1] << '/' << cuts[2] << '/' << cuts[3] << '\n';
    std::sort(commits.begin(), commits.end());
    double middle = (commits[(completed - 1) / 2] + commits[completed / 2]) / 2.0;
    std::cout << "Committed entries per seed (min/median/max): "
              << commits.front() << '/' << middle << '/' << commits.back() << '\n'
              << "Seeds with conflicting truncation: " << conflicts << '\n'
              << "Invariant checks: " << checks << '\n';
    std::sort(elections.begin(), elections.end());
    double median = (elections[(completed - 1) / 2] + elections[completed / 2]) / 2.0;
    std::cout << "Crash/restart pairs: " << restarts << '\n'
              << "Successful elections per seed (min/median/max): "
              << elections.front() << '/' << median << '/' << elections.back() << '\n';
    std::cout << "Seeds completed: " << completed << " (3 nodes: " << three
              << ", 5 nodes: " << five << "), terms with a leader across runs: "
              << termsWithLeader << '\n';
}

} // namespace
} // namespace raftkv
