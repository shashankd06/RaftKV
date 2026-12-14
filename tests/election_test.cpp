#include "raft/node.h"
#include "transport/sim_transport.h"
#include <gtest/gtest.h>
#include <iostream>
#include <map>
#include <memory>
#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <vector>

namespace raftkv {
namespace {

class Cluster {
public:
    Cluster(int size, unsigned seed, std::ostream* trace = nullptr)
        : net(seed), size(size), timers(seed + 1), nodes(size), saved(size), trace(trace) {
        log("seed", seed, size);
        for (int i = 0; i < size; ++i) {
            restart(i);
            net.onReceive(i, [this, i](int from, const Message& msg) {
                packet("receive", from, i, msg);
                process(i, nodes[i]->receive(from, msg));
            });
        }
    }

    void run(int ticks) {
        for (int tick = 0; tick < ticks; ++tick) {
            ++elapsed;
            for (int i = 0; i < size; ++i)
                if (nodes[i]) process(i, nodes[i]->tick());
            net.tick();
        }
    }

    void isolate(int id) {
        for (int i = 0; i < size; ++i) {
            net.partition(id, i);
            net.partition(i, id);
        }
    }

    void crash(int id) {
        log("crash", id);
        net.crash(id);
        nodes[id].reset();
    }

    void restart(int id) {
        log("start", id, saved[id].term, saved[id].votedFor);
        nodes[id] = std::make_unique<Node>(id, size, [this, id] {
            int timeout = timers.range(15, 30);
            log("timeout", id, timeout);
            return timeout;
        }, saved[id]);
        net.restart(id);
    }

    bool isLeader(int id) const { return nodes[id] && nodes[id]->role() == Role::Leader; }

    int soleLeader() const {
        int leader = -1;
        for (int i = 0; i < size; ++i) {
            if (isLeader(i)) {
                if (leader != -1) return -1;
                leader = i;
            }
        }
        return leader;
    }

    template<class... Values>
    void log(const char* event, Values... values) {
        if (!trace) return;
        *trace << elapsed << ' ' << event;
        ((*trace << ' ' << values), ...);
        *trace << '\n';
    }

    Counter term(int id) const { return saved.at(id).term; }
    SimTransport<Message> net;
    std::map<Counter, int> winners;

private:
    void packet(const char* event, int from, int to, const Message& msg) {
        log(event, from, to, int(msg.kind), msg.term, msg.token, msg.granted);
    }

    void process(int id, const Outbox& out) {
        // Model atomic stable memory until Phase 3 adds real disk failures.
        saved[id] = nodes[id]->state();
        log("state", id, int(nodes[id]->role()), term(id), saved[id].votedFor);
        // Observe every event, even if a later packet deposes this leader
        // in the same tick. Keep earlier winners across crashes and partitions.
        if (nodes[id]->role() == Role::Leader) {
            auto winner = winners.emplace(term(id), id).first;
            ASSERT_EQ(winner->second, id) << "term " << term(id) << " tick " << elapsed;
        }
        for (const auto& send : out) {
            packet("send", id, send.to, send.message);
            net.send(id, send.to, send.message);
        }
    }

    int size;
    SplitMix64 timers;
    std::vector<std::unique_ptr<Node>> nodes;
    std::vector<HardState> saved;
    std::ostream* trace;
    int elapsed = 0;
};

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
    int restarts = 0;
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
        int size = seed % 2 ? 5 : 3;
        Cluster c(size, seed, trace.is_open() ? &trace : nullptr);
        SplitMix64 faults(seed + 2);
        c.run(100);
        ASSERT_GE(c.soleLeader(), 0);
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
            c.run(before);
            c.crash(victim);
            c.run(downtime);
            c.restart(victim);
            ++restarts;
            c.run(50 - before - downtime);
            c.log("heal");
            c.net.heal();
            c.run(30);
        }
        c.log("reliable");
        c.net.configure({});
        c.run(200);
        ASSERT_GE(c.soleLeader(), 0);
        ASSERT_FALSE(HasFailure());
        termsWithLeader += c.winners.size();
        elections.push_back(c.winners.size());
        if (size == 3) ++three;
        else ++five;
        ++completed;
    }
    if (trace.is_open()) {
        trace.close();
        ASSERT_TRUE(trace.good());
    }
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
