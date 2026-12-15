#include "tests/cluster.h"
#include "tools/linearizable.h"
#include <gtest/gtest.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>

namespace raftkv {
namespace {
struct Directory {
    char path[32] = "./raftkv-history-XXXXXX";
    Directory() {
        if (!mkdtemp(path)) throw std::runtime_error("cannot create WAL directory");
    }
    ~Directory() {
        std::error_code error;
        std::filesystem::remove_all(path, error);
    }
};

struct Stats {
    Counter snapshots = 0, installs = 0, sent = 0, crashes = 0, postHits = 0;
    Counter unknown = 0, retries = 0, hits = 0, reads = 0, changes = 0, events = 0;
};

struct Clients {
    Cluster& cluster;
    Stats& stats;
    std::vector<Operation> history;
    Counter time = 0, active = 0, peak = 0;
    std::set<std::string> keys;
    struct Attempt { int id; Ticket ticket; std::size_t op; bool retry; };

    Attempt begin(int id, Args args, bool retry = false) {
        if (retry) ++stats.retries;
        peak = std::max(peak, ++active);
        keys.insert(args.at(args.front() == "RAFTKV.REQ" ? 4 : 1));
        history.push_back({args, ++time, {}, {}});
        cluster.log("invoke", time, id, encode(args), retry);
        return {id, cluster.start(id, args), history.size() - 1, retry};
    }

    void finish(const Attempt& attempt, bool drop = false) {
        --active;
        auto& op = history[attempt.op];
        // A dropped reply is genuinely unknown to the checker, even when
        // the simulation knows a result has already been computed.
        auto result = drop ? std::nullopt : cluster.poll(attempt.id, attempt.ticket);
        if (!result || result->reply == "-NOTLEADER" || result->reply == "-TRYAGAIN") {
            cluster.cancel(attempt.id, attempt.ticket);
            ++stats.unknown;
            cluster.log("timeout", op.invocation);
            return;
        }
        op.response = ++time;
        op.reply = result->reply;
        if (attempt.retry && result->duplicate) {
            ++stats.hits;
            if (cluster.covered(attempt.id, op.args)) ++stats.postHits;
        }
        if (op.args.front() == "GET") ++stats.reads;
        cluster.log("response", op.invocation, time, op.reply, result->duplicate);
    }
};

// Keep the old leader's clock stopped while the majority advances.
// Safety must hold even before CheckQuorum has a chance to fire.
void minority(Clients& clients, int old, int size) {
    auto& c = clients.cluster;
    auto early = clients.begin(old, {"GET","x"});
    auto probes = c.outgoing();
    std::vector<Send> delayed;
    for (auto& send : probes) {
        auto replies = c.step(send.to, old, send.message);
        delayed.push_back({send.to, replies.at(0).message});
    }
    c.pausedClock = old;
    c.isolate(old);
    c.run(120);
    int fresh = -1;
    for (int i = 0; i < size; ++i)
        if (i != old && c.isLeader(i)) fresh = i;
    ASSERT_GE(fresh, 0);
    auto write = clients.begin(fresh, {"SET","x","11"});
    c.run(10);
    clients.finish(write);
    ASSERT_EQ(clients.history.back().reply, "+OK");
    auto late = clients.begin(old, {"GET","x"});
    for (auto& ack : delayed) c.step(old, ack.to, ack.message);
    ASSERT_FALSE(c.poll(old, late.ticket)) << "isolated leader answered a new read";
    clients.finish(early);
    clients.finish(late);
    c.pausedClock = -1;
    c.net.heal();
    c.run(60);
    auto retry = clients.begin(fresh, {"GET","x"}, true);
    c.run(6);
    clients.finish(retry);
    ASSERT_EQ(clients.history.back().reply, "$11");
}

TEST(Read, MinorityAfterMajorityWrite) {
    Directory directory;
    Cluster c(3, 715, nullptr, directory.path);
    Stats stats;
    Clients clients{c, stats};
    c.run(100);
    ASSERT_GE(c.soleLeader(), 0);
    minority(clients, c.soleLeader(), 3);
    EXPECT_TRUE(linearizable(clients.history));
}

void contention(Clients& clients, int leader, SplitMix64& random) {
    for (int batch = 0; batch < 16; ++batch) {
        std::vector<Clients::Attempt> pending;
        for (int i = 0; i < 8; ++i) {
            std::string key = random.range(0, 1) ? "visits" : "x";
            Args args{"GET", key};
            if (i % 4) args = {"RAFTKV.REQ", "hot" + std::to_string(i),
                               std::to_string(batch+1), "INCR", key};
            pending.push_back(clients.begin(leader, args));
        }
        clients.cluster.run(20);
        for (auto& attempt : pending) clients.finish(attempt, batch % 5 == 0 && attempt.op == pending.back().op);
        for (auto& attempt : pending) {
            auto args = clients.history[attempt.op].args;
            while (!clients.history[attempt.op].response) {
                ASSERT_LT(clients.history.size(), 300u);
                attempt = clients.begin(leader, args, true);
                clients.cluster.run(10);
                clients.finish(attempt);
            }
        }
    }
}

void histories(bool hot, bool power = false) {
    const char* selected = std::getenv("RAFTKV_SEED");
    unsigned first = selected ? std::stoul(selected) : 0;
    ASSERT_LT(first, 1000u);
    std::ofstream trace;
    if (const char* path = std::getenv("RAFTKV_TRACE")) {
        ASSERT_NE(selected, nullptr);
        trace.open(path);
        ASSERT_TRUE(trace);
    }
    std::ofstream metrics;
    if (const char* path = std::getenv("RAFTKV_METRICS")) {
        metrics.open(path);
        ASSERT_TRUE(metrics);
        metrics << "seed,keys,peak,attempts,timeouts,unresolved_writes,checker_ns\n";
    }
    Counter maxPeak = 0, unresolved = 0;
    Stats stats;
    std::vector<int> counts;
    std::chrono::nanoseconds checkerTime{};
    for (unsigned seed = first; seed < (selected ? first + 1 : 1000); ++seed) {
        auto exercise = [&] {
            SCOPED_TRACE(seed);
            try {
                Directory directory;
                int size = seed % 2 ? 5 : 3;
                Cluster c(size, seed, trace.is_open() ? &trace : nullptr, power ? "" : directory.path, power);
                c.threshold = 5;
                SplitMix64 random(seed + 4);
                Clients clients{c, stats};
                auto initialUnknown = stats.unknown;
                for (int t = 0; t < 200 && c.soleLeader() < 0; ++t) c.run(1);
                int leader = c.soleLeader();
                ASSERT_GE(leader, 0);
                auto premature = c.start(leader, {"GET","x"});
                ASSERT_EQ(c.poll(leader, premature).value_or(Result{}).reply, "-TRYAGAIN");
                c.run(12);
                int follower = (leader + 1) % size;
                auto redirected = c.start(follower, {"GET","x"});
                ASSERT_EQ(c.poll(follower, redirected).value_or(Result{}).reply, "-NOTLEADER");
                c.pausedApply = leader;
                auto pending = clients.begin(leader, {"SET","x","3"});
                c.run(8);
                ASSERT_FALSE(c.deferred.empty());
                auto blocked = clients.begin(leader, {"GET","x"});
                c.run(6);
                ASSERT_FALSE(c.poll(leader, blocked.ticket)) << "read before apply";
                c.compact(leader);
                ASSERT_EQ(c.base(leader), 1u);
                c.resumeApply();
                clients.finish(pending);
                clients.finish(blocked);
                ASSERT_EQ(clients.history.back().reply, "$3");
                Counter startingTerm = c.term(leader);
                ASSERT_NO_FATAL_FAILURE(minority(clients, leader, size));
                leader = c.soleLeader();
                ASSERT_GE(leader, 0);
                if (hot) ASSERT_NO_FATAL_FAILURE(contention(clients, leader, random));
                Args req{"RAFTKV.REQ","alice","42","INCR","visits"};
                auto lost = clients.begin(leader, req);
                auto read = clients.begin(leader, {"GET","visits"});
                c.run(12);
                clients.finish(lost, true);
                clients.finish(read);

                // Hold one follower behind a generation. Alternate crashes
                // during local creation on a second follower and remote install.
                int lag = (leader + 1) % size;
                c.isolate(lag);
                c.cutNode = seed % 2 ? (leader + 2) % size : lag;
                c.cutPoint = (seed / 2) % (power ? 16 : 10);
                for (int batch = 0; batch < 4; ++batch) {
                    auto a = clients.begin(leader, {"INCR","visits"});
                    auto b = clients.begin(leader, {"SET","x",std::to_string(batch)});
                    c.run(10);
                    clients.finish(a);
                    clients.finish(b);
                    ASSERT_TRUE(clients.history[a.op].response);
                    ASSERT_TRUE(clients.history[b.op].response);
                }
                c.net.heal();
                c.run(45);
                ASSERT_EQ(c.snapshotCrashes, 1u);
                ASSERT_GT(c.base(lag), 0u);
                ASSERT_EQ(c.image(lag), c.image(leader));
                ASSERT_GT(c.sent, 0u);
                if (power) {
                    SplitMix64 bits(seed + 10000);
                    c.verifyCorruption(lag, bits);
                }
                auto saved = clients.begin(leader, req, true);
                c.run(10);
                clients.finish(saved);
                ASSERT_TRUE(clients.history.back().response);

                // Deliver a duplicate install after a newer entry has applied.
                ASSERT_TRUE(c.delayedInstall);
                auto duplicate = *c.delayedInstall;
                ASSERT_EQ(duplicate.to, lag);
                ASSERT_LT(duplicate.message.index, c.applied[lag].size());
                c.net.send(leader, lag, duplicate.message);
                c.run(4);
                ASSERT_EQ(c.image(lag), c.image(leader));

                // Kill the leader with a concurrent batch in flight. Timed-out
                // plain calls and each plain retry are independent operations.
                c.net.configure({random.range(8, 25), 30, 1, 5});
                Args ambiguous = hot ? Args{"RAFTKV.REQ","hot-crash","1","INCR","visits"}
                                     : Args{"INCR","visits"};
                auto plain = clients.begin(leader, ambiguous);
                auto other = clients.begin(leader, {"RAFTKV.REQ","other","1","SET","x","5"});
                c.run(random.range(1, 5));
                clients.finish(plain, true);
                clients.finish(other);
                c.crash(leader);
                c.run(35);
                c.net.configure({});
                c.run(100);
                int replacement = c.soleLeader();
                ASSERT_GE(replacement, 0);
                c.restart(leader);
                c.run(20);
                auto retry = clients.begin(replacement, req, true);
                auto again = clients.begin(replacement, ambiguous, true);
                c.run(15);
                clients.finish(retry);
                clients.finish(again);

                int rounds = random.range(2, 4);
                for (int round = 0; round < rounds; ++round) {
                    leader = c.soleLeader();
                    ASSERT_GE(leader, 0);
                    c.net.configure({random.range(5, 25), 25, 1, 6});
                    int isolated = round == 0 ? leader : random.range(0, size - 1);
                    c.isolate(isolated);
                    std::string key = random.range(0, 1) ? "visits" : "x";
                    Args write = round % 2 ? Args{"DEL", key} : Args{"SET", key, std::to_string(seed)};
                    Args wrapped{"RAFTKV.REQ", "client" + std::to_string(round), "1"};
                    wrapped.insert(wrapped.end(), write.begin(), write.end());
                    auto a = clients.begin(leader, wrapped);
                    auto b = clients.begin(leader, {"GET",key});
                    auto d = clients.begin(leader, {"RAFTKV.REQ", "r" + std::to_string(round), "1", round % 2 ? "INCR" : "DEL",key});
                    c.run(random.range(4, 18));
                    clients.finish(a);
                    clients.finish(b);
                    clients.finish(d);
                    c.run(30);
                    c.net.heal();
                    c.net.configure({});
                    c.run(100);
                    leader = c.soleLeader();
                    ASSERT_GE(leader, 0);
                    if (!clients.history[d.op].response) {
                        auto retryWrite = clients.begin(leader, clients.history[d.op].args, true);
                        c.run(10);
                        clients.finish(retryWrite);
                        ASSERT_TRUE(clients.history.back().response);
                    }
                    auto get = clients.begin(leader, {"GET",key}, !clients.history[b.op].response);
                    std::optional<Clients::Attempt> repeat;
                    if (!clients.history[a.op].response) repeat = clients.begin(leader, wrapped, true);
                    c.run(16);
                    clients.finish(get);
                    if (repeat) clients.finish(*repeat);
                }
                // Resolve all retriable attempts after healing. A plain write
                // retry is independent and cannot settle the original outcome.
                auto attempts = clients.history.size();
                Counter remaining = 0;
                for (std::size_t i = 0; i < attempts; ++i) {
                    if (clients.history[i].response) continue;
                    auto args = clients.history[i].args;
                    if (args[0] != "RAFTKV.REQ" && args[0] != "GET") ++remaining;
                    if (std::any_of(clients.history.begin()+i+1, clients.history.end(),
                        [&](const Operation& o) { return o.args == args && o.response; })) continue;
                    auto retryOp = clients.begin(leader, args, true);
                    c.run(12);
                    clients.finish(retryOp);
                    ASSERT_TRUE(clients.history.back().response);
                }
                ASSERT_EQ(remaining, hot ? 0u : 1u);
                unresolved += remaining;
                ASSERT_EQ(clients.active, 0u);
                ASSERT_EQ(clients.keys.size(), 2u);
                maxPeak = std::max(maxPeak, clients.peak);
                for (auto key : {"visits", "x"}) {
                    auto get = clients.begin(leader, {"GET",key});
                    c.run(6);
                    clients.finish(get);
                    ASSERT_TRUE(clients.history.back().response);
                }
                c.run(50);
                for (const auto& log : c.applied) ASSERT_EQ(log, c.applied.front());
                int previous = c.winners.at(startingTerm);
                for (auto [term, id] : c.winners) {
                    if (term <= startingTerm) continue;
                    if (id != previous) ++stats.changes;
                    previous = id;
                }
                stats.events += c.events;
                stats.snapshots += c.snapshots;
                stats.installs += c.installs;
                stats.sent += c.sent;
                stats.crashes += c.snapshotCrashes;
                counts.push_back(int(clients.history.size()));
                auto start = std::chrono::steady_clock::now();
                bool valid = linearizable(clients.history);
                auto duration = std::chrono::steady_clock::now() - start;
                checkerTime += duration;
                if (metrics.is_open())
                    metrics << seed << ',' << clients.keys.size() << ',' << clients.peak << ','
                            << clients.history.size() << ',' << stats.unknown - initialUnknown << ','
                            << remaining << ',' << duration.count() << '\n';
                ASSERT_TRUE(valid);
            } catch (const std::exception& error) {
                FAIL() << error.what();
            }
        };
        exercise();
    }
    if (counts.empty()) return;
    if (metrics.is_open()) {
        metrics.close();
        ASSERT_TRUE(metrics.good());
    }
    if (trace.is_open()) {
        trace.close();
        ASSERT_TRUE(trace.good());
    }
    std::sort(counts.begin(), counts.end());
    auto n = counts.size();
    std::cout << "Linearizable histories: " << n << "\nOps per seed (min/median/max): "
              << counts.front() << '/' << (counts[(n-1)/2] + counts[n/2]) / 2.0
              << '/' << counts.back() << "\nUNKNOWN: " << stats.unknown
              << "\nKeys: 2 max in flight: " << maxPeak << " unresolved writes: " << unresolved
              << "\nRetries: " << stats.retries << "\nDedup hits on retries: " << stats.hits
              << "\nReadIndex GETs: " << stats.reads << "\nLeader changes: " << stats.changes
              << "\nSnapshots: " << stats.snapshots << " sent: " << stats.sent
              << " installed: " << stats.installs << " interrupted: " << stats.crashes
              << " post-snapshot dedup: " << stats.postHits
              << "\nInvariant checks: " << stats.events
              << "\nChecker only (ns): " << checkerTime.count() << '\n';
    EXPECT_GE(stats.hits, n);
    EXPECT_GE(stats.changes, n);
}
TEST(History, SeededClients) { histories(false); }
TEST(History, SnapshotPower) { histories(false, true); }
TEST(History, HighContention) { histories(true); }
} // namespace
} // namespace raftkv
