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
    Counter unknown = 0, retries = 0, hits = 0, reads = 0, changes = 0, events = 0;
};

struct Clients {
    Cluster& cluster;
    Stats& stats;
    std::vector<Operation> history;
    Counter time = 0;
    struct Attempt { int id; Ticket ticket; std::size_t op; bool retry; };

    Attempt begin(int id, Args args, bool retry = false) {
        if (retry) ++stats.retries;
        history.push_back({args, ++time, {}, {}});
        cluster.log("invoke", time, id, encode(args), retry);
        return {id, cluster.start(id, args), history.size() - 1, retry};
    }

    void finish(const Attempt& attempt, bool drop = false) {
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
        if (attempt.retry && result->duplicate) ++stats.hits;
        if (op.args.front() == "GET") ++stats.reads;
        cluster.log("response", op.invocation, time, op.reply, result->duplicate);
    }
};

TEST(History, SeededClients) {
    const char* selected = std::getenv("RAFTKV_SEED");
    unsigned first = selected ? std::stoul(selected) : 0;
    ASSERT_LT(first, 1000u);
    std::ofstream trace;
    if (const char* path = std::getenv("RAFTKV_TRACE")) {
        ASSERT_NE(selected, nullptr);
        trace.open(path);
        ASSERT_TRUE(trace);
    }
    Stats stats;
    std::vector<int> counts;
    std::chrono::nanoseconds checkerTime{};
    for (unsigned seed = first; seed < (selected ? first + 1 : 1000); ++seed) {
        SCOPED_TRACE(seed);
        try {
            Directory directory;
            int size = seed % 2 ? 5 : 3;
            Cluster c(size, seed, trace.is_open() ? &trace : nullptr, directory.path);
            SplitMix64 random(seed + 4);
            Clients clients{c, stats};
            c.run(100);
            int leader = c.soleLeader();
            ASSERT_GE(leader, 0);
            Counter startingTerm = c.term(leader);
            Args req{"RAFTKV.REQ","alice","42","INCR","visits"};
            auto lost = clients.begin(leader, req);
            auto read = clients.begin(leader, {"GET","visits"});
            c.run(12);
            clients.finish(lost, true);
            clients.finish(read);

            // Kill the leader with a concurrent batch in flight. Timed-out
            // plain calls and each plain retry are independent operations.
            c.net.configure({random.range(8, 25), 30, 1, 5});
            auto plain = clients.begin(leader, {"INCR","visits"});
            auto other = clients.begin(leader, {"SET","x","5"});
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
            auto again = clients.begin(replacement, {"INCR","visits"}, true);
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
                auto d = clients.begin(leader, {round % 2 ? "INCR" : "DEL",key});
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
                auto get = clients.begin(leader, {"GET",key});
                std::optional<Clients::Attempt> repeat;
                if (!clients.history[a.op].response) repeat = clients.begin(leader, wrapped, true);
                c.run(16);
                clients.finish(get);
                if (repeat) clients.finish(*repeat);
            }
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
            counts.push_back(int(clients.history.size()));
            auto start = std::chrono::steady_clock::now();
            bool valid = linearizable(clients.history);
            checkerTime += std::chrono::steady_clock::now() - start;
            ASSERT_TRUE(valid);
        } catch (const std::exception& error) {
            FAIL() << error.what();
        }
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
              << "\nRetries: " << stats.retries << "\nDedup hits on retries: " << stats.hits
              << "\nReadIndex GETs: " << stats.reads << "\nLeader changes: " << stats.changes
              << "\nInvariant checks: " << stats.events
              << "\nChecker only (ns): " << checkerTime.count() << '\n';
    EXPECT_GE(stats.hits, n);
    EXPECT_GE(stats.changes, n);
}
} // namespace
} // namespace raftkv
