#pragma once
#include "storage/replica.h"
#include <algorithm>
#include <gtest/gtest.h>
#include <map>
#include <stdexcept>

namespace raftkv {

// A transition changes at most one replica. Check affected pairs immediately.
// No-op network events preserve all previously checked relationships.
class Invariants {
public:
    using Log = std::vector<Entry>;
    explicit Invariants(int size) : saved(size), applied(size), leading(size) {}

    void check(int id, Replica* node) {
        ++events;
        if (!node) {
            leading[id] = false;
            applied[id].clear();
            return; // Crash leaves the last durable image in comparisons.
        }
        const auto& state = node->state();
        // Expand the certified prefix only inside the oracle. Replicas use
        // exclusively their own snapshot and WAL to rebuild application state.
        Log expanded;
        if (state.base) {
            if (state.base >= certified.size() || state.log.front().term != certified[state.base].term)
                fail("uncertified snapshot", id);
            expanded.assign(certified.begin(), certified.begin() + state.base + 1);
            expanded.insert(expanded.end(), state.log.begin() + 1, state.log.end());
        }
        const auto& log = state.base ? expanded : state.log;
        if (state.term < saved[id].term) fail("term rollback", id);
        if (state.votedFor >= 0) {
            auto prior = votes.emplace(std::make_pair(id, state.term), state.votedFor).first;
            if (prior->second != state.votedFor) fail("double vote", id);
        }
        const auto& before = saved[id];
        bool leader = node->role() == Role::Leader;
        bool elected = leader && !leading[id];
        bool changed = log != before.log;
        if (leader && !prefix(before.log, log))
            fail("Leader Append-Only", id);
        if (changed && !prefix(before.log, log)) truncated = true;

        auto& history = applied[id];
        auto commit = node->commitIndex();
        if (commit < history.size() || commit >= log.size()) fail("commit index", id);
        if (history.size() < state.base) {
            if (!std::equal(history.begin(), history.end(), certified.begin() + 1))
                fail("snapshot changed applied prefix", id);
            history.assign(certified.begin() + 1, certified.begin() + state.base + 1);
        }
        auto ready = node->takeCommitted();
        for (const auto& entry : ready) {
            history.push_back(entry);
            if (onApply) onApply(id, history.size(), entry);
        }
        if (history.size() != commit ||
            !std::equal(history.begin(), history.end(), log.begin() + 1))
            fail("apply order", id);

        if (changed || !ready.empty()) {
            for (std::size_t peer = 0; peer < saved.size(); ++peer) {
                if (peer == std::size_t(id)) continue;
                const auto& other = saved[peer].log;
                bool samePrefix = true;
                for (std::size_t i = 1; i < std::min(log.size(), other.size()); ++i) {
                    if (!(log[i] == other[i])) samePrefix = false;
                    if (!samePrefix && log[i].term == other[i].term)
                        fail("Log Matching", id);
                }
                if (!prefix(history, applied[peer]) && !prefix(applied[peer], history))
                    fail("State Machine Safety", id);
            }
        }

        if (changed) saved[id].log = log;
        saved[id].term = state.term;
        saved[id].votedFor = state.votedFor;
        leading[id] = leader;
        if (elected) {
            auto winner = winners.emplace(state.term, id).first;
            if (winner->second != id) fail("Election Safety", id);
            electedLogs.emplace(state.term, log);
        }

        // A current-term entry on a majority is safe even before replies arrive.
        // Count only the entry's own term, never copies accumulated in a later term.
        if (changed) {
            for (std::size_t i = certified.size(); i < log.size(); ++i) {
                if (log[i].term != state.term) continue;
                std::size_t copies = 0;
                for (const auto& replica : saved)
                    if (replica.log.size() > i && replica.log[i] == log[i]) ++copies;
                if (copies > saved.size() / 2) {
                    while (certified.size() <= i) {
                        certified.push_back(log[certified.size()]);
                        certifiedIn.push_back(state.term);
                    }
                }
            }
        }
        // Keep a test-only record across restarts. Never feed it into Node.
        if (!ready.empty()) {
            if (!prefix(observed, history) && !prefix(history, observed)) {
                auto describe = [](const Log& entries) {
                    std::string result;
                    for (const auto& entry : entries)
                        result += " [" + std::to_string(entry.term) + "," + entry.command + "]";
                    return result;
                };
                ADD_FAILURE() << ("State Machine Safety: previously applied" +
                    describe(observed) + " vs node " + std::to_string(id) + describe(history));
            }
            else if (history.size() > observed.size()) observed = history;
        }
        if (verifyQuorum && commit >= certified.size()) fail("commit without current-term quorum", id);
        if (verifyQuorum && !ready.empty() && !std::equal(history.begin(), history.end(), certified.begin() + 1))
            fail("applied outside committed prefix", id);
        // Every certified prefix must retain a physical majority, including
        // while crashed replicas are represented by their last durable image.
        if (changed && certified.size() > 1) {
            std::size_t copies = 0;
            for (const auto& replica : saved)
                if (prefix(certified, replica.log)) ++copies;
            if (copies <= saved.size() / 2) fail("lost committed prefix", id);
        }
        if (changed || elected) {
            for (const auto& [term, initial] : electedLogs)
                for (std::size_t i = 1; i < certified.size() && certifiedIn[i] < term; ++i)
                    if (initial.size() <= i || !(initial[i] == certified[i]))
                        fail("Leader Completeness", id);
        }
    }

    std::function<void(int, Counter, const Entry&)> onApply;
    std::vector<HardState> saved;
    std::vector<Log> applied;
    std::map<Counter, int> winners;
    bool truncated = false;
    Counter events = 0;

private:
    static bool prefix(const Log& a, const Log& b) {
        return a.size() <= b.size() && std::equal(a.begin(), a.end(), b.begin());
    }
    [[noreturn]] void fail(const char* property, int id) const {
        throw std::logic_error(std::string(property) + " at event " +
                               std::to_string(events) + " on node " + std::to_string(id));
    }
    std::vector<bool> leading;
    std::map<Counter, Log> electedLogs;
    static constexpr bool verifyQuorum = true;
    std::map<std::pair<int, Counter>, int> votes;
    Log observed;
    Log certified{{0, ""}};
    std::vector<Counter> certifiedIn{0};
};

} // namespace raftkv
