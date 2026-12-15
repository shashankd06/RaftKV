#pragma once
#include <cstdint>
#include <functional>
#include <set>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace raftkv {

using Counter = std::uint64_t;
enum class Role { Follower, PreCandidate, Candidate, Leader };
enum class Kind { PreVote, PreVoteReply, RequestVote, VoteReply, AppendEntries, AppendReply, InstallSnapshot, SnapshotReply };

struct Entry {
    Counter term;
    std::string command; // Empty is reserved for the leader's no-op.
    bool operator==(const Entry& other) const {
        return term == other.term && command == other.command;
    }
};

struct Message {
    Kind kind;
    Counter term; // Actual term, even on PreVote. The probe asks about term + 1.
    Counter token = 0; // Probe attempt or heartbeat send tick, echoed by the receiver.
    bool granted = false;
    // Vote: candidate tail. Append: preceding entry. Reply: matched or rejected index.
    Counter index = 0;
    Counter logTerm = 0;
    Counter leaderCommit = 0;
    std::optional<Entry> entry;
    Counter readId = 0;
    std::string snapshot;
    Counter compactedTo = 0; // Append rejection hint only.
};
struct Send { int to; Message message; };
using Outbox = std::vector<Send>;
struct HardState {
    Counter term = 0;
    int votedFor = -1;
    std::vector<Entry> log{{0, ""}}; // The sentinel holds the last included term.
    Counter base = 0;
    std::string snapshot;
    Counter last() const { return base + log.size() - 1; }
    const Entry& at(Counter index) const { return log.at(index - base); }
};

enum class ReadStatus { Pending, Ready, Aborted };

class Node {
public:
    using Timeout = std::function<int()>;
    static constexpr int heartbeatInterval = 3;

    Node(int id, int size, Timeout draw, HardState recovered = {});
    void compact(Counter index, std::string image);
    Outbox tick();
    Outbox receive(int from, Message msg);
    int leaderHint() const { return knownLeader; }
    Role role() const { return current; }
    Outbox propose(std::string command);
    Outbox beginRead(Counter& context);
    ReadStatus pollRead(Counter context, Counter applied);
    void cancelRead(Counter context) { reads.erase(context); }
    Counter commitIndex() const { return committed; }
    std::vector<Entry> takeCommitted();
    const HardState& state() const { return hard; }

private:
    void resetTimer();
    void follow(Counter term);
    Outbox broadcast(Message msg) const;
    Outbox startElection();
    Outbox lead();
    Counter last() const { return hard.last(); }
    bool upToDate(const Message& msg) const;
    Message appendFor(int peer) const;
    Outbox replicate() const;
    Outbox install(int from, const Message& msg);
    Outbox append(int from, const Message& msg);
    Outbox acknowledge(int from, const Message& msg);
    void advanceCommit();
    bool hasQuorum() const;

    int id, size;
    int knownLeader = -1;
    Timeout draw;
    HardState hard;
    Role current = Role::Follower;
    Counter now = 0, deadline = 0, timeout = 0, attempt = 0;
    bool heardLeader = false;
    std::set<int> votes;
    std::vector<Counter> contact;
    struct Round {
        Counter index;
        std::set<int> replies;
    };
    Counter nextRead = 0;
    std::map<Counter, Round> reads;
    Counter elected = 0;
    Counter committed = 0, delivered = 0;
    std::vector<Counter> next, matched;
};

} // namespace raftkv
