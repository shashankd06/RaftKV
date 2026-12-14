#pragma once
#include <cstdint>
#include <functional>
#include <set>
#include <vector>

namespace raftkv {

using Counter = std::uint64_t;
enum class Role { Follower, PreCandidate, Candidate, Leader };
enum class Kind { PreVote, PreVoteReply, RequestVote, VoteReply, AppendEntries, AppendReply };

struct Message {
    Kind kind;
    Counter term; // Actual term, even on PreVote. The probe asks about term + 1.
    Counter token = 0; // Probe attempt or heartbeat send tick, echoed by the receiver.
    bool granted = false;
};
struct Send { int to; Message message; };
using Outbox = std::vector<Send>;
struct HardState { Counter term = 0; int votedFor = -1; };

class Node {
public:
    using Timeout = std::function<int()>;
    static constexpr int heartbeatInterval = 3;

    Node(int id, int size, Timeout draw, HardState recovered = {});
    Outbox tick();
    Outbox receive(int from, Message msg);
    Role role() const { return current; }
    HardState state() const { return hard; }

private:
    void resetTimer();
    void follow(Counter term);
    Outbox broadcast(Message msg) const;
    Outbox startElection();
    Outbox lead();
    bool hasQuorum() const;

    int id, size;
    Timeout draw;
    HardState hard;
    Role current = Role::Follower;
    Counter now = 0, deadline = 0, timeout = 0, attempt = 0;
    bool heardLeader = false;
    std::set<int> votes;
    std::vector<Counter> contact;
    Counter elected = 0;
};

} // namespace raftkv
