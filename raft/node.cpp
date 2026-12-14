#include "raft/node.h"
#include <algorithm>
#include <stdexcept>
#include <utility>

namespace raftkv {

Node::Node(int id, int size, Timeout draw, HardState recovered)
    : id(id), size(size), draw(std::move(draw)), hard(recovered) {
    if ((size != 3 && size != 5) || id < 0 || id >= size)
        throw std::invalid_argument("expected a member of a 3 or 5 voter group");
    resetTimer();
}

void Node::resetTimer() {
    int ticks = draw();
    if (ticks <= heartbeatInterval)
        throw std::invalid_argument("election timeout must exceed heartbeat interval");
    timeout = ticks;
    deadline = now + timeout;
}

void Node::follow(Counter term) {
    // Raft Fig. 2: stepping down in the same term must preserve our vote.
    if (term > hard.term) hard = {term, -1};
    current = Role::Follower;
    heardLeader = false;
    resetTimer();
}

Outbox Node::broadcast(Message msg) const {
    Outbox out;
    for (int peer = 0; peer < size; ++peer)
        if (peer != id) out.push_back({peer, msg});
    return out;
}

Outbox Node::startElection() {
    current = Role::Candidate;
    hard = {hard.term + 1, id};
    votes = {id};
    resetTimer();
    return broadcast({Kind::RequestVote, hard.term});
}

Outbox Node::lead() {
    current = Role::Leader;
    elected = now;
    contact.assign(size, 0);
    return broadcast({Kind::AppendEntries, hard.term, now});
}

bool Node::hasQuorum() const {
    if (now - elected < timeout) return true;
    int active = 1;
    for (int peer = 0; peer < size; ++peer)
        if (peer != id && now - contact[peer] < timeout) ++active;
    return active > size / 2;
}

Outbox Node::tick() {
    ++now;
    if (current == Role::Leader) {
        if (!hasQuorum()) follow(hard.term);
        else if ((now - elected) % heartbeatInterval == 0)
            return broadcast({Kind::AppendEntries, hard.term, now});
        return {};
    }
    if (now < deadline) return {};

    // Probe without inflating the term while cut off from a majority.
    current = Role::PreCandidate;
    heardLeader = false;
    votes = {id};
    resetTimer();
    return broadcast({Kind::PreVote, hard.term, ++attempt});
}

Outbox Node::receive(int from, Message msg) {
    if (from < 0 || from >= size || from == id) return {};

    if (msg.kind == Kind::PreVote) {
        bool willing = msg.term >= hard.term && current != Role::Leader && !heardLeader;
        return {{from, {Kind::PreVoteReply, hard.term, msg.token, willing}}};
    }
    if (msg.term > hard.term) follow(msg.term);
    bool sameTerm = msg.term == hard.term;
    switch (msg.kind) {
    case Kind::PreVoteReply:
        // A voter behind us can still support our prospective term.
        if (current == Role::PreCandidate && msg.token == attempt && msg.granted) {
            votes.insert(from);
            if (votes.size() > size / 2) return startElection();
        }
        break;
    case Kind::RequestVote: {
        // All Phase 1 logs are empty, so every candidate is equally up to date.
        bool grant = sameTerm && (hard.votedFor == -1 || hard.votedFor == from);
        if (grant) {
            hard.votedFor = from;
            resetTimer();
        }
        return {{from, {Kind::VoteReply, hard.term, 0, grant}}};
    }
    case Kind::VoteReply:
        if (current == Role::Candidate && sameTerm && msg.granted) {
            votes.insert(from);
            if (votes.size() > size / 2) return lead();
        }
        break;
    case Kind::AppendEntries:
        if (sameTerm) {
            follow(msg.term);
            heardLeader = true;
        }
        return {{from, {Kind::AppendReply, hard.term, msg.token, sameTerm}}};
    case Kind::AppendReply:
        // Use our own send tick. Replaying an old reply cannot renew contact.
        if (current == Role::Leader && sameTerm && msg.granted && msg.token <= now)
            contact[from] = std::max(contact[from], msg.token);
        break;
    case Kind::PreVote:
        break; // Handled before term comparison.
    }
    return {};
}

} // namespace raftkv
