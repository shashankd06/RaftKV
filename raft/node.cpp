#include "raft/node.h"
#include <algorithm>
#include <stdexcept>
#include <utility>

namespace raftkv {

Node::Node(int id, int size, Timeout draw, HardState recovered)
    : id(id), size(size), draw(std::move(draw)), hard(std::move(recovered)) {
    committed = delivered = hard.base;
    if (hard.log.empty()) throw std::invalid_argument("invalid recovery");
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
    if (term > hard.term) {
        hard.term = term;
        hard.votedFor = -1;
    }
    knownLeader = -1;
    reads.clear();
    current = Role::Follower;
    heardLeader = false;
    resetTimer();
}

Outbox Node::broadcast(Message msg) const {
    Outbox out;
    msg.index = last();
    msg.logTerm = hard.log.back().term;
    for (int peer = 0; peer < size; ++peer)
        if (peer != id) out.push_back({peer, msg});
    return out;
}

Outbox Node::startElection() {
    current = Role::Candidate;
    ++hard.term;
    hard.votedFor = id;
    votes = {id};
    resetTimer();
    return broadcast({Kind::RequestVote, hard.term});
}

Outbox Node::lead() {
    knownLeader = id;
    current = Role::Leader;
    elected = now;
    contact.assign(size, 0);
    next.assign(size, last() + 1);
    matched.assign(size, 0);
    // Section 5.4.2: establish a current-term commitment even without clients.
    hard.log.push_back({hard.term, ""});
    return replicate();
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
            return replicate();
        return {};
    }
    if (now < deadline) return {};

    // Probe without inflating the term while cut off from a majority.
    knownLeader = -1;
    current = Role::PreCandidate;
    heardLeader = false;
    votes = {id};
    resetTimer();
    return broadcast({Kind::PreVote, hard.term, ++attempt});
}

Outbox Node::receive(int from, Message msg) {
    if (from < 0 || from >= size || from == id) return {};

    if (msg.kind == Kind::PreVote) {
        bool willing = msg.term >= hard.term && current != Role::Leader && !heardLeader && upToDate(msg);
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
        bool grant = sameTerm && (hard.votedFor == -1 || hard.votedFor == from) && upToDate(msg);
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
    case Kind::InstallSnapshot:
        if (sameTerm) return install(from, msg);
        return {{from, {Kind::SnapshotReply, hard.term, msg.token}}};
    case Kind::SnapshotReply:
        if (sameTerm && current == Role::Leader && msg.granted)
            return acknowledge(from, msg);
        break;
    case Kind::AppendEntries:
        if (sameTerm) return append(from, msg);
        return {{from, {Kind::AppendReply, hard.term, msg.token, false, msg.index}}};
    case Kind::AppendReply:
        if (current == Role::Leader && sameTerm) return acknowledge(from, msg);
        break;
    case Kind::PreVote:
        break; // Handled before term comparison.
    }
    return {};
}

bool Node::upToDate(const Message& msg) const {
    if (msg.logTerm != hard.log.back().term) return msg.logTerm > hard.log.back().term;
    return msg.index >= last();
}

Outbox Node::propose(std::string command) {
    if (current != Role::Leader || command.empty()) return {};
    hard.log.push_back({hard.term, std::move(command)});
    return replicate();
}

Message Node::appendFor(int peer) const {
    Counter prev = next[peer] - 1;
    if (prev < hard.base) {
        Message snapshot{Kind::InstallSnapshot, hard.term, now, false, hard.base, hard.log.front().term};
        snapshot.snapshot = hard.snapshot;
        return snapshot;
    }
    Message msg{Kind::AppendEntries, hard.term, now, false, prev, hard.at(prev).term, committed};
    if (prev < last()) msg.entry = hard.at(prev + 1);
    return msg;
}

Outbox Node::replicate() const {
    Outbox out;
    for (int peer = 0; peer < size; ++peer)
        if (peer != id) out.push_back({peer, appendFor(peer)});
    return out;
}

void Node::compact(Counter index, std::string image) {
    if (index <= hard.base || index > delivered || image.empty())
        throw std::logic_error("invalid compaction boundary");
    hard.log.erase(hard.log.begin(), hard.log.begin() + (index - hard.base));
    hard.log.front().command.clear();
    hard.base = index;
    hard.snapshot = std::move(image);
}

Outbox Node::install(int from, const Message& msg) {
    follow(msg.term);
    knownLeader = from;
    heardLeader = true;
    // Section 7. Already committed implies the same prefix, so even a
    // delayed duplicate can safely acknowledge its original index.
    if (msg.index > committed) {
        if (msg.index <= last() && hard.at(msg.index).term == msg.logTerm) {
            hard.log.erase(hard.log.begin(), hard.log.begin() + (msg.index - hard.base));
            hard.log.front().command.clear();
        } else {
            hard.log.assign(1, Entry{msg.logTerm, ""});
        }
        hard.base = committed = delivered = msg.index;
        hard.snapshot = msg.snapshot;
    }
    return {{from, {Kind::SnapshotReply, hard.term, msg.token, true, msg.index}}};
}

Outbox Node::append(int from, const Message& msg) {
    follow(msg.term);
    knownLeader = from;
    heardLeader = true;
    Message reply{Kind::AppendReply, hard.term, msg.token, false, msg.index};
    // A read probe proves contact only. It cannot match or commit a log slot.
    if (msg.readId && !msg.entry && !msg.index && !msg.leaderCommit) {
        reply.readId = msg.readId;
        reply.granted = true;
        return {{from, reply}};
    }
    if (msg.index < hard.base) {
        reply.compactedTo = hard.base;
        return {{from, reply}};
    }
    if (msg.index > last() || hard.at(msg.index).term != msg.logTerm)
        return {{from, reply}};

    // A delayed shorter RPC proves only its own prefix. It cannot erase or
    // commit an unverified suffix (Raft Figure 2, AppendEntries steps 3-5).
    Counter end = msg.index;
    if (msg.entry) {
        ++end;
        if (end <= last() && hard.at(end).term != msg.entry->term) {
            if (end <= committed) throw std::logic_error("committed conflict");
            hard.log.resize(end - hard.base);
        }
        if (end > last()) hard.log.push_back(*msg.entry);
    }
    committed = std::max(committed, std::min(msg.leaderCommit, end));
    reply.readId = msg.readId;
    reply.granted = true;
    reply.index = end;
    return {{from, reply}};
}

Outbox Node::acknowledge(int from, const Message& msg) {
    if (msg.token <= now) contact[from] = std::max(contact[from], msg.token);
    if (msg.granted && msg.readId) {
        auto round = reads.find(msg.readId);
        if (round != reads.end()) round->second.replies.insert(from);
        return {};
    }
    if (!msg.granted) {
        // The follower may have compacted after a lost success reply.
        // Probe its boundary, but never advance matched on a rejection.
        if (msg.index == next[from] - 1 && msg.compactedTo > msg.index &&
            msg.compactedTo <= last()) {
            next[from] = msg.compactedTo + 1;
            return {{from, appendFor(from)}};
        }
        // Ignore delayed failures for probes already superseded by success.
        if (msg.index == next[from] - 1 && msg.index > matched[from]) {
            --next[from];
            return {{from, appendFor(from)}};
        }
    } else if (msg.index > matched[from] && msg.index <= last()) {
        matched[from] = msg.index;
        next[from] = msg.index + 1;
        advanceCommit();
        if (next[from] <= last()) return {{from, appendFor(from)}};
    }
    return {};
}

Outbox Node::beginRead(Counter& context) {
    context = 0;
    if (current != Role::Leader || hard.at(committed).term != hard.term) return {};
    // The heartbeat proves leadership only. Use the common sentinel and
    // advertise no additional commitment or follower replication progress.
    context = ++nextRead;
    reads.emplace(context, Round{committed, {id}});
    Message probe{Kind::AppendEntries, hard.term, now};
    probe.readId = context;
    Outbox out;
    for (int peer = 0; peer < size; ++peer)
        if (peer != id) out.push_back({peer, probe});
    return out;
}

ReadStatus Node::pollRead(Counter context, Counter applied) {
    auto it = reads.find(context);
    if (current != Role::Leader || it == reads.end()) return ReadStatus::Aborted;
    const auto& round = it->second;
    if (round.replies.size() <= std::size_t(size / 2)) return ReadStatus::Pending;
    if (applied < round.index) return ReadStatus::Pending;
    reads.erase(it);
    return ReadStatus::Ready;
}

void Node::advanceCommit() {
    for (Counter index = last(); index > committed; --index) {
        // Figure 8: an older entry on a majority can still be overwritten.
        if (hard.at(index).term != hard.term) continue;
        int copies = 1;
        for (int peer = 0; peer < size; ++peer)
            if (peer != id && matched[peer] >= index) ++copies;
        if (copies > size / 2) {
            committed = index;
            return;
        }
    }
}

std::vector<Entry> Node::takeCommitted() {
    std::vector<Entry> ready;
    while (delivered < committed) ready.push_back(hard.at(++delivered));
    return ready;
}

} // namespace raftkv
