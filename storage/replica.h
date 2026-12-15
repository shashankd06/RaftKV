#pragma once
#include "storage/wal.h"

namespace raftkv {

// Synchronous driver. No new input can reach Raft while a prior transition
// is waiting for durability. The publisher must enqueue, never re-enter.
class Replica {
public:
    using Publish = std::function<void(const Outbox&)>;
    Replica(int id, int size, Node::Timeout timeout, File& file, Publish publish);
    void compact(Counter index, std::string image);
    void tick();
    Counter beginRead();
    ReadStatus pollRead(Counter context, Counter applied);
    void cancelRead(Counter context);
    void receive(int from, const Message& message);
    void propose(const std::string& command);
    const HardState& state() const { return core.state(); }
    int leaderHint() const { return core.leaderHint(); }
    Role role() const { return core.role(); }
    Counter commitIndex() const { return core.commitIndex(); }
    std::vector<Entry> takeCommitted();

private:
    void requireReady() const;
    void finish(const Outbox& out);
    Wal wal;
    Node core;
    Publish publish;
    bool blocked = false;
};

} // namespace raftkv
