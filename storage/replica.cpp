#include "storage/replica.h"
#include <stdexcept>
#include <utility>

namespace raftkv {

Replica::Replica(int id, int size, Node::Timeout timeout, File& file, Publish publish)
    : wal(file), core(id, size, std::move(timeout), wal.recovered()),
      publish(std::move(publish)) {}

void Replica::requireReady() const {
    if (blocked) throw std::logic_error("unpublished transition: restart replica");
}

void Replica::finish(const Outbox& out) {
    // On any exception the replica stays blocked. In particular a candidate
    // cannot send RequestVote before its own vote is durable, and a leader
    // cannot process acknowledgements before syncing its local append.
    wal.persist(core.state());
    publish(out);
    blocked = false;
}

void Replica::tick() {
    requireReady();
    blocked = true;
    finish(core.tick());
}

void Replica::receive(int from, const Message& message) {
    requireReady();
    blocked = true;
    finish(core.receive(from, message));
}

void Replica::propose(const std::string& command) {
    requireReady();
    blocked = true;
    finish(core.propose(command));
}

std::vector<Entry> Replica::takeCommitted() {
    requireReady();
    return core.takeCommitted();
}

} // namespace raftkv
