#include "storage/replica.h"
#include <stdexcept>
#include "storage/codec.h"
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

Counter Replica::beginRead() {
    requireReady();
    blocked = true;
    Counter context;
    finish(core.beginRead(context));
    return context;
}

ReadStatus Replica::pollRead(Counter context, Counter applied) {
    requireReady();
    return core.pollRead(context, applied);
}

void Replica::cancelRead(Counter context) {
    requireReady();
    core.cancelRead(context);
}

void Replica::compact(Counter index, std::string image) {
    requireReady();
    blocked = true;
    core.compact(index, std::move(image));
    wal.persist(state());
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
    if (message.kind == Kind::InstallSnapshot) {
        auto payload = codec::checked(message.snapshot);
        if (payload.substr(0, 4) != "KV01") throw std::runtime_error("bad snapshot");
        payload.remove_prefix(4);
        if (codec::get(payload) != message.index || codec::get(payload) != message.logTerm)
            throw std::runtime_error("invalid snapshot metadata");
    }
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
