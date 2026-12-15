#include "transport/wire.h"
#include "storage/codec.h"

namespace raftkv::wire {
using namespace codec;

std::string frame(std::string_view payload) {
    if (payload.empty() || payload.size() > maxFrame) throw std::length_error("oversize RPC");
    std::string out = "RK01";
    put(out, payload.size(), 4);
    out.append(payload);
    return out;
}

std::optional<std::string> take(std::string& input) {
    if (input.size() < 8) return {};
    std::string_view data(input);
    if (data.substr(0,4) != "RK01") throw std::runtime_error("peer protocol version");
    data.remove_prefix(4);
    auto n = get(data, 4);
    if (!n || n > maxFrame) throw std::runtime_error("peer frame length");
    if (data.size() < n) return {};
    std::string result(data.substr(0,n));
    input.erase(0, n+8);
    return result;
}

std::string hello(const std::string& cluster, int from, int to) {
    std::string out = "H";
    put(out, from, 1);
    put(out, to, 1);
    out += cluster;
    return frame(out);
}

int handshake(std::string_view data, const std::string& cluster, int local, int expected) {
    if (get(data,1) != 'H') throw std::runtime_error("expected hello");
    int from = int(get(data,1)), destination = int(get(data,1));
    // The smaller member dials. Both ends check the addressed identity.
    if (data != cluster || destination != local ||
        (expected < 0 ? from >= local : from != expected))
        throw std::runtime_error("wrong cluster or peer");
    return from;
}

std::string encodeMessage(const Message& msg) {
    std::string data = "M";
    put(data, static_cast<unsigned>(msg.kind), 1);
    for (auto n : {msg.term, msg.token, msg.index, msg.logTerm, msg.leaderCommit,
                   msg.readId, msg.compactedTo}) put(data,n);
    put(data, msg.granted, 1);
    put(data, msg.entry.has_value(), 1);
    if (msg.entry) {
        put(data, msg.entry->term);
        field(data, msg.entry->command);
    }
    field(data, msg.snapshot);
    return frame(data);
}

Message decodeMessage(std::string_view bytes) {
    if (get(bytes,1) != 'M') throw std::runtime_error("expected message");
    auto kind = get(bytes,1);
    if (kind > static_cast<unsigned>(Kind::SnapshotReply)) throw std::runtime_error("bad kind");
    Message msg{static_cast<Kind>(kind), get(bytes)};
    msg.token = get(bytes);
    msg.index = get(bytes);
    msg.logTerm = get(bytes);
    msg.leaderCommit = get(bytes);
    msg.readId = get(bytes);
    msg.compactedTo = get(bytes);
    auto granted = get(bytes,1), entry = get(bytes,1);
    if (entry > 1 || granted > 1) throw std::runtime_error("bad flags");
    msg.granted = granted;
    if (entry) msg.entry = Entry{get(bytes), field(bytes)};
    msg.snapshot = field(bytes);
    if (!bytes.empty() || (msg.entry && msg.kind != Kind::AppendEntries) ||
        (msg.kind == Kind::InstallSnapshot) != !msg.snapshot.empty())
        throw std::runtime_error("bad payload");
    return msg;
}

bool Queue::push(std::string_view frame) {
    if (frame.size() > maxQueue - pending().size()) return false;
    if (offset && bytes.size() + frame.size() > maxQueue) {
        bytes.erase(0, offset);
        offset = 0;
    }
    bytes.append(frame);
    return true;
}

void Queue::sent(std::size_t n) {
    offset += n;
    if (offset == bytes.size()) {
        bytes.clear();
        offset = 0;
    }
}
}
