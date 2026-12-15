#include "storage/wal.h"
#include "storage/codec.h"
#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

namespace raftkv {

std::uint32_t crc32(std::string_view bytes) {
    static const auto table = [] {
        std::array<std::uint32_t, 256> result{};
        for (unsigned i = 0; i < result.size(); ++i) {
            std::uint32_t n = i;
            for (int bit = 0; bit < 8; ++bit)
                n = (n >> 1) ^ ((n & 1) ? 0xedb88320u : 0u);
            result[i] = n;
        }
        return result;
    }();
    std::uint32_t crc = 0xffffffffu;
    for (unsigned char byte : bytes) crc = (crc >> 8) ^ table[(crc ^ byte) & 255];
    return ~crc;
}

namespace {
// Little-endian, independent of the host ABI. Length and its complement
// prevent a damaged length in the middle from masquerading as a short tail.
using namespace codec;
void replay(HardState& state, std::string_view payload) {
    auto term = get(payload, 8);
    auto vote = get(payload, 4);
    auto keep = get(payload, 8);
    if (term < state.term || vote > 5 || !keep || keep > state.log.size())
        throw std::runtime_error("invalid WAL transition");
    state.term = term;
    state.votedFor = static_cast<int>(vote) - 1;
    state.log.resize(keep);
    if (!payload.empty()) {
        auto entryTerm = get(payload, 8);
        if (entryTerm < state.log.back().term || entryTerm > term)
            throw std::runtime_error("invalid WAL entry term");
        state.log.push_back({entryTerm, std::string(payload)});
    }
}

// The snapshot is independently restartable even if the WAL still belongs
// to the previous generation. Include local hard state and the retained
// suffix here. Only the portable state-machine image travels over Raft.
std::string checkpoint(const HardState& state) {
    std::string out = "CK01";
    put(out, state.base);
    put(out, state.term);
    put(out, state.votedFor + 1);
    field(out, state.snapshot);
    for (auto& entry : state.log) {
        put(out, entry.term);
        field(out, entry.command);
    }
    return seal(std::move(out));
}

HardState load(std::string_view data) {
    auto bytes = checked(data);
    if (bytes.substr(0, 4) != "CK01") throw std::runtime_error("checkpoint format");
    bytes.remove_prefix(4);
    HardState state;
    state.base = get(bytes);
    state.term = get(bytes);
    auto vote = get(bytes);
    if (!state.base || vote > 5) throw std::runtime_error("checkpoint metadata");
    state.votedFor = int(vote) - 1;
    state.snapshot = field(bytes);
    state.log.clear();
    while (!bytes.empty()) state.log.push_back({get(bytes), field(bytes)});
    if (state.log.empty() || !state.log.front().command.empty())
        throw std::runtime_error("missing snapshot boundary");
    return state;
}

std::string generation(Counter base) {
    std::string header = "WAL5";
    put(header, base);
    return seal(std::move(header));
}

void publish(File& disk, std::string_view bytes, bool snapshot) {
    auto point = [&](const char* step) {
        if (disk.boundary) disk.boundary(snapshot, step);
    };
    point("before write");
    disk.stage(bytes);
    point("after write");
    disk.syncTemp();
    point("after file sync");
    disk.replace(snapshot);
    point("after rename");
    disk.syncDirectory();
    point("after directory sync");
}
} // namespace

Wal::Wal(File& file) : file(file) {
    auto image = file.readSnapshot();
    if (!image.empty()) durable = load(image);
    auto bytes = file.readAll();
    std::string_view rest(bytes);
    std::size_t valid = 0;
    Counter base = 0;
    if (rest.substr(0, 4) == "WAL5") {
        auto header = checked(rest.substr(0, 16));
        header.remove_prefix(4);
        base = get(header);
        rest.remove_prefix(16);
        valid = 16;
    }
    if (base > durable.base) throw std::runtime_error("missing durable snapshot");
    if (base < durable.base) {
        // A process crash can expose a rename before its directory sync.
        // Fence the recovered name before retiring the previous generation.
        auto& disk = file;
        disk.syncDirectory();
        publish(file, generation(durable.base), false);
        return;
    }
    while (rest.size() >= 12) {
        auto length = static_cast<std::uint32_t>(get(rest, 4));
        if (get(rest, 4) != ~length || length < 20)
            throw std::runtime_error("invalid WAL length");
        auto checksum = get(rest, 4);
        if (length > rest.size()) break;
        auto payload = rest.substr(0, length);
        if (crc32(payload) != checksum) {
            if (length != rest.size()) throw std::runtime_error("corrupt interior WAL record");
            break;
        }
        replay(durable, payload);
        rest.remove_prefix(length);
        valid = bytes.size() - rest.size();
    }
    if (valid != bytes.size()) file.truncateTo(valid);
    // A complete but previously unsynced record may have survived. Make it
    // and the directory entry durable before allowing the node to respond.
    file.sync();
    file.syncDirectory();
}

void Wal::persist(const HardState& state) {
    if (state.base != durable.base) {
        if (state.base < durable.base || state.snapshot.empty()) throw std::logic_error("bad checkpoint");
        publish(file, checkpoint(state), true);
        publish(file, generation(state.base), false);
        durable = state;
        return;
    }
    std::size_t keep = 0;
    while (keep < durable.log.size() && keep < state.log.size() &&
           durable.log[keep] == state.log[keep]) ++keep;
    if (keep == state.log.size() && keep == durable.log.size() &&
        state.term == durable.term && state.votedFor == durable.votedFor) return;
    if (!keep || state.log.size() > keep + 1)
        throw std::logic_error("expected one Raft transition per WAL record");

    // An append-only replacement record changes the suffix atomically.
    // A torn replacement must leave the previous prefix and suffix intact.
    std::string body;
    put(body, state.term, 8);
    put(body, state.votedFor + 1, 4);
    put(body, keep, 8);
    if (keep < state.log.size()) {
        put(body, state.log.back().term, 8);
        body += state.log.back().command;
    }
    if (body.size() > std::numeric_limits<std::uint32_t>::max())
        throw std::length_error("WAL record too large");
    auto length = static_cast<std::uint32_t>(body.size());
    std::string record;
    put(record, length, 4);
    put(record, ~length, 4);
    put(record, crc32(body), 4);
    record += body;
    file.append(record);
    file.sync();
    durable = state;
}

} // namespace raftkv
