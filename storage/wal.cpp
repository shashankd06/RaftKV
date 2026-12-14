#include "storage/wal.h"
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
void put(std::string& bytes, Counter value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) {
        bytes.push_back(static_cast<char>(value & 255));
        value >>= 8;
    }
}

Counter get(std::string_view& bytes, unsigned width) {
    if (bytes.size() < width) throw std::runtime_error("short WAL field");
    Counter result = 0;
    for (unsigned i = 0; i < width; ++i)
        result |= Counter(static_cast<unsigned char>(bytes[i])) << (8 * i);
    bytes.remove_prefix(width);
    return result;
}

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
} // namespace

Wal::Wal(File& file) : file(file) {
    auto bytes = file.readAll();
    std::string_view rest(bytes);
    std::size_t valid = 0;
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
