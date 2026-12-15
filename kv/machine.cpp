#include "kv/machine.h"
#include "storage/codec.h"
#include <algorithm>
#include <charconv>
#include <limits>
#include <stdexcept>

namespace raftkv {
namespace {
constexpr auto malformed = "-ERR malformed command";

template<class T>
bool parse(const std::string& text, T& value) {
    auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, value);
    return result.ec == std::errc{} && result.ptr == end;
}

bool writeVerb(const std::string& verb) {
    return verb == "SET" || verb == "DEL" || verb == "INCR";
}

// No allocation based on an untrusted count or an unchecked field length.
bool decode(std::string_view bytes, Args& args) {
    if (bytes.empty() || bytes.front() != 1) return false;
    bytes.remove_prefix(1);
    while (!bytes.empty()) {
        if (bytes.size() < 4 || args.size() == 6) return false;
        std::uint32_t length = 0;
        for (int i = 0; i < 4; ++i)
            length = (length << 8) | static_cast<unsigned char>(bytes[i]);
        bytes.remove_prefix(4);
        if (length > bytes.size()) return false;
        args.emplace_back(bytes.substr(0, length));
        bytes.remove_prefix(length);
    }
    return !args.empty();
}
} // namespace

std::string encode(const Args& args) {
    std::string bytes(1, 1); // Version byte keeps the empty log command reserved.
    for (const auto& arg : args) {
        if (arg.size() > UINT32_MAX) throw std::length_error("argument too large");
        for (int shift = 24; shift >= 0; shift -= 8)
            bytes.push_back(static_cast<char>((arg.size() >> shift) & 255));
        bytes += arg;
    }
    return bytes;
}

bool isWrite(const Args& args) {
    return !args.empty() && (args[0] == "RAFTKV.REQ" || writeVerb(args[0]));
}

std::string validate(const Args& args) {
    if (args.empty()) return malformed;
    std::size_t start = 0;
    if (args[0] == "RAFTKV.REQ") {
        if (args.size() < 4) return malformed;
        if (!writeVerb(args[3])) return "-ERR RAFTKV.REQ requires a write command";
        std::uint64_t id;
        if (args[1].empty() || !parse(args[2], id)) return malformed;
        start = 3;
    }
    const auto& verb = args[start];
    if (!writeVerb(verb) && verb != "GET" && verb != "EXISTS" && verb != "PING")
        return malformed;
    auto arity = verb == "PING" ? 1 : verb == "SET" ? 3 : 2;
    return args.size() == start + arity ? "" : malformed;
}

std::string Machine::read(const Args& args) const {
    if (!validate(args).empty() || isWrite(args)) return malformed;
    if (args[0] == "PING") return "+PONG";
    auto it = values.find(args[1]);
    if (args[0] == "EXISTS") return it == values.end() ? ":0" : ":1";
    return it == values.end() ? "_" : "$" + it->second;
}

std::string Machine::execute(const Args& args) {
    const auto& key = args[1];
    if (args[0] == "SET") {
        values[key] = args[2];
        return "+OK";
    }
    if (args[0] == "DEL") return values.erase(key) ? ":1" : ":0";
    std::int64_t value = 0;
    auto it = values.find(key);
    if (it != values.end() && !parse(it->second, value))
        return "-ERR value is not an integer or out of range";
    if (value == std::numeric_limits<std::int64_t>::max())
        return "-ERR increment would overflow";
    values[key] = std::to_string(value + 1);
    return ":" + values[key];
}

Result Machine::apply(std::string_view bytes) {
    if (bytes.empty()) return {};
    Args args;
    if (!decode(bytes, args)) return {malformed};
    auto error = validate(args);
    if (!error.empty()) return {error};
    if (!isWrite(args)) return {malformed};
    if (args[0] != "RAFTKV.REQ") return {execute(args)};

    std::uint64_t id = 0;
    parse(args[2], id);
    Args inner(args.begin() + 3, args.end());
    auto it = sessions.find(args[1]);
    if (it != sessions.end()) {
        const auto& last = it->second;
        if (id < last.id) return {"-ERR stale request"};
        if (id == last.id) {
            if (inner != last.command) return {"-ERR request ID reused"};
            return {last.reply, true};
        }
    }
    // One ordered apply transition. Replay reconstructs both maps together,
    // including errors whose result might change if evaluated again later.
    auto reply = execute(inner);
    sessions[args[1]] = {id, std::move(inner), reply};
    return {reply};
}

template<class Table>
static Args sortedNames(const Table& table) {
    Args names;
    for (const auto& item : table) names.push_back(item.first);
    std::sort(names.begin(), names.end());
    return names;
}

std::string Machine::snapshot(Counter index, Counter term) const {
    using namespace codec;
    std::string bytes = "KV01";
    put(bytes, index);
    put(bytes, term);
    put(bytes, values.size());
    for (const auto& name : sortedNames(values)) {
        field(bytes, name);
        field(bytes, values.at(name));
    }
    put(bytes, sessions.size());
    for (const auto& client : sortedNames(sessions)) {
        const auto& session = sessions.at(client);
        field(bytes, client);
        put(bytes, session.id);
        field(bytes, encode(session.command));
        field(bytes, session.reply);
    }
    return seal(std::move(bytes));
}

Machine Machine::restore(std::string_view bytes, Counter index, Counter term) {
    using namespace codec;
    bytes = checked(bytes);
    if (bytes.substr(0, 4) != "KV01") throw std::runtime_error("snapshot format");
    bytes.remove_prefix(4);
    if (get(bytes) != index || get(bytes) != term) throw std::runtime_error("snapshot boundary");
    Machine fresh;
    for (auto n = get(bytes); n; --n) {
        auto key = field(bytes);
        if (!fresh.values.emplace(key, field(bytes)).second) throw std::runtime_error("duplicate key");
    }
    for (auto n = get(bytes); n; --n) {
        auto client = field(bytes);
        Session session{get(bytes), {}, {}};
        if (!decode(field(bytes), session.command) || !validate(session.command).empty() ||
            !writeVerb(session.command.front())) throw std::runtime_error("bad session");
        session.reply = field(bytes);
        if (!fresh.sessions.emplace(client, std::move(session)).second)
            throw std::runtime_error("duplicate client");
    }
    if (!bytes.empty()) throw std::runtime_error("trailing snapshot data");
    return fresh;
}
} // namespace raftkv
