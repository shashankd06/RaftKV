#include "tools/linearizable.h"
#include <algorithm>
#include <charconv>
#include <limits>
#include <map>
#include <set>

namespace raftkv {
namespace {
using Value = std::optional<std::string>;
using Time = std::uint64_t;

// Independent sequential model. Never consult the service, log or apply code.
std::string step(const Args& args, Value& value) {
    if (args[0] == "GET") return value ? "$" + *value : "_";
    if (args[0] == "SET") {
        value = args[2];
        return "+OK";
    }
    if (args[0] == "DEL") {
        bool present = value.has_value();
        value.reset();
        return present ? ":1" : ":0";
    }
    std::int64_t n = 0;
    if (value) {
        const auto* end = value->data() + value->size();
        auto parsed = std::from_chars(value->data(), end, n);
        if (parsed.ec != std::errc{} || parsed.ptr != end)
            return "-ERR value is not an integer or out of range";
    }
    if (n == std::numeric_limits<std::int64_t>::max()) return "-ERR increment would overflow";
    value = std::to_string(n + 1);
    return ":" + *value;
}

class Search {
public:
    explicit Search(const std::vector<Operation>& ops) : ops(ops), used(ops.size(), '0') {}

    bool visit(const Value& value = {}) {
        // Any next operation must have begun by the earliest outstanding
        // response. Otherwise it would jump ahead of a completed operation.
        std::optional<Time> deadline;
        for (std::size_t i = 0; i < ops.size(); ++i)
            if (used[i] == '0' && ops[i].response &&
                (!deadline || *ops[i].response < *deadline)) deadline = ops[i].response;
        if (!deadline) return true; // Remaining unknowns may be omitted.
        if (!visited.emplace(used, value).second) return false;
        for (std::size_t i = 0; i < ops.size(); ++i) {
            const auto& op = ops[i];
            if (used[i] == '1' || op.invocation > *deadline) continue;
            Value next = value;
            auto predicted = step(op.args, next);
            if (op.response && op.reply != predicted) continue;
            if (!op.response && next == value) continue;
            used[i] = '1';
            if (visit(next)) return true;
            used[i] = '0';
        }
        return false;
    }
private:
    const std::vector<Operation>& ops;
    std::string used;
    std::set<std::pair<std::string, Value>> visited;
};
} // namespace

bool linearizable(const std::vector<Operation>& history) {
    std::map<std::string, std::vector<Operation>> keys;
    std::map<std::pair<std::string, Time>, Operation> wrapped;
    for (auto op : history) {
        if (op.response && *op.response < op.invocation) return false;
        if (op.args.empty()) return false;
        bool session = op.args[0] == "RAFTKV.REQ";
        std::pair<std::string, Time> identity;
        if (session) {
            if (op.args.size() < 5) return false;
            identity.first = op.args[1];
            auto& text = op.args[2];
            auto end = text.data() + text.size();
            auto result = std::from_chars(text.data(), end, identity.second);
            if (result.ec != std::errc{} || result.ptr != end) return false;
            op.args.erase(op.args.begin(), op.args.begin() + 3);
        }
        auto& verb = op.args[0];
        if (verb != "SET" && verb != "DEL" && verb != "INCR" && (session || verb != "GET"))
            return false;
        if (op.args.size() != (verb == "SET" ? 3u : 2u)) return false;
        if (!session) {
            keys[op.args[1]].push_back(op);
            continue;
        }
        // A retry with the same identity is one logical write. Its earliest
        // invocation and earliest known reply bound the effect.
        auto [it, first] = wrapped.emplace(identity, op);
        if (first) continue;
        auto& logical = it->second;
        if (logical.args != op.args) return false;
        if (logical.response && op.response && logical.reply != op.reply) return false;
        logical.invocation = std::min(logical.invocation, op.invocation);
        if (op.response && (!logical.response || *op.response < *logical.response)) {
            logical.response = op.response;
            logical.reply = op.reply;
        }
    }
    for (const auto& item : wrapped) keys[item.second.args[1]].push_back(item.second);
    for (const auto& group : keys)
        if (!Search(group.second).visit()) return false;
    return true;
}
} // namespace raftkv
