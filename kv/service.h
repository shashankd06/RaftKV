#pragma once
#include "kv/machine.h"
#include "storage/replica.h"
#include <memory>

namespace raftkv {

struct Request {
    Args args;
    Counter term = 0, round = 0, index = 0;
    std::optional<Result> result;
};
using Ticket = std::shared_ptr<Request>;

// Tickets belong to one replica lifetime. The driver discards them on crash.
class Service {
public:
    explicit Service(Replica& node) : node(node) { refresh(); }
    void refresh();
    bool due(Counter threshold) const {
        return threshold && applied >= node.state().base + threshold;
    }
    void compact();
    std::string image() const;
    Ticket start(const Args& args);
    std::optional<Result> poll(const Ticket& ticket);
    void cancel(const Ticket& ticket);
    Result apply(const Entry& entry);
    Counter lastApplied() const { return applied; }
private:
    Replica& node;
    Machine machine;
    Counter applied = 0;
    std::map<Counter, std::weak_ptr<Request>> pending;
};
} // namespace raftkv
