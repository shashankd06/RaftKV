#include <stdexcept>
#include "kv/service.h"

namespace raftkv {
void Service::refresh() {
    const auto& state = node.state();
    if (state.base <= applied) return;
    machine = Machine::restore(state.snapshot, state.base, state.log.front().term);
    applied = state.base;
    pending.clear();
}

std::string Service::image() const {
    return machine.snapshot(applied, node.state().at(applied).term);
}

void Service::compact() {
    refresh();
    if (applied <= node.state().base) return;
    auto index = applied;
    node.compact(index, image());
}

Ticket Service::start(const Args& args) {
    refresh();
    auto ticket = std::make_shared<Request>();
    ticket->args = args;
    ticket->term = node.state().term;
    auto error = validate(args);
    if (!error.empty()) ticket->result = Result{error};
    else if (args[0] == "PING") ticket->result = Result{"+PONG"};
    else if (node.role() != Role::Leader) ticket->result = Result{"-NOTLEADER", false, node.leaderHint()};
    else if (isWrite(args)) {
        node.propose(encode(args));
        ticket->index = node.state().last();
        pending[ticket->index] = ticket;
    } else {
        ticket->round = node.beginRead();
        if (!ticket->round) ticket->result = Result{"-TRYAGAIN"};
    }
    return ticket;
}

std::optional<Result> Service::poll(const Ticket& ticket) {
    refresh();
    if (ticket->result) return ticket->result;
    if (node.role() != Role::Leader || node.state().term != ticket->term)
        return Result{"-NOTLEADER", false, node.leaderHint()};
    if (!ticket->round) return std::nullopt;
    auto status = node.pollRead(ticket->round, applied);
    if (status == ReadStatus::Pending) return std::nullopt;
    if (status == ReadStatus::Aborted) return Result{"-NOTLEADER", false, node.leaderHint()};
    ticket->result = Result{machine.read(ticket->args)};
    return ticket->result;
}

void Service::cancel(const Ticket& ticket) {
    if (ticket->round) node.cancelRead(ticket->round);
    auto it = pending.find(ticket->index);
    if (it != pending.end() && it->second.lock() == ticket) pending.erase(it);
}

Result Service::apply(const Entry& entry) {
    refresh();
    auto result = machine.apply(entry.command);
    ++applied;
    auto it = pending.find(applied);
    if (it != pending.end()) {
        // A different leader can reuse the index after truncation.
        auto ticket = it->second.lock();
        if (ticket && ticket->term == entry.term && node.role() == Role::Leader &&
            node.state().term == entry.term) ticket->result = result;
        pending.erase(it);
    }
    return result;
}
} // namespace raftkv
