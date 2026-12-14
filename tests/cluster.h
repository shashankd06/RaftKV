#pragma once
#include "tests/invariants.h"
#include "transport/sim_transport.h"
#include <memory>
#include <ostream>

namespace raftkv {

class Cluster : public Invariants {
public:
    Cluster(int size, unsigned seed, std::ostream* trace = nullptr)
        : Invariants(size), net(seed), size(size), timers(seed + 1), nodes(size), trace(trace) {
        log("seed", seed, size);
        net.afterEvent = [this] { checkNetwork(); };
        for (int i = 0; i < size; ++i) {
            restart(i);
            net.onReceive(i, [this, i](int from, const Message& msg) {
                packet("receive", from, i, msg);
                process(i, nodes[i]->receive(from, msg));
            });
        }
    }

    void run(int ticks) {
        for (int tick = 0; tick < ticks; ++tick) {
            ++elapsed;
            for (int i = 0; i < size; ++i)
                if (nodes[i]) process(i, nodes[i]->tick());
            net.tick();
        }
    }

    void isolate(int id) {
        log("isolate", id);
        for (int i = 0; i < size; ++i) {
            net.partition(id, i);
            net.partition(i, id);
        }
    }

    void crash(int id) {
        log("crash", id);
        net.crash(id);
        nodes[id].reset();
        check(id, nullptr);
    }

    void restart(int id) {
        log("start", id, saved[id].term, saved[id].votedFor);
        nodes[id] = std::make_unique<Node>(id, size, [this, id] {
            int timeout = timers.range(15, 30);
            log("timeout", id, timeout);
            return timeout;
        }, saved[id]);
        check(id, nodes[id].get());
        net.restart(id);
    }

    bool isLeader(int id) const { return nodes[id] && nodes[id]->role() == Role::Leader; }

    int soleLeader() const {
        int leader = -1;
        for (int i = 0; i < size; ++i) {
            if (isLeader(i)) {
                if (leader != -1) return -1;
                leader = i;
            }
        }
        return leader;
    }

    template<class... Values>
    void log(const char* event, Values... values) {
        if (!trace) return;
        *trace << elapsed << ' ' << event;
        ((*trace << ' ' << values), ...);
        *trace << '\n';
    }

    Counter term(int id) const { return saved.at(id).term; }
    SimTransport<Message> net;
    void propose(int id, const std::string& command) {
        log("propose", id, command);
        process(id, nodes[id]->propose(command));
    }

    void proposeToLeaders() {
        for (int i = 0; i < size; ++i)
            if (isLeader(i)) propose(i, "write-" + std::to_string(++serial));
    }

    // Directed schedules deliver only explicitly selected messages.
    Outbox step(int id, int from, const Message& msg) {
        auto out = nodes[id]->receive(from, msg);
        check(id, nodes[id].get());
        return out;
    }
    Outbox proposeOne(int id, const std::string& command) {
        auto out = nodes[id]->propose(command);
        check(id, nodes[id].get());
        return out;
    }
    Outbox tickOne(int id) {
        auto out = nodes[id]->tick();
        check(id, nodes[id].get());
        return out;
    }


private:
    // Network-only events leave logs intact. Check that no replica has
    // progressed outside the monitored transition path.
    void checkNetwork() {
        ++events;
        for (int i = 0; i < size; ++i) {
            if (nodes[i] && (nodes[i]->commitIndex() != applied[i].size() ||
                             nodes[i]->state().log.size() != saved[i].log.size()))
                throw std::logic_error("unobserved network transition");
        }
    }

    void packet(const char* event, int from, int to, const Message& msg) {
        log(event, from, to, int(msg.kind), msg.term, msg.token, msg.granted,
            msg.index, msg.logTerm, msg.leaderCommit, msg.entry ? msg.entry->term : 0,
            msg.entry ? msg.entry->command : "-");
    }

    void process(int id, const Outbox& out) {
        check(id, nodes[id].get());
        log("state", id, int(nodes[id]->role()), term(id), saved[id].votedFor,
            saved[id].log.size() - 1, applied[id].size());
        for (const auto& send : out) {
            packet("send", id, send.to, send.message);
            net.send(id, send.to, send.message);
        }
    }

    int size;
    SplitMix64 timers;
    std::vector<std::unique_ptr<Node>> nodes;

    std::ostream* trace;
    int elapsed = 0, serial = 0;
};

} // namespace raftkv
