#pragma once
#include "tests/invariants.h"
#include "kv/service.h"
#include "tests/fault_file.h"
#include "transport/sim_transport.h"
#include <memory>
#include <ostream>

namespace raftkv {

class Cluster : public Invariants {
public:
    Cluster(int size, unsigned seed, std::ostream* trace = nullptr, std::string directory = {}, bool power = false)
        : Invariants(size), net(seed), size(size), timers(seed + 1),
          cuts(seed + 3), files(size), directory(std::move(directory)),
          disks(size), nodes(size), services(size), power(power), trace(trace) {
        log("seed", seed, size);
        if (power || !this->directory.empty()) {
            onApply = [this](int id, Counter index, const Entry& entry) {
                if (pausedApply == id) {
                    deferred.emplace_back(index, entry);
                    return;
                }
                auto result = services[id]->apply(entry);
                if (services[id]->lastApplied() != index) throw std::logic_error("apply lag");
                auto [it, first] = results.emplace(index, result);
                if (!first && (it->second.reply != result.reply ||
                               it->second.duplicate != result.duplicate))
                    throw std::logic_error("non-deterministic apply at " + std::to_string(index));
            };
        }
        net.afterEvent = [this] { checkNetwork(); };
        for (int i = 0; i < size; ++i) {
            if (power) files[i].point = [this, i](const char* step) {
                if (cutNode == i && cutPoint-- == 0) {
                    log("power-cut", i, step);
                    cutNode = -1;
                    ++snapshotCrashes;
                    throw PowerLoss();
                }
            };
            else files[i].visit = [this, i](Boundary b) { boundary(i, b); };
            restart(i);
            net.onReceive(i, [this, i](int from, const Message& msg) {
                packet("receive", from, i, msg);
                execute(i, [&] { nodes[i]->receive(from, msg); });
            });
        }
    }

    int pausedClock = -1, pausedApply = -1;
    std::vector<std::pair<Counter, Entry>> deferred;
    void resumeApply() {
        int id = pausedApply;
        pausedApply = -1;
        for (const auto& [index, entry] : deferred) {
            onApply(id, index, entry);
            check(id, nodes[id].get());
        }
        deferred.clear();
    }
    const Outbox& outgoing() const { return published; }

    void run(int ticks) {
        for (int tick = 0; tick < ticks; ++tick) {
            ++elapsed;
            for (int i = 0; i < size; ++i)
                if (i != pausedClock && nodes[i]) execute(i, [&] { nodes[i]->tick(); });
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

    void crash(int id, std::size_t retain = 0) {
        log("crash", id);
        services[id].reset();
        nodes[id].reset();
        disks[id].reset();
        net.crash(id);
        files[id].crash(retain, power && cuts.range(0, 1));
        check(id, nullptr);
    }

    void restart(int id) {
        log("start", id, saved[id].term, saved[id].votedFor);
        recovering = true;
        File* file = &files[id];
        if (!directory.empty()) {
            disks[id] = std::make_unique<DiskFile>(directory + "/" + std::to_string(id));
            file = disks[id].get();
        }
        file->boundary = [this, id](bool snapshot, const char* step) {
            log("file", id, snapshot, step);
            if (!power && id == cutNode && cutPoint-- == 0) {
                cutNode = -1;
                ++snapshotCrashes;
                throw PowerLoss();
            }
        };
        nodes[id] = std::make_unique<Replica>(id, size, [this, id] {
            int timeout = timers.range(15, 30);
            log("timeout", id, timeout);
            return timeout;
        }, *file, [this, id](const Outbox& out) {
            // Inspect what a crash at publication would leave, before the
            // transition handler returns and before the simulator sends it.
            if (!power && !disks[id] && !out.empty()) {
                const auto& msg = out.front().message;
                if ((msg.kind == Kind::VoteReply && msg.granted) ||
                    msg.kind == Kind::RequestVote || msg.kind == Kind::AppendEntries) {
                    FaultFile image;
                    image.linked = files[id].linked;
                    image.stable = files[id].stable;
                    image.crash();
                    Wal recovered(image);
                    const auto& actual = recovered.recovered();
                    const auto& wanted = nodes[id]->state();
                    if (actual.term != wanted.term || actual.votedFor != wanted.votedFor ||
                        actual.log != wanted.log)
                        throw std::logic_error("published before durable state");
                }
            }
            published = out;
        });
        if (power || disks[id]) services[id] = std::make_unique<Service>(*nodes[id]);
        check(id, nodes[id].get());
        if (services[id] && base(id)) verifyImage(id);
        net.restart(id);
        recovering = false;
    }

    // Interrupt the next persist at a specified boundary, whichever node
    // reaches it first. Disarm before reboot so recovery can finish.
    void arm(Boundary target) {
        armed = true;
        selected = target;
    }

    std::optional<Send> delayedInstall;
    bool covered(int id, const Args& args) const {
        auto& state = nodes[id]->state();
        if (!state.base) return false;
        auto copy = Machine::restore(state.snapshot, state.base, state.log.front().term);
        return copy.apply(encode(args)).duplicate;
    }
    int cutNode = -1, cutPoint = 0;
    Counter threshold = 0, snapshots = 0, installs = 0, sent = 0, snapshotCrashes = 0;
    Counter base(int id) const { return nodes[id]->state().base; }
    std::string image(int id) const { return services[id]->image(); }
    void verifyCorruption(int id, SplitMix64& rng) {
        // Fork the last durable checkpoint. The outer file CRC and the
        // portable image CRC must each detect damage independently.
        auto copy = files[id];
        copy.point = [](const char*) {};
        copy.boundary = {};
        copy.crash();
        auto flip = [&](std::string& bytes) {
            int pos = rng.range(0, int(bytes.size()) - 1);
            bytes[pos] ^= 1 << rng.range(0, 7);
        };
        auto inner = Wal(copy).recovered();
        flip(copy.snapshot);
        EXPECT_THROW({ Wal damaged(copy); }, std::runtime_error);
        flip(inner.snapshot);
        EXPECT_THROW(Machine::restore(inner.snapshot, inner.base, inner.log.front().term),
                     std::runtime_error);
    }
    void verifyImage(int id) {
        if (power) {
            auto disk = files[id];
            disk.point = [](const char*) {};
            disk.boundary = {};
            disk.crash();
            Wal recovery(disk);
            const auto& expected = nodes[id]->state();
            const auto& actual = recovery.recovered();
            if (actual.snapshot != expected.snapshot || actual.log != expected.log ||
                actual.base != expected.base || actual.term != expected.term ||
                actual.votedFor != expected.votedFor)
                throw std::logic_error("checkpoint not durable at publication");
        }
        Machine expected;
        for (Counter i = 0; i < base(id); ++i) expected.apply(applied[id].at(i).command);
        auto& state = nodes[id]->state();
        if (expected.snapshot(state.base, state.log.front().term) != state.snapshot ||
            image(id) != state.snapshot) throw std::logic_error("snapshot differs from applied state");
    }
    void compact(int id) {
        auto before = base(id);
        services[id]->compact();
        if (base(id) != before) {
            ++snapshots;
            check(id, nodes[id].get());
            verifyImage(id);
            log("compact", id, base(id), crc32(image(id)));
        }
    }
    bool armed = false;
    int powerCuts[4]{};
    Counter images[6]{};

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
    Ticket start(int id, const Args& args) {
        Ticket ticket;
        execute(id, [&] { ticket = services.at(id)->start(args); });
        return ticket;
    }
    std::optional<Result> poll(int id, const Ticket& ticket) {
        auto reply = services.at(id)->poll(ticket);
        check(id, nodes[id].get());
        return reply;
    }
    void cancel(int id, const Ticket& ticket) {
        services.at(id)->cancel(ticket);
        check(id, nodes[id].get());
    }

    void propose(int id, const std::string& command) {
        log("propose", id, command);
        execute(id, [&] { nodes[id]->propose(command); });
    }

    void proposeToLeaders() {
        for (int i = 0; i < size; ++i)
            if (isLeader(i)) propose(i, "write-" + std::to_string(++serial));
    }

    // Directed schedules deliver only explicitly selected messages.
    Outbox step(int id, int from, const Message& msg) {
        nodes[id]->receive(from, msg);
        check(id, nodes[id].get());
        return published;
    }
    Outbox proposeOne(int id, const std::string& command) {
        nodes[id]->propose(command);
        check(id, nodes[id].get());
        return published;
    }
    Outbox tickOne(int id) {
        nodes[id]->tick();
        check(id, nodes[id].get());
        return published;
    }


private:
    void boundary(int id, Boundary point) {
        // Fork the disk image at EVERY boundary, even during recovery. Drop
        // outstanding bytes here. Live crashes below also test arbitrary tears.
        auto& file = files[id];
        FaultFile image;
        image.linked = file.linked;
        image.stable = file.stable;
        image.crash();
        Wal restart(image);
        ++images[static_cast<int>(point)];
        if (recovering) return;
        const auto& expected = point == Boundary::AfterSync ? nodes[id]->state() : saved[id];
        const auto& actual = restart.recovered();
        if (actual.term != expected.term || actual.votedFor != expected.votedFor ||
            actual.log != expected.log)
            throw std::logic_error("wrong recovery image at WAL boundary");
        if (armed && point == selected) {
            armed = false;
            ++powerCuts[static_cast<int>(point)];
            throw PowerLoss();
        }
    }

    // Network-only events leave logs intact. Check that no replica has
    // progressed outside the monitored transition path.
    void checkNetwork() {
        ++events;
        for (int i = 0; i < size; ++i) {
            if (nodes[i] && (nodes[i]->commitIndex() != applied[i].size() ||
                             nodes[i]->state().last() != saved[i].last()))
                throw std::logic_error("unobserved network transition");
        }
    }

    void packet(const char* event, int from, int to, const Message& msg) {
        log(event, from, to, int(msg.kind), msg.term, msg.token, msg.granted,
            msg.index, msg.logTerm, msg.leaderCommit, msg.entry ? msg.entry->term : 0,
            msg.entry ? msg.entry->command : "-", msg.readId, crc32(msg.snapshot), msg.compactedTo);
    }

    template<class Action>
    void execute(int id, Action action) {
        published.clear();
        try {
            auto prior = base(id);
            action();
            if (services[id]) services[id]->refresh();
            check(id, nodes[id].get());
            if (base(id) != prior) {
                ++installs;
                verifyImage(id);
                log("install", id, base(id), crc32(image(id)));
            }
            if (services[id] && services[id]->due(threshold)) compact(id);
        } catch (const PowerLoss&) {
            auto& file = files[id];
            int unsynced = file.staging ? 0 : int(file.bytes.size() - file.stable.size());
            int retain = cuts.range(0, unsynced);
            log("power-loss", id, int(selected), retain, unsynced);
            crash(id, retain);
            restart(id);
            return;
        }
        log("state", id, int(nodes[id]->role()), term(id), saved[id].votedFor,
            saved[id].log.size() - 1, applied[id].size());
        for (const auto& send : published) {
            if (send.message.kind == Kind::InstallSnapshot) {
                ++sent;
                delayedInstall = send;
            }
            packet("send", id, send.to, send.message);
            net.send(id, send.to, send.message);
        }
    }

    int size;
    SplitMix64 timers, cuts;
    std::vector<FaultFile> files;
    std::string directory;
    std::vector<std::unique_ptr<DiskFile>> disks;
    std::vector<std::unique_ptr<Replica>> nodes;
    std::vector<std::unique_ptr<Service>> services;
    std::map<Counter, Result> results;
    Outbox published;
    bool power;
    bool recovering = false;
    Boundary selected = Boundary::BeforeWrite;

    std::ostream* trace;
    int elapsed = 0, serial = 0;
};

} // namespace raftkv
