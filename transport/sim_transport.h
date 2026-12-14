#pragma once
#include "transport/transport.h"
#include <cstdint>
#include <map>
#include "transport/splitmix64.h"
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

namespace raftkv {

template<class Message>
class SimTransport final : public Transport<Message> {
public:
    struct Faults {
        int dropPercent = 0;
        int duplicatePercent = 0;
        int minDelay = 1;
        int maxDelay = 1;
    };

    explicit SimTransport(unsigned seed) : random(seed) {}

    // Called even on a drop, when there is no receiver callback.
    std::function<void()> afterEvent = [] {};

    void configure(Faults settings) {
        if (settings.minDelay < 1 || settings.maxDelay < settings.minDelay ||
            settings.dropPercent < 0 || settings.dropPercent > 100 ||
            settings.duplicatePercent < 0 || settings.duplicatePercent > 100)
            throw std::invalid_argument("invalid network fault settings");
        faults = settings;
        afterEvent();
    }

    using Receiver = typename Transport<Message>::Receiver;
    void onReceive(int node, Receiver receive) override {
        receivers[node] = std::move(receive);
    }
    void partition(int from, int to) { blocked.emplace(from, to); afterEvent(); }
    void heal() { blocked.clear(); afterEvent(); }
    void crash(int node) { down.insert(node); afterEvent(); }
    void restart(int node) { down.erase(node); afterEvent(); }
    bool running(int node) const { return !down.count(node); }

    void send(int from, int to, const Message& message) override {
        if (!running(from) || !reachable(from, to) || chance(faults.dropPercent))
            return afterEvent();
        int copies = chance(faults.duplicatePercent) ? 2 : 1;
        for (int i = 0; i < copies; ++i) {
            int delay = random.range(faults.minDelay, faults.maxDelay);
            pending[now + delay].push_back({from, to, message});
            afterEvent();
        }
    }

    void tick() override {
        ++now;
        afterEvent();
        auto batch = pending.extract(now);
        if (batch.empty()) return;
        // Equal deadlines preserve insertion order. Replies wait at least one tick.
        for (const auto& packet : batch.mapped()) {
            if (reachable(packet.from, packet.to))
                receivers.at(packet.to)(packet.from, packet.message);
            afterEvent();
        }
    }

private:
    struct Packet { int from, to; Message message; };
    bool reachable(int from, int to) const {
        return running(to) && !blocked.count({from, to});
    }
    bool chance(int percent) {
        return random.range(0, 99) < percent;
    }

    SplitMix64 random;
    Faults faults;
    std::uint64_t now = 0;
    std::map<std::uint64_t, std::vector<Packet>> pending;
    std::map<int, Receiver> receivers;
    std::set<std::pair<int, int>> blocked;
    std::set<int> down;
};

} // namespace raftkv
