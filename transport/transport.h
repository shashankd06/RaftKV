#pragma once
#include <functional>

namespace raftkv {

// One shared network in simulation. A real process registers its own endpoint.
template<class Message>
class Transport {
public:
    using Receiver = std::function<void(int from, const Message&)>;
    virtual ~Transport() = default;
    virtual void onReceive(int node, Receiver receive) = 0;
    virtual void send(int from, int to, const Message& message) = 0;
    virtual void tick() = 0;
};

} // namespace raftkv
