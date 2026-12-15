#pragma once
#include "raft/node.h"
#include <string_view>

namespace raftkv::wire {
constexpr std::size_t maxFrame = 8 * 1024 * 1024;
constexpr std::size_t maxQueue = 2 * maxFrame + 16;
std::string frame(std::string_view payload);
std::optional<std::string> take(std::string& input);
std::string hello(const std::string& cluster, int from, int to);
int handshake(std::string_view payload, const std::string& cluster, int local, int expected);
std::string encodeMessage(const Message& message);
Message decodeMessage(std::string_view bytes);

struct Queue {
    std::string bytes;
    std::size_t offset = 0;
    bool push(std::string_view frame);
    std::string_view pending() const { return std::string_view(bytes).substr(offset); }
    void sent(std::size_t n);
};
}
