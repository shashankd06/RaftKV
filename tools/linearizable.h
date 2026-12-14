#pragma once
#include "kv/machine.h"
#include <optional>

namespace raftkv {
struct Operation {
    Args args;
    std::uint64_t invocation;
    std::optional<std::uint64_t> response; // Unknown outcomes have no upper bound.
    std::string reply;
};

// Valid single-key commands, one outstanding wrapped operation per client.
bool linearizable(const std::vector<Operation>& history);
} // namespace raftkv
