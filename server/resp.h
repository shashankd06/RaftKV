#pragma once
#include "kv/machine.h"
#include <optional>

namespace raftkv {
// Only flat arrays of bulk strings. An incomplete request stays buffered.
class Resp {
public:
    static constexpr std::size_t maxBulk = 65536, maxBuffer = 262144, maxArgs = 8;
    void feed(std::string_view bytes);
    std::optional<Args> next();
    void end() const;
    std::size_t size() const { return input.size(); }
private:
    std::string input;
};
std::string response(const Result& result, int leaderPort);
} // namespace raftkv
