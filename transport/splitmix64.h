#pragma once
#include <cstdint>
#include <stdexcept>

namespace raftkv {

// SplitMix64 (Steele, Lea and Flood). Unsigned arithmetic wraps modulo 2^64.
class SplitMix64 {
public:
    explicit SplitMix64(std::uint64_t seed) : state(seed) {}

    std::uint64_t next() {
        state += 0x9e3779b97f4a7c15ULL;
        auto z = state;
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31);
    }

    int range(int low, int high) {
        if (low < 0 || high < low) throw std::invalid_argument("invalid range");
        const auto width = std::uint64_t(high) - low + 1;
        // Reject the excess prefix so each remainder occurs equally often.
        const auto excess = (std::uint64_t{0} - width) % width;
        auto value = next();
        while (value < excess) value = next();
        return low + static_cast<int>(value % width);
    }

private:
    std::uint64_t state;
};

} // namespace raftkv
