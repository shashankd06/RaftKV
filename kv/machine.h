#pragma once
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace raftkv {
using Args = std::vector<std::string>;
struct Result {
    std::string reply;
    bool duplicate = false;
    int leader = -1;
};

std::string encode(const Args& args);
std::string validate(const Args& args);
bool isWrite(const Args& args);

class Machine {
public:
    std::string snapshot(std::uint64_t index, std::uint64_t term) const;
    static Machine restore(std::string_view bytes, std::uint64_t index, std::uint64_t term);
    Result apply(std::string_view bytes);
    std::string read(const Args& args) const;
private:
    struct Session {
        std::uint64_t id;
        Args command;
        std::string reply;
    };
    std::string execute(const Args& args);
    std::unordered_map<std::string, std::string> values;
    std::unordered_map<std::string, Session> sessions;
};
} // namespace raftkv
