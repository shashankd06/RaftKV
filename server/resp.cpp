#include "server/resp.h"
#include <charconv>
#include <stdexcept>

namespace raftkv {
namespace {
[[noreturn]] void invalid() { throw std::invalid_argument("bad RESP request"); }

bool length(std::string_view& data, char prefix, std::size_t limit, std::size_t& n) {
    if (data.empty()) return false;
    if (data.front() != prefix) invalid();
    auto end = data.find("\r\n");
    if (end == data.npos) {
        if (data.size() > 12) invalid();
        return false;
    }
    auto number = std::from_chars(data.data()+1, data.data()+end, n);
    if (number.ec != std::errc{} || number.ptr != data.data()+end || n > limit) invalid();
    data.remove_prefix(end+2);
    return true;
}
void upper(std::string& text) {
    for (auto& c : text) if (c >= 'a' && c <= 'z') c -= 'a' - 'A';
}
}

void Resp::feed(std::string_view bytes) {
    if (bytes.size() > maxBuffer - input.size()) invalid();
    input.append(bytes);
}

std::optional<Args> Resp::next() {
    std::string_view data(input);
    std::size_t count, size;
    if (!length(data, '*', maxArgs, count)) return {};
    if (!count) invalid();
    Args args;
    while (count--) {
        if (!length(data, '$', maxBulk, size) || data.size() < size + 2) return {};
        if (data.substr(size, 2) != "\r\n") invalid();
        args.emplace_back(data.substr(0, size));
        data.remove_prefix(size + 2);
    }
    input.erase(0, input.size() - data.size());
    upper(args.front());
    if (args.front() == "RAFTKV.REQ" && args.size() > 3) upper(args[3]);
    return args;
}

void Resp::end() const {
    if (!input.empty()) invalid();
}

std::string response(const Result& result, int port) {
    const auto& text = result.reply;
    if (text == "_") return "$-1\r\n";
    if (text == "-NOTLEADER" || text == "-TRYAGAIN")
        return "-TRYAGAIN leader " + (port ? "127.0.0.1:" + std::to_string(port) : "unknown") + "\r\n";
    if (!text.empty() && text.front() == '$')
        return "$" + std::to_string(text.size()-1) + "\r\n" + text.substr(1) + "\r\n";
    return text + "\r\n";
}
} // namespace raftkv
