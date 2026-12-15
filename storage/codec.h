#pragma once
#include "storage/wal.h"
#include <stdexcept>

namespace raftkv::codec {
inline void put(std::string& bytes, Counter value, unsigned width = 8) {
    for (unsigned i = 0; i < width; ++i) {
        bytes.push_back(static_cast<char>(value & 255));
        value >>= 8;
    }
}

inline Counter get(std::string_view& bytes, unsigned width = 8) {
    if (bytes.size() < width) throw std::runtime_error("short field");
    Counter result = 0;
    for (unsigned i = 0; i < width; ++i)
        result |= Counter(static_cast<unsigned char>(bytes[i])) << (8 * i);
    bytes.remove_prefix(width);
    return result;
}

inline void field(std::string& bytes, std::string_view data) {
    put(bytes, data.size());
    bytes.append(data);
}

inline std::string field(std::string_view& bytes) {
    auto length = get(bytes);
    if (length > bytes.size()) throw std::runtime_error("short string");
    std::string data(bytes.substr(0, length));
    bytes.remove_prefix(length);
    return data;
}

inline std::string seal(std::string bytes) {
    put(bytes, crc32(bytes), 4);
    return bytes;
}

inline std::string_view checked(std::string_view bytes) {
    if (bytes.size() < 4) throw std::runtime_error("missing checksum");
    auto tail = bytes.substr(bytes.size() - 4);
    bytes.remove_suffix(4);
    if (get(tail, 4) != crc32(bytes)) throw std::runtime_error("snapshot CRC");
    return bytes;
}
}
