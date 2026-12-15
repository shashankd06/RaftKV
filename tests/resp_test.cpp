#include "server/resp.h"
#include "transport/splitmix64.h"
#include <gtest/gtest.h>

namespace raftkv {
TEST(Resp, Chunking) {
    for (unsigned seed = 0; seed < 2000; ++seed) {
        SplitMix64 random(seed);
        std::string value(random.range(0, 200), ' ');
        for (auto& c : value) c = static_cast<char>(random.next());
        auto wire = "*3\r\n$3\r\nset\r\n$1\r\nk\r\n$" + std::to_string(value.size()) +
                    "\r\n" + value + "\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
        Resp parser;
        std::vector<Args> actual;
        for (std::size_t pos = 0; pos < wire.size();) {
            auto chunk = wire.substr(pos, random.range(1, 24));
            parser.feed(chunk);
            pos += chunk.size();
            while (auto args = parser.next()) actual.push_back(*args);
        }
        parser.end();
        EXPECT_EQ(actual, (std::vector<Args>{{"SET","k",value},{"GET","k"}}));
    }
}

TEST(Resp, RejectsTruncationOverflowAndNesting) {
    std::string request = "*1\r\n$4\r\nPING\r\n";
    for (std::size_t n = 1; n < request.size(); ++n) {
        Resp parser;
        parser.feed(request.substr(0,n));
        EXPECT_FALSE(parser.next());
        EXPECT_THROW(parser.end(), std::invalid_argument);
    }
    for (auto data : {"*9\r\n","*1\r\n*1\r\n","*1\r\n$65537\r\n","*1\r\n$-1\r\n",
                      "*0\r\n","*18446744073709551616\r\n","PING\r\n","*1\r\n$1\r\na!!"}) {
        Resp parser;
        parser.feed(data);
        EXPECT_THROW(parser.next(), std::invalid_argument);
    }
    Resp parser;
    EXPECT_THROW(parser.feed(std::string(Resp::maxBuffer+1, 'x')), std::invalid_argument);
}

TEST(Resp, Fuzz) {
    SplitMix64 random(301);
    for (int i = 0; i < 30000; ++i) {
        Resp parser;
        std::string bytes = i%2 ? "*1\r\n$4\r\n" : "";
        int n = random.range(0, 96);
        while (n--) bytes += char(random.next());
        try {
            parser.feed(bytes);
            while (parser.next()) {}
            parser.end();
        } catch (const std::invalid_argument&) {}
    }
}
}
