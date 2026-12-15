#include "tests/cluster.h"
#include <fstream>
#include <sstream>

namespace raftkv {
TEST(Conformance, Simulated) {
    Cluster cluster(3, 900, nullptr, {}, true);
    cluster.threshold = 5;
    cluster.run(100);
    int leader = cluster.soleLeader();
    ASSERT_GE(leader, 0);
    std::ifstream scenarios(SCENARIOS);
    ASSERT_TRUE(scenarios);
    std::string line;
    while (std::getline(scenarios,line)) {
        std::istringstream input(line);
        std::string expected, arg;
        std::getline(input,expected,'\t');
        Args args;
        while (std::getline(input,arg,'\t')) args.push_back(arg);
        auto ticket = cluster.start(leader,args);
        cluster.run(12);
        auto result = cluster.poll(leader,ticket);
        ASSERT_TRUE(result);
        EXPECT_EQ(result->reply, expected) << line;
    }
}
}
