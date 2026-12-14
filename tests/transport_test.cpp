#include "transport/sim_transport.h"
#include <gtest/gtest.h>

using namespace raftkv;

TEST(Simulation, FaultsAndLifecycle) {
    SimTransport<int> net(7);
    std::vector<int> received;
    net.onReceive(2, [&](int from, int value) {
        EXPECT_EQ(from, 1);
        received.push_back(value);
    });
    net.configure({0, 100, 3, 3});
    net.send(1, 2, 10);
    net.configure({0, 0, 1});
    net.send(1, 2, 20);
    net.tick();
    EXPECT_EQ(received, std::vector<int>{20});
    net.tick();
    net.tick();
    EXPECT_EQ(received, (std::vector<int>{20, 10, 10}));

    net.configure({100, 0, 1});
    net.send(1, 2, 30);
    net.configure({});
    net.partition(1, 2);
    net.send(1, 2, 40);
    net.heal();
    net.send(1, 2, 50);
    net.crash(2);
    net.tick();
    net.restart(2);
    net.send(1, 2, 60);
    net.tick();
    EXPECT_EQ(received, (std::vector<int>{20, 10, 10, 60}));
}
