#pragma once
#include "transport/transport.h"
#include "transport/wire.h"
#include "transport/splitmix64.h"
#include <unordered_map>

namespace raftkv {
int listener(int epoll, int port);
void interest(int epoll, int fd, bool write, bool add = false);

class TcpTransport final : public Transport<Message> {
public:
    TcpTransport(int epoll, int id, std::string cluster, std::vector<int> ports);
    ~TcpTransport() override;
    void tick() override;
    void send(int from, int to, const Message& msg) override;
    void onReceive(int node, Receiver receive) override;
    bool handle(int fd, unsigned events);
private:
    struct Link {
        int peer = -1;
        bool connecting = false, ready = false;
        Counter last = 0;
        std::string input;
        wire::Queue output;
    };
    struct Peer {
        int fd = -1, backoff = 2;
        Counter retry = 0;
    };
    void dial(int peer);
    void closeLink(int fd);
    bool readLink(int fd, Link& link);
    bool flush(int fd, Link& link);
    void retry(int peer);
    int epoll, id, server;
    std::string cluster;
    std::vector<int> ports;
    std::vector<Peer> peers;
    std::unordered_map<int, Link> links;
    Receiver receive;
    Counter now = 0;
    SplitMix64 random;
};
}
