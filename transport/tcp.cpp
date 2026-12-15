#include "transport/tcp.h"
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <algorithm>
#include <system_error>

namespace raftkv {
namespace {
sockaddr_in local(int port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    return addr;
}
bool again() { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR; }
void noDelay(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}
}

void interest(int epoll, int fd, bool write, bool add) {
    epoll_event event{};
    event.data.fd = fd;
    event.events = EPOLLIN | EPOLLRDHUP;
    if (write) event.events |= EPOLLOUT;
    if (epoll_ctl(epoll, add ? EPOLL_CTL_ADD : EPOLL_CTL_MOD, fd, &event) < 0)
        throw std::system_error(errno, std::generic_category(), "epoll_ctl");
}

int listener(int epoll, int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1;
    auto addr = local(port);
    if (fd < 0 || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0 ||
        bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 || listen(fd, 128) < 0)
        throw std::system_error(errno, std::generic_category(), "listen port " + std::to_string(port));
    interest(epoll, fd, false, true);
    return fd;
}

TcpTransport::TcpTransport(int epoll, int id, std::string cluster, std::vector<int> ports)
    : epoll(epoll), id(id), server(listener(epoll, ports.at(id))), cluster(std::move(cluster)),
      ports(std::move(ports)), peers(this->ports.size()), random(id + 13) {}

TcpTransport::~TcpTransport() {
    for (auto& item : links) close(item.first);
    close(server);
}

void TcpTransport::onReceive(int node, Receiver callback) {
    if (node != id) throw std::invalid_argument("wrong endpoint");
    receive = std::move(callback);
}

void TcpTransport::retry(int peer) {
    auto& p = peers.at(peer);
    p.fd = -1;
    p.retry = now + p.backoff + random.range(0, p.backoff);
    p.backoff = std::min(100, p.backoff * 2);
}

void TcpTransport::closeLink(int fd) {
    auto peer = links.at(fd).peer;
    if (peer >= 0 && peers[peer].fd == fd) retry(peer);
    close(fd);
    links.erase(fd);
}

void TcpTransport::dial(int peer) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return retry(peer);
    auto addr = local(ports[peer]);
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 && errno != EINPROGRESS) {
        close(fd);
        return retry(peer);
    }
    noDelay(fd);
    peers[peer].fd = fd;
    auto& link = links[fd];
    link.peer = peer;
    link.connecting = true;
    link.last = now;
    link.output.push(wire::hello(cluster, id, peer));
    interest(epoll, fd, true, true);
}

void TcpTransport::tick() {
    ++now;
    std::vector<int> dead;
    for (const auto& [fd, link] : links)
        if (now - link.last > (link.ready ? 300u : 100u)) dead.push_back(fd);
    for (int fd : dead) closeLink(fd);
    for (int i = id+1; i < int(peers.size()); ++i)
        if (peers[i].fd < 0 && now >= peers[i].retry) dial(i);
}

bool TcpTransport::flush(int fd, Link& link) {
    auto pending = link.output.pending();
    if (!pending.empty()) {
        auto n = ::send(fd, pending.data(), pending.size(), MSG_NOSIGNAL);
        if (n > 0) link.output.sent(n);
        else if (n == 0 || !again()) return false;
    }
    interest(epoll, fd, !link.output.pending().empty());
    return true;
}

void TcpTransport::send(int from, int to, const Message& msg) {
    if (from != id) throw std::invalid_argument("wrong sender");
    int fd = peers.at(to).fd;
    if (fd < 0 || !links.at(fd).ready) return;
    auto& link = links.at(fd);
    // Never cut a queued frame. Drop the newest RPC on overflow.
    if (msg.snapshot.size() > wire::maxFrame - 128) return;
    if (link.output.push(wire::encodeMessage(msg)) && !flush(fd, link))
        shutdown(fd, SHUT_RDWR); // Close after the current callback unwinds.
}

bool TcpTransport::readLink(int fd, Link& link) {
    char block[16384];
    auto n = recv(fd, block, sizeof block, 0);
    if (n <= 0) return n < 0 && again();
    link.input.append(block, n);
    for (;;) {
        Message msg{};
        try {
            auto payload = wire::take(link.input);
            if (!payload) return true;
            if (!link.ready) {
                int peer = wire::handshake(*payload, cluster, id, link.peer);
                auto& p = peers.at(peer);
                if (p.fd >= 0 && p.fd != fd) return false;
                if (link.peer < 0) link.output.push(wire::hello(cluster, id, peer));
                p.fd = fd;
                p.backoff = 2;
                link.peer = peer;
                link.last = now;
                link.ready = true;
                if (!flush(fd, link)) return false;
                continue;
            }
            msg = wire::decodeMessage(*payload);
        } catch (const std::runtime_error&) {
            return false;
        }
        link.last = now;
        // Storage exceptions must escape to the server, never become a packet drop.
        receive(link.peer, msg);
    }
}

bool TcpTransport::handle(int fd, unsigned events) {
    if (fd == server) {
        int incoming = accept4(server, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (incoming >= 0) {
            if (links.size() >= 32) close(incoming);
            else {
                noDelay(incoming);
                links[incoming].last = now;
                interest(epoll, incoming, false, true);
            }
        }
        return true;
    }
    auto it = links.find(fd);
    if (it == links.end()) return false;
    auto& link = it->second;
    bool ok = !(events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP));
    if (ok && link.connecting) {
        int error = 0;
        socklen_t length = sizeof error;
        ok = getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length) == 0 && !error;
        link.connecting = false;
    }
    if (ok && (events & EPOLLOUT)) ok = flush(fd, link);
    if (ok && (events & EPOLLIN)) ok = readLink(fd, link);
    if (!ok) closeLink(fd);
    return true;
}
}
