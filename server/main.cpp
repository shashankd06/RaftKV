#include "kv/service.h"
#include "server/resp.h"
#include "transport/tcp.h"
#include <sys/epoll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <unistd.h>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <iostream>
#include <fstream>
#include <set>
#include <thread>

namespace raftkv {
namespace {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
volatile std::sig_atomic_t stopping = 0;
void stop(int) { stopping = 1; }

int number(std::string_view text, int max) {
    int value;
    auto end = text.data() + text.size();
    auto r = std::from_chars(text.data(), end, value);
    if (r.ec != std::errc{} || r.ptr != end || value < 0 || value > max)
        throw std::invalid_argument("invalid numeric argument");
    return value;
}

struct Config {
    int id;
    std::string cluster, dir;
    std::vector<int> peers, clients;
    Config(int argc, char** argv) {
        int count = argc - 4;
        if (count != 3 && count != 5)
            throw std::invalid_argument("usage: raftkv ID CLUSTER DIR ID:PEER:CLIENT ...");
        id = number(argv[1], count-1);
        cluster = argv[2];
        dir = argv[3];
        if (cluster.empty() || cluster.size() > 128 || dir.empty())
            throw std::invalid_argument("invalid cluster or data directory");
        peers.resize(count);
        clients.resize(count);
        std::set<int> ports{0};
        for (int i = 4; i < argc; ++i) {
            std::string_view part(argv[i]);
            auto next = [&] {
                auto pos = part.find(':');
                if (pos == part.npos) throw std::invalid_argument("expected ID:PEER:CLIENT");
                auto token = part.substr(0, pos);
                part.remove_prefix(pos+1);
                return token;
            };
            int member = number(next(), count-1);
            if (peers[member]) throw std::invalid_argument("duplicate member");
            peers[member] = number(next(), 65535);
            clients[member] = number(part, 65535);
            if (!ports.insert(peers[member]).second || !ports.insert(clients[member]).second)
                throw std::invalid_argument("invalid or duplicate port");
        }
    }
};

struct DataLock {
    int fd;
    explicit DataLock(const std::string& directory) {
        std::filesystem::create_directories(directory);
        fd = open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC);
        if (fd < 0 || flock(fd, LOCK_EX | LOCK_NB) < 0)
            throw std::runtime_error("data directory locked or inaccessible");
    }
    ~DataLock() { close(fd); }
};

// Keep test latency injection and the monotonic clock outside storage and Raft.
struct TimedFile final : File {
    DiskFile disk;
    int delay = 0;
    std::function<void(long long)> report;
    explicit TimedFile(const std::string& path) : disk(path) {
        if (auto env = std::getenv("RAFTKV_SYNC_DELAY_MS")) delay = number(env, 2000);
    }
    std::string readSnapshot() override { return disk.readSnapshot(); }
    std::string readAll() override { return disk.readAll(); }
    void stage(std::string_view data) override { disk.stage(data); }
    void syncTemp() override { disk.syncTemp(); }
    void replace(bool snap) override { disk.replace(snap); }
    void append(std::string_view data) override { disk.append(data); }
    void truncateTo(std::size_t n) override { disk.truncateTo(n); }
    void syncDirectory() override { disk.syncDirectory(); }
    void sync() override {
        auto start = Clock::now();
        int wait = delay;
        if (auto path = std::getenv("RAFTKV_DELAY_FILE")) {
            std::ifstream setting(path);
            int current;
            if (setting >> current && current >= 0 && current <= 2000) wait = current;
        }
        if (wait) std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        disk.sync();
        if (report) report((Clock::now()-start)/1us);
    }
};

struct Call {
    Args args;
    Ticket ticket;
    std::string ready;
    std::size_t bytes;
    Counter deadline;
};

struct Client {
    Resp parser;
    std::deque<Call> calls;
    std::size_t queued = 0;
    std::string output;
    bool ended = false;

    void readRequests(int fd, Counter now) {
        char buf[16384];
        auto n = recv(fd, buf, sizeof buf, 0);
        if (n < 0 && (errno == EAGAIN || errno == EINTR)) return;
        try {
            if (n <= 0) {
                ended = true;
                parser.end();
                return;
            }
            if (queued + parser.size() + n > Resp::maxBuffer)
                throw std::invalid_argument("connection limit");
            parser.feed({buf, std::size_t(n)});
            for (;;) {
                auto before = parser.size();
                auto args = parser.next();
                if (!args) return;
                if (calls.size() >= 256) throw std::invalid_argument("pipeline limit");
                auto size = before - parser.size();
                queued += size;
                std::string ready;
                // PING can complete immediately behind an outstanding Raft ticket.
                if (*args == Args{"PING"}) ready = "+PONG\r\n";
                auto offset = args->front() == "RAFTKV.REQ" ? 3u : 0u;
                if (args->size() > offset + 3 && (*args)[offset] == "SET")
                    ready = "-ERR SET options including EX unsupported\r\n";
                calls.push_back({std::move(*args), {}, std::move(ready), size, now + 300});
            }
        } catch (const std::invalid_argument&) {
            ended = true;
            calls.push_back({{}, {}, "-ERR invalid or oversized RESP request\r\n", 0, now});
        }
    }

    bool pump(int fd, Service& api, const Config& config, int hint, Counter now) {
        // Only the head can retire. Serialize dependent writes and reads so a
        // pipelined GET observes the preceding SET on the same connection.
        while (!calls.empty() && output.size() < Resp::maxBuffer/2) {
            auto& call = calls.front();
            if (call.ready.empty()) {
                if (!call.ticket) call.ticket = api.start(call.args);
                auto result = api.poll(call.ticket);
                if (!result && now < call.deadline) break;
                if (!result) {
                    api.cancel(call.ticket);
                    result = Result{"-TRYAGAIN"};
                }
                int leader = result->leader >= 0 ? result->leader : hint;
                call.ready = response(*result, leader < 0 ? 0 : config.clients.at(leader));
            }
            output += call.ready;
            queued -= call.bytes;
            calls.pop_front();
        }
        if (!output.empty()) {
            auto n = send(fd, output.data(), output.size(), MSG_NOSIGNAL);
            if (n > 0) output.erase(0,n);
            else if (n == 0 || (errno != EAGAIN && errno != EINTR)) return false;
        }
        return !(ended && calls.empty() && output.empty());
    }
};

void run(const Config& config) {
    DataLock lock(config.dir);
    int loop = epoll_create1(EPOLL_CLOEXEC);
    if (loop < 0) throw std::runtime_error("epoll_create1");
    int id = config.id;
    TimedFile disk(config.dir + "/wal");
    TcpTransport tcp(loop, id, config.cluster, config.peers);
    int frontend = listener(loop, config.clients[id]);
    SplitMix64 random(Clock::now().time_since_epoch().count() + id);
    Counter ticks = 0;
    bool ticking = false;
    Replica node(id, config.peers.size(), [&] { return random.range(30, 55); }, disk,
        [&](const Outbox& out) {
            if (ticking && !out.empty() && out.front().message.kind == Kind::AppendEntries)
                std::clog << "node=" << id << " term=" << out.front().message.term
                          << " role=leader heartbeat_us=" << Clock::now().time_since_epoch()/1us << '\n';
            for (auto& send : out) tcp.send(id, send.to, send.message);
        });
    Service api(node);
    auto log = [&]() -> std::ostream& {
        static const char* roles[] = {"follower","pre","candidate","leader"};
        return std::clog << "node=" << id << " term=" << node.state().term
                         << " role=" << roles[int(node.role())] << ' ';
    };
    disk.report = [&](long long us) { log() << "wal_sync_us=" << us << '\n'; };
    int hint = -1;
    auto apply = [&] {
        api.refresh();
        for (const auto& entry : node.takeCommitted()) api.apply(entry);
        if (api.due(32) && api.image().size() <= wire::maxFrame-128) api.compact();
        if (node.leaderHint() >= 0) hint = node.leaderHint();
    };
    tcp.onReceive(id, [&](int from, const Message& msg) {
        node.receive(from, msg);
        apply();
    });
    std::map<int, Client> clients;
    auto remove = [&](int fd) {
        for (auto& call : clients.at(fd).calls) if (call.ticket) api.cancel(call.ticket);
        clients.erase(fd);
        close(fd);
    };
    std::clog << std::unitbuf;
    log() << "ready port=" << config.clients[id] << " base=" << node.state().base << '\n';
    auto deadline = Clock::now() + 10ms;
    auto role = node.role();
    while (!stopping) {
        epoll_event events[64];
        int count = epoll_wait(loop, events, 64, 5);
        if (count < 0 && errno != EINTR) throw std::runtime_error("epoll_wait");
        for (int i = 0; i < count; ++i) {
            int fd = events[i].data.fd;
            auto flags = events[i].events;
            if (tcp.handle(fd, flags)) continue;
            if (fd == frontend) {
                int client = accept4(fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (client >= 0) {
                    if (clients.size() >= 256) close(client);
                    else {
                        clients.try_emplace(client);
                        interest(loop, client, false, true);
                    }
                }
            } else if (clients.count(fd)) {
                auto& c = clients.at(fd);
                if (flags & (EPOLLERR | EPOLLHUP)) remove(fd);
                else if (!c.ended && (flags & (EPOLLIN | EPOLLRDHUP))) c.readRequests(fd,ticks);
            }
        }
        // Catch up elapsed logical time after a blocking sync without relying
        // on the wall clock for read safety.
        auto now = Clock::now();
        while (deadline <= now) {
            deadline += 10ms;
            ++ticks;
            tcp.tick();
            ticking = true;
            node.tick();
            ticking = false;
            apply();
        }
        if (role != node.role()) {
            role = node.role();
            log() << "transition tick=" << ticks << '\n';
        }
        for (auto it = clients.begin(); it != clients.end();) {
            auto& [fd, client] = *it++;
            if (!client.pump(fd, api, config, hint, ticks)) remove(fd);
            else interest(loop, fd, !client.output.empty());
        }
    }
    for (auto& item : clients) close(item.first);
    close(frontend);
    close(loop);
}
}
}
int main(int argc, char** argv) {
    std::signal(SIGTERM, raftkv::stop);
    std::signal(SIGINT, raftkv::stop);
    try {
        raftkv::run(raftkv::Config(argc,argv));
    } catch (const std::exception& e) {
        std::cerr << "startup or fatal replica error: " << e.what() << '\n';
        return 1;
    }
}
