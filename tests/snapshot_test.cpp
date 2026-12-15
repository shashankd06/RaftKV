#include "tests/cluster.h"
#include <gtest/gtest.h>

namespace raftkv {
TEST(Snapshot, Canonical) {
    SCOPED_TRACE("seed 801");
    Machine a, b;
    std::vector<Args> writes;
    for (int i = 0; i < 40; ++i) {
        auto key = std::string("k\0", 2) + std::to_string(i);
        writes.push_back({"RAFTKV.REQ",key,"42","SET",key,key});
    }
    for (const auto& args : writes) a.apply(encode(args));
    std::reverse(writes.begin(), writes.end());
    for (const auto& args : writes) b.apply(encode(args));
    auto bytes = a.snapshot(40, 3);
    EXPECT_EQ(bytes, b.snapshot(40, 3));
    auto restored = Machine::restore(bytes, 40, 3);
    for (const auto& args : writes) EXPECT_TRUE(restored.apply(encode(args)).duplicate);
    EXPECT_THROW(Machine::restore(bytes, 41, 3), std::runtime_error);
    bytes.back() ^= 1;
    EXPECT_THROW(Machine::restore(bytes, 40, 3), std::runtime_error);
}

TEST(Snapshot, GenerationAndSuffix) {
    SCOPED_TRACE("seed 802");
    FaultFile file;
    Wal wal(file);
    HardState state{3, 1};
    state.log.push_back({2, "a"});
    wal.persist(state);
    state.log.push_back({3, "b"});
    wal.persist(state);
    state.log = {{2, ""}, {3, "b"}};
    state.base = 1;
    state.snapshot = Machine{}.snapshot(1, 2);
    file.point = [&](const char* point) {
        if (std::string(point) == "before rename") {
            EXPECT_EQ(file.temp, file.syncedTemp);
            if (file.temp.substr(0, 4) == "WAL5") EXPECT_FALSE(file.stableSnapshot.empty());
        }
    };
    wal.persist(state);
    file.point = [](const char*) {};
    state.log.push_back({3, "c"});
    wal.persist(state);
    file.crash();
    Wal restarted(file);
    ASSERT_EQ(restarted.recovered().log, state.log);
    EXPECT_EQ(restarted.recovered().votedFor, 1);
    EXPECT_EQ(restarted.recovered().snapshot, state.snapshot);
    file.snapshot.back() ^= 1;
    EXPECT_THROW({ Wal broken(file); }, std::runtime_error);
}

static Message snapshot(Counter index, Counter term, const Machine& machine) {
    Message msg{Kind::InstallSnapshot, 5, 0, false, index, term};
    msg.snapshot = machine.snapshot(index, term);
    return msg;
}

TEST(Snapshot, BoundaryAndSuffix) {
    SCOPED_TRACE("seed 803");
    for (bool match : {true, false}) {
        HardState initial{4, -1, {{0,""},{1,"a"},{2,"b"},{4,"c"}}};
        Node node(0, 3, [] { return 20; }, initial);
        auto image = snapshot(2, match ? 2 : 3, {});
        node.receive(1, image);
        EXPECT_EQ(node.state().last(), match ? 3u : 2u);
        EXPECT_EQ(node.state().at(2).term, image.logTerm);
        auto old = snapshot(1, 1, {});
        node.receive(1, image);
        node.receive(1, old);
        ASSERT_EQ(node.state().base, 2u);
        EXPECT_EQ(node.commitIndex(), 2u);
        EXPECT_FALSE(node.receive(1,{Kind::AppendEntries,5,0,false,1,1}).at(0).message.granted);
        EXPECT_TRUE(node.receive(1,{Kind::AppendEntries,5,0,false,2,image.logTerm}).at(0).message.granted);
        EXPECT_FALSE(node.receive(2,{Kind::RequestVote,6,0,false,99,1}).at(0).message.granted);
    }
}

TEST(Snapshot, AppliedOnly) {
    SCOPED_TRACE("seed 804");
    FaultFile file;
    Replica node(0, 3, [] { return 20; }, file, [](const Outbox&) {});
    Service api(node);
    node.receive(1, {Kind::AppendEntries,1,0,false,0,0,1,Entry{1,""}});
    node.receive(1, {Kind::AppendEntries,1,0,false,1,1,2,Entry{1,encode({"SET","x","9"})}});
    auto batch = node.takeCommitted();
    api.apply(batch.at(0));
    api.compact();
    ASSERT_EQ(node.state().base, 1u);
    EXPECT_EQ(node.state().last(), 2u);
    api.apply(batch.at(1));
    api.compact();
    EXPECT_EQ(node.state().base, 2u);
    file.crash();
    Replica boot(0, 3, [] { return 20; }, file, [](const Outbox&) {});
    Service service(boot);
    EXPECT_EQ(service.image(), api.image());
}

TEST(Snapshot, AliceAndReadIndex) {
    SCOPED_TRACE("seed 805");
    FaultFile disk;
    Args alice{"RAFTKV.REQ","alice","42","INCR","x"};
    {
        Replica node(0, 3, [] { return 20; }, disk, [](const Outbox&) {});
        Service api(node);
        Counter last = 0;
        for (auto& args : std::vector<Args>{{"SET","x","6"},alice,{"INCR","x"}}) {
            node.receive(1, {Kind::AppendEntries,1,0,false,last,last ? 1u : 0u,last+1,Entry{1,encode(args)}});
            ++last;
            api.apply(node.takeCommitted().at(0));
        }
        api.compact();
    }
    disk.crash();
    Outbox out;
    Replica node(0, 3, [] { return 20; }, disk, [&](auto& sends) { out = sends; });
    Service api(node);
    for (int i = 0; i < 20; ++i) node.tick();
    EXPECT_EQ(out.at(0).message.logTerm, 1u);
    node.receive(1, {Kind::PreVoteReply,1,1,true});
    node.receive(1, {Kind::VoteReply,2,0,true});
    EXPECT_EQ(out.at(0).message.logTerm, 1u);
    node.receive(1, {Kind::AppendReply,2,20,true,4});
    api.apply(node.takeCommitted().at(0));
    auto retry = api.start(alice);
    node.receive(1, {Kind::AppendReply,2,20,true,5});
    api.apply(node.takeCommitted().at(0));
    ASSERT_TRUE(api.poll(retry));
    EXPECT_EQ(api.poll(retry)->reply, ":7");
    EXPECT_TRUE(api.poll(retry)->duplicate);
    api.compact();
    auto read = api.start({"GET","x"});
    EXPECT_FALSE(api.poll(read));
    auto ack = out.at(0).message;
    ack.kind = Kind::AppendReply;
    ack.granted = true;
    node.receive(1, ack);
    ASSERT_TRUE(api.poll(read));
    EXPECT_EQ(api.poll(read)->reply, "$8");
    EXPECT_EQ(node.state().log.size(), 1u);
}

TEST(Snapshot, InstallReplacesBothMaps) {
    SCOPED_TRACE("seed 806");
    FaultFile disk;
    Replica node(0, 3, [] { return 20; }, disk, [](const Outbox&) {});
    Service api(node);
    Machine a, b;
    a.apply(encode({"RAFTKV.REQ","a","2","SET","gone","1"}));
    b.apply(encode({"RAFTKV.REQ","b","3","SET","fresh","2"}));
    node.receive(1, snapshot(2, 1, a));
    api.refresh();
    EXPECT_EQ(api.image(), a.snapshot(2,1));
    node.receive(1, snapshot(3, 2, b));
    api.refresh();
    EXPECT_EQ(api.image(), b.snapshot(3,2));
}

TEST(Snapshot, PowerLoss) {
    SCOPED_TRACE("seed 807");
    // Two atomic replacements, each with four before/after pairs. A rename
    // whose directory sync was interrupted may resolve to either name.
    int cuts = 0;
    for (bool install : {false, true}) {
        for (int target = 0; target < 16; ++target) {
            for (bool keep : {false, true}) {
                SCOPED_TRACE(target);
                FaultFile disk;
                Machine machine;
                auto set = encode({"SET","x","before"});
                machine.apply(set);
                int calls = 0;
                {
                    Replica node(0, 3, [] { return 20; }, disk, [](auto&) {});
                    Service api(node);
                    node.receive(1, {Kind::AppendEntries,1,0,false,0,0,1,Entry{1,set}});
                    api.apply(node.takeCommitted().at(0));
                    disk.point = [&](const char*) {
                        if (calls++ == target) throw PowerLoss();
                    };
                    if (install) {
                        machine.apply(encode({"SET","x","after"}));
                        EXPECT_THROW(node.receive(1, snapshot(2, 4, machine)), PowerLoss);
                    } else {
                        EXPECT_THROW(api.compact(), PowerLoss);
                    }
                    EXPECT_THROW(node.tick(), std::logic_error);
                }
                disk.point = [](const char*) {};
                disk.crash(0, keep);
                Replica boot(0, 3, [] { return 20; }, disk, [](auto&) {});
                Service service(boot);
                bool newImage = target >= 7 || (keep && target >= 5);
                if (newImage) {
                    EXPECT_EQ(boot.state().base, install ? 2u : 1u);
                    EXPECT_EQ(service.image(), machine.snapshot(install ? 2 : 1, install ? 4 : 1));
                } else {
                    EXPECT_EQ(boot.state().base, 0u);
                    EXPECT_EQ(boot.state().at(1).command, set);
                }
                // A second restart must replay the new delta exactly once.
                auto last = boot.state().last();
                boot.receive(1, {Kind::AppendEntries,6,0,false,last,boot.state().at(last).term,
                                 last+1,Entry{6,encode({"SET","x","new"})}});
                disk.crash();
                Wal again(disk);
                EXPECT_EQ(again.recovered().log, boot.state().log);
                EXPECT_EQ(again.recovered().base, boot.state().base);
                ++cuts;
            }
        }
    }
    std::cout << "Power cuts: " << cuts << " (creation and install)\n";
}

TEST(Snapshot, Progress) {
    SCOPED_TRACE("seed 808");
    Node leader(0, 3, [] { return 20; });
    Node lag(2, 3, [] { return 20; });
    for (int i = 0; i < 20; ++i) leader.tick();
    leader.receive(1, {Kind::PreVoteReply,0,1,true});
    leader.receive(1, {Kind::VoteReply,1,0,true});
    leader.receive(1, {Kind::AppendReply,1,20,true,1});
    leader.takeCommitted();
    leader.compact(1, Machine{}.snapshot(1,1));
    auto msg = leader.propose(encode({"INCR","x"})).at(1).message;
    ASSERT_EQ(msg.kind, Kind::InstallSnapshot);
    auto ack = lag.receive(0, msg).at(0).message;
    auto next = leader.receive(2, ack);
    ASSERT_EQ(next.size(), 1u);
    EXPECT_EQ(next.front().message.kind, Kind::AppendEntries);
    EXPECT_EQ(next.front().message.index, 1u);
    EXPECT_TRUE(leader.receive(2, ack).empty());
    auto applied = lag.receive(0, next.front().message).at(0).message;
    leader.receive(2, applied);
    EXPECT_EQ(leader.commitIndex(), 2u);
    EXPECT_EQ(lag.state().last(), 2u);
}

TEST(Snapshot, Soak) {
    SCOPED_TRACE("seed 809");
    FaultFile disk;
    Replica node(0, 3, [] { return 20; }, disk, [](auto&) {});
    Service service(node);
    std::size_t maxBytes = 0, maxLog = 0;
    for (Counter i = 0; i < 20000; ++i) {
        auto command = encode({"RAFTKV.REQ","fixed",std::to_string(i+1),"INCR","x"});
        node.receive(1, {Kind::AppendEntries,1,0,false,i,i ? 1u : 0u,i+1,Entry{1,command}});
        service.apply(node.takeCommitted().at(0));
        maxBytes = std::max(maxBytes, disk.bytes.size());
        maxLog = std::max(maxLog, node.state().log.size()-1);
        if (service.due(5)) service.compact();
    }
    std::cout << "20000 writes, peak entries " << maxLog << ", peak WAL bytes " << maxBytes << '\n';
    EXPECT_LE(maxLog, 5u);
    EXPECT_LT(maxBytes, 1024u);
    EXPECT_EQ(node.state().base, 20000u);
}

// The follower can compact one slot ahead of the leader's match estimate
// when it receives a committed entry but its success reply is dropped.
TEST(Snapshot, LostAckAtFollowerBoundary) {
    SCOPED_TRACE("seed 810");
    Node leader(0, 3, [] { return 20; });
    Node follower(2, 3, [] { return 20; });
    for (int i = 0; i < 20; ++i) leader.tick();
    leader.receive(1, {Kind::PreVoteReply,0,1,true});
    leader.receive(1, {Kind::VoteReply,1,0,true});
    leader.receive(1, {Kind::AppendReply,1,20,true,1});
    auto behind = leader.propose(encode({"INCR","x"})).at(1).message;
    follower.receive(0, behind); // Successful reply is lost.
    follower.takeCommitted();
    follower.compact(1, Machine{}.snapshot(1,1));
    auto rejection = follower.receive(0, behind).at(0).message;
    ASSERT_FALSE(rejection.granted);
    auto retry = leader.receive(2, rejection);
    ASSERT_EQ(retry.size(), 1u);
    EXPECT_EQ(leader.commitIndex(), 1u);
    ASSERT_EQ(retry.front().message.index, 1u);
    auto success = follower.receive(0, retry.front().message).at(0).message;
    ASSERT_TRUE(success.granted);
    leader.receive(2, success);
    EXPECT_EQ(leader.commitIndex(), 2u);
}

TEST(Snapshot, LiveDataScaling) {
    for (int keys : {100, 1000}) for (int clients : {100, 1000}) {
        FaultFile disk;
        Replica node(0, 3, [] { return 20; }, disk, [](auto&) {});
        Service service(node);
        std::size_t baseline = 0, peak = 0;
        for (Counter i = 1; i <= 20000; ++i) {
            auto cmd = encode({"RAFTKV.REQ", std::to_string(1000 + i % clients),
                               std::to_string(100000 + i), "SET",
                               std::to_string(1000 + i % keys), "value"});
            node.receive(1, {Kind::AppendEntries,1,0,false,i-1,i == 1 ? 0u : 1u,i,Entry{1,cmd}});
            service.apply(node.takeCommitted().at(0));
            peak = std::max(peak, disk.bytes.size());
            if (service.due(100)) service.compact();
            if (i == 2000) baseline = disk.snapshot.size();
            if (i == 2000 || i == 20000) {
                EXPECT_EQ(baseline, disk.snapshot.size());
                EXPECT_EQ(disk.bytes.size(), 16u);
                EXPECT_LT(peak, 16000u);
                std::cout << "keys=" << keys << " clients=" << clients << " ops=" << i
                          << " checkpoint=" << disk.snapshot.size() << " WAL=" << disk.bytes.size()
                          << " peakWAL=" << peak << '\n';
            }
        }
    }
}
} // namespace raftkv
