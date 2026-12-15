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
} // namespace raftkv
