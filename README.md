# RaftKV

RaftKV is a C++17 project for learning how to build a replicated, sharded
in-memory key-value store. Start with [the design](docs/DESIGN.md).

**Phase 6** runs one Raft group over loopback TCP. Each replica owns
a WAL, snapshots, a RESP2 frontend and a single epoll loop. Sharding
has not started. Use only trusted clients and peers. There is **no TLS
or authentication**, including on the peer port.

A kill -9 test covers process crashes only. The OS can retain dirty pages.
Only the fault-injecting file layer models power loss in these tests.

## Build and test

Use Linux, CMake 3.24 or newer, a C++17 compiler, Make or Ninja,
Python 3.9+ and redis-tools (redis-cli and redis-benchmark). The tests
need permission to bind loopback sockets. On Ubuntu the Redis programs
come from the redis-tools package. For an extracted prefix, add
`-DRAFTKV_REDIS_PREFIX=/path/to/usr` when configuring.
The first configure needs HTTPS access to GitHub for GoogleTest v1.15.2.
CMake verifies the archive's SHA-256 digest.

```sh
cmake -B build && cmake --build build && ctest --test-dir build
```

To see the seed count, run the property test directly.

```sh
./build/raftkv_tests --gtest_filter=Election.SeededSafety
```

## Run a cluster

```sh
python3 -B tools/cluster.py --binary build/raftkv --dir build/demo --base 7100
```

The launcher prints three PIDs and the elected client port. In another
terminal use that port in place of 7100 below. Control-C stops the launcher
and its children. Restart the same configuration to recover data.

```sh
redis-cli -p 7100 PING
redis-cli -p 7100 SET counter 6
redis-cli -p 7100 RAFTKV.REQ alice 42 INCR counter
redis-cli -p 7100 GET counter
```

The client ports are 7100–7102 and the peer ports are 7103–7105.
A follower returns TRYAGAIN with its last leader address or unknown.
Redis CLI does not follow this hint automatically. Retry on the current
leader with the same wrapped ID and arguments after an ambiguous write.
A plain retry can execute twice. PING is local on every node.

For manual deployment run one command per node, changing the first
argument and directory. IDs must be contiguous from zero. Keep each
directory dedicated to the same cluster and ID. The exclusive lock
prevents concurrent owners, but cannot detect later reassignment.

```sh
build/raftkv 0 demo build/demo/0 0:7103:7100 1:7104:7101 2:7105:7102
```

Only RESP2 arrays of bulk strings are supported. Commands are PING, GET,
SET, DEL, EXISTS, INCR and RAFTKV.REQ. No inline syntax, expiration or
SET options. See [wire limits and timing](docs/DESIGN.md#phase-6-networking).

## Real process tests

```sh
python3 -B tests/live.py build/raftkv
python3 -B tests/proxy_test.py build/raftkv build/check_history
python3 -B tests/latency.py build/raftkv
python3 tools/check_network_mutations.py
```

The live test uses temporary data directories, kills only its own child
processes, checks the shared simulator scenarios and runs redis-benchmark
as a smoke test. The proxy test prints the timestamped history before
feeding it to the same C++ checker used by the simulator. A standalone
proxy listening on 7201 and forwarding to peer port 7104 can be started with

```sh
python3 -B tools/faultproxy.py 7201 7104 '[[0,500,"delay",15],[500,1500,"partition"]]'
```

Rows use elapsed milliseconds, an exclusive end time, an action and
optional delay milliseconds. Other actions are drop, duplicate and close.
Point the lower-ID member's route for that peer at the listening port.

## Client histories

```sh
RAFTKV_METRICS=build/clients.csv ./build/raftkv_tests --gtest_filter=History.SeededClients
RAFTKV_METRICS=build/hot.csv ./build/raftkv_tests --gtest_filter=History.HighContention
./build/raftkv_tests --gtest_filter='Snapshot.*:Read.MinorityAfterMajorityWrite'
```

Each seed uses independent POSIX WALs under a fresh working-directory
subdirectory, closes and reopens a replica after a simulated crash, and
checks concurrent operations on two keys. SeededClients runs 1,000
histories. HighContention adds 16 eight-operation batches to each of 1,000
histories. The CSV records per-seed peak active calls, attempts without
a response, unresolved writes and checker nanoseconds. Use a separate
output file for each test. This test needs writable disk
space and can be slow on filesystems with expensive fsync. The reported
checker time sums only history validation calls. It is not server latency.

Read [machine.cpp](kv/machine.cpp), [service.cpp](kv/service.cpp),
[the checker](tools/linearizable.cpp), then [the workload](tests/history_test.cpp).
See [the client contract](docs/DESIGN.md#phase-4-client-verification)
for assumptions, the limits of the checker and retry accounting.

## Reading the consensus code

1. [Transport](transport/transport.h) defines message delivery. The
   [simulator](transport/sim_transport.h) schedules copies independently.
   A directed partition blocks packets at send and delivery. Packets already
   sent may outlive a sender crash.
2. [Node](raft/node.h) accepts logical ticks and messages. Its
   [implementation](raft/node.cpp) returns an outbox. A timeout starts
   PreVote. A majority of probes starts a real election. A majority of votes
   elects the leader, which appends a no-op and sends AppendEntries.
   Each RPC carries at most one entry. A heartbeat carries none when the
   peer is caught up. The leader tracks next and confirmed indexes per peer.
3. [The cluster harness](tests/cluster.h) injects election timeouts
   of 15–30 ticks and delivers packets after ticking all live nodes. Leaders
   send heartbeats every 3 ticks. The test records each term's first winner
   and compares every later leadership observation against it.

4. [The invariant checker](tests/invariants.h) compares each changed
   replica with the other live and crashed replicas. It saves each leader's
   initial log and independently tracks majority replication. See the
   [directed tests](tests/replication_test.cpp) for both Figure 8 branches.

The [property test](tests/election_test.cpp) runs seeds 0–999. Each starts
healthy, isolates a leader with an uncommitted proposal and allows a new
leader to replace that suffix. It forces power cuts before and after
writes and fsyncs, then runs six
rounds with loss, delay, duplication, partitions and one random crash/restart
per round plus further storage interruptions. Separate crash images
exercise every file boundary. See the [durability contract](docs/DESIGN.md#phase-3-durability-contract)
for ordering, failure and restart semantics. After healing, the test requires a sole leader, a final committed
write and identical applied histories on every node. The commit count is
the length of one converged history, including no-ops and excluding the
index-zero sentinel. The conflict count is per seed, including the forced
partition. It does not estimate how often random partitions cause conflicts.
A successful election counts once per term with a leader, including the
initial election. Unsuccessful campaigns do not count.

### Replay a failure

SplitMix64 supplies unsigned 64-bit values. Rejection sampling removes
modulo bias without relying on library distributions. The network, timers,
fault schedule and byte cuts use seeds s through s+3. CI compares the
seed-42 SHA-256 digests from GCC and Clang/libc++. Use a seed from the GoogleTest
failure trace. For example, compare two runs of seed 42.

```sh
for run in a b; do
  RAFTKV_SEED=42 RAFTKV_TRACE=build/42-$run.trace ./build/raftkv_tests --gtest_filter=Election.SeededSafety || exit 1
done
sha256sum build/42-*.trace
cmp build/42-a.trace build/42-b.trace
```

Each trace line begins with a logical tick and event. State fields are
node, role, term, vote, last index and applied index. Packet fields are endpoints,
message kind, term, token, grant flag, index, log term, leader commit,
entry term and command, read round, snapshot CRC and compaction hint. Enum values follow declaration
order in node.h. Run the same loop with `History.SeededClients` and different filenames
to compare client histories. Both trace files can contain raw binary
command bytes. CI compares each digest between GCC and Clang/libc++.
Leave them unset for a full suite. Finite schedules cannot prove correctness
for every execution.

### Mutation checks

After the default build, run `python3 tools/check_mutations.py`. It uses
the default static GoogleTest libraries and compiles temporary variants of
node.cpp. Each must fail its targeted test and the baseline must pass.
The vote and replication mutations run the randomized test. The quorum and PreVote checks
use directed seeded scenarios because these mechanisms address availability
and term stability, which a unique-winner assertion alone cannot verify.

Run these after the default build. The second suite turns off both
direct quorum assertions in a temporary checker and requires an actual
State Machine Safety violation. The third injects publication, fsync,
CRC, tail-repair and conflict-replacement errors. Each restored control
must pass. Python 3 and the default static GoogleTest build are required.

```sh
python3 tools/check_mutations.py
python3 tools/check_divergence.py
python3 tools/check_storage_mutations.py
python3 tools/check_storage_mutations.py --chaos
python3 tools/check_kv_mutations.py
python3 tools/check_kv_mutations.py --chaos
python3 tools/check_snapshot_mutations.py
```

### Sanitizers

```sh
cmake -B build/san -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST="$PWD/build/_deps/googletest-src" \
  -DCMAKE_CXX_FLAGS="-O1 -g1 -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize-recover=all"
cmake --build build/san -j 3
ctest --test-dir build/san --output-on-failure
```

Run ThreadSanitizer separately for the C++ process targets. Python
orchestrates the tests and is outside TSan instrumentation.

```sh
cmake -B build/tsan -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST="$PWD/build/_deps/googletest-src" \
  -DCMAKE_CXX_FLAGS="-O1 -g1 -fno-omit-frame-pointer -no-pie -fsanitize=thread"
cmake --build build/tsan -j 2 --target raftkv check_history
ctest --test-dir build/tsan -L process --output-on-failure
```

## Snapshots

See [the crash protocol](docs/DESIGN.md#phase-5-snapshots) and
[the tests](tests/snapshot_test.cpp). The driver checks the configurable
applied-entry threshold after each transition. The history tests use five.
Snapshot mutation transcripts go under build/snapshot-mutants. The history
filter excludes all directed tests, including the power-loss tests.

## Limits

- Local, single-region deployment on trusted hosts. No TLS or authentication.
  Processes on one host share a failure domain.
- One replica per process, fixed groups and slots. No membership changes,
  online migration, cross-shard commands or distributed transactions.
- RESP2 subset only. No expiration. Plain commands have at-least-once retry
  semantics. Duplicate suppression requires `RAFTKV.REQ`, stable IDs and
  one outstanding wrapped write per client per shard. Session count can grow.
- Checkpoints and single-message installs are synchronous and require
  memory for whole images. The WAL can grow if application stalls or
  elections keep occurring without progress. Recovery keeps one published
  generation and fails closed on a corrupt published checkpoint.
- The dataset and sessions must fit in memory. No eviction or session expiry.
- Linearizable operations require a reachable majority. No stale follower
  reads, lease reads or synchronized-clock assumptions.
- Crash recovery assumes durable storage honors fsync. No Byzantine faults,
  disk loss or corruption beyond a torn final WAL record.

## Test suites

After configuring and building, run the short checks or the seeded workloads independently.
CI runs both on each compiler. An unfiltered CTest run includes both.

```sh
ctest --test-dir build -L fast --output-on-failure
ctest --test-dir build -L long -j 2 --output-on-failure
python3 tools/check_snapshot_mutations.py
```

Each seeded workload runs 1,000 seeds. The long suite also measures WAL stalls. SnapshotPower uses the fault file.
Each seed cuts one of the 16 before/after points in checkpoint and WAL
publication on a creator or installer. It corrupts separate copies of the
checkpoint file and the portable image. The mutation script runs only
SnapshotPower for its chaos verdict. HighContention uses POSIX WALs under /tmp, which may be tmpfs.
SeededClients writes on the build filesystem. The timing and mutation
experiments inject delays only when explicitly configured.
