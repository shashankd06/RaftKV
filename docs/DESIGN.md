# RaftKV design

This document describes the intended system. See the README for implementation status.

## Goals

- Give each successful single-shard operation one place in a sequential
  history between its invocation and response. If SET completes before GET
  starts, GET must observe that write or a later one, even after failover.
- Preserve acknowledged writes across crashes. Resume progress when a stable
  majority can communicate, including after a minority fails.
- Run separate Linux processes on localhost and support a RESP2 subset for
  redis-cli and redis-benchmark. Implement consensus and the in-memory hash
  map in C++17 without a consensus library or storage engine.
- Reproduce failures from seeds, compare applied histories and check client
  histories for linearizability. Tests provide evidence within their coverage.

## Failure model

| Event | Assumption and required behavior |
| --- | --- |
| Crash-recovery | A process can stop between any two actions and lose all RAM. Restart with the same identity and durable directory. Recover before participating. |
| Network faults | Messages may be delayed, lost, duplicated or reordered. Partitions may be asymmetric or indefinite. Count each voter once and ignore stale responses. |
| Lost client reply | A timeout leaves the outcome unknown. The write may already have committed. |
| Torn write | A crash can leave the last write-ahead log (WAL) record incomplete. Check length and CRC32, discard a torn tail and retain the valid prefix. Fail closed on other detected corruption. |
| Storage | Successful fsync preserves writes across restart. Stop participating on a persistence failure. A crash during snapshot creation must leave a recoverable prior state. |

Safety must hold even during an indefinite partition. Progress needs a
majority with sufficiently timely delivery, scheduling and disk writes for
an election and replication to finish. A three-voter shard needs two voters.
A five-voter shard needs three. An isolated old leader can still believe it
leads, but cannot obtain a fresh quorum for new reads or writes. Timeouts
trigger elections and never establish authority.

## Non-goals

- Byzantine faults, forged messages, permanent disk loss and disk corruption
  beyond a torn final WAL record.
- Clock synchronization assumptions, lease reads and stale follower reads.
- Key expiration, including SET EX, eviction and full Redis compatibility.
- TLS, authentication, multi-region deployment and production hardening.
- Membership changes, online slot migration and cross-shard transactions.

## Architecture

Each process hosts one replica of one shard. Each replica owns a data
directory and listens on distinct ports. Clients follow redirects directly.

```text
     RESP2 client
          |
          v
  +---------------------- one process -----------------------+
  | server/   parse, route, drive events, return replies      |
  |    |                                                     |
  |    +-- ticks, proposals, incoming RPCs --> raft/          |
  |    |                                      |              |
  |    +<-- ordered effects ------------------+              |
  |    |                                                     |
  |    +--> storage/     hard state, WAL, snapshots           |
  |    +--> kv/          committed commands and sessions      |
  |    +--> transport/   outbound RPCs, receive callback      |
  +-------------|--------------------------------------------+
                |   length-prefixed binary frames over TCP
                +<----> other replicas of this shard
```

- **transport/** exposes send, a receive callback and tick. SimTransport
  uses a seeded event queue with deterministic tie breaking. The harness
  controls delays, drops, duplicates, reordering, partitions, crashes and
  restarts. TcpTransport uses nonblocking POSIX sockets, epoll, partial
  reads and writes, and reconnect backoff.
- **raft/** consumes explicit inputs and returns effects. It never opens
  files or sockets, starts threads or reads a clock. Inject randomized
  election timeouts and logical ticks so a test can replay an execution.
- **server/** drives the core and executes its effects. The simulator
  substitutes a test driver. Both must finish required persistence before
  releasing dependent messages. The real server handles RESP2 fragments,
  pipelining, routing and leader hints.
- **storage/** owns durable term and vote, log records and snapshots.
  **kv/** applies committed entries in order to the map and session table.
- **tools/** will contain the launcher, fault harness, history checker and
  benchmark client. **tests/** holds GoogleTest cases and integration tests.

## Election availability

**PreVote (Phase 1).** On timeout, probe for a majority willing to vote in
the next term before advancing the actual term. A probe never changes a
receiver's term or vote. Leaders and followers with recent leader contact
decline probes. Count distinct grants for the active attempt only. This
keeps an isolated follower from accumulating terms and disrupting a healthy
leader on rejoin. The real election still requires a separate majority.

**CheckQuorum (Phase 1).** Give a new leader one election timeout to
establish contact. Then require acknowledgements from a majority including
itself within a rolling election timeout or step down. Track when the
acknowledged heartbeat was sent so delayed duplicates cannot renew contact.
This check limits how long a stranded leader stays in office. It cannot
replace the fresh confirmation required by ReadIndex.

## Raft safety properties

These obligations apply independently to each shard. Section and figure
numbers refer to Ongaro and Ousterhout, *In Search of an Understandable
Consensus Algorithm*, Figure 3 and Sections 5.2 through 5.4.

1. **Election Safety.** At most one leader wins a given term. Two majorities
   must share a voter. Persist the term and vote before granting a vote,
   including a candidate's self-vote, so a crash cannot let that voter
   choose two candidates in the same term. Step down on a higher term.
2. **Leader Append-Only.** While leading, a node only appends to its log.
   A former leader may repair an uncommitted suffix as a follower.
   Compaction preserves the logical prefix in a snapshot.
3. **Log Matching.** Equal index and term imply identical commands and
   identical preceding entries. Check the previous index and term even on
   empty AppendEntries. Delete a suffix only at an actual conflict with an
   incoming entry. A delayed shorter message cannot erase a matching suffix.
4. **Leader Completeness.** Every later leader contains every committed
   entry, possibly represented by a snapshot. Voters compare last log term
   first, then index. A leader advances commitment by counting a majority
   only for an entry from its current term. This also commits the preceding
   prefix. Counting an older entry alone is unsafe (Figure 8).
5. **State Machine Safety.** Once any replica applies a command at an index,
   no replica can apply a different command there. Apply only the committed
   prefix in index order. Restore the snapshot boundary before replay so
   entries already reflected in the snapshot are never applied again.

## Why replica counting needs a current-term entry

The [Figure 8 test](../tests/replication_test.cpp) uses five voters, numbered
S1 through S5 here. See [Raft section 5.4.2](https://raft.github.io/raft.pdf).
We include distinct proposed commands to make an incorrect commit visible.

1. All nodes share index 1. S1 leads term 2. Only S1 and S2 hold the
   term-2 no-op at index 2 and alpha at index 3.
2. S5 wins term 3 with S3 and S4. Its own no-op and beta stay local.
3. S1 wins term 4 with S2 and S3. S2 gets the new term-4 no-op at
   index 4. S3 receives only the term-2 entries. Three nodes hold alpha,
   but only two have index 4. Counting the three copies would let S1
   apply alpha prematurely.
4. S5 can win term 5 with S3 and S4 because its tail term 3 beats term 2.
   Its branch replaces both term-2 entries and commits beta at index 3.
   The mutation exposes two different commands applied at the same index.
5. In the safe alternative S3 first acknowledges index 4 in term 4.
   That majority indirectly commits alpha and prevents S5's older log winning.

The harness restarts the processes between directed campaigns to discard
recent leader contact. It preserves logs, votes and applied entries and
selectively delivers real outbox messages. In the randomized test it checks
each node transition before sending its output. The network hook checks
that network-only events never advance log lengths or commit indexes.
Unchanged pairs retain their previous checks. The checker counts physical
copies independently of leader acknowledgements and saves every elected
leader's log to test completeness even after a later step-down.

## Phase 3 durability contract

[Replica](../storage/replica.cpp) is a synchronous adapter around the pure
Raft core. Run a single transition, persist the resulting changes, then
publish the outbox. Until that completes, the driver blocks all later
input and application. A failed transition requires destruction and
recovery. Even a transition with no outbound messages passes the barrier.

| Effect | Required durability before releasing it | Reason |
| --- | --- | --- |
| PreVote probe or grant | No vote is cast. A pure probe changes no hard state. | Speculation cannot consume a vote. |
| Real RequestVote after PreVote | New term and self-vote together | A candidate must remember its own vote on reboot. |
| Vote reply | Any new term and the granted vote, including a vote in the same term | A second candidate cannot obtain that vote after a crash. |
| Higher term on any real message or reply | New term and cleared or replaced vote before the next outward effect | Prevent rollback even when the response is negative or absent. |
| AppendEntries success | Term, vote and any replacement suffix in one synced record | An acknowledged copy must survive and the discarded suffix must stay discarded. |
| Leader replication, including election no-op | Local entry before sending and before processing the next acknowledgement | The synchronous driver ensures that any local copy counted as one vote for commitment is durable. |
| Application | Finish the storage barrier before draining committed entries | A failed write must never escape as an applied change. |

### File format and repair

[WAL](../storage/wal.cpp) stores a sequence of little-endian records. The
header contains a 32-bit body length, its bitwise complement and CRC32 of the
body. The body contains the term (64 bits), votedFor plus one (32 bits, zero
means no vote), and retained log length including the sentinel (64 bits).
An optional entry adds its term (64 bits) and the remaining raw command
bytes. One core transition can replace a suffix and append at most one entry.
The old bytes stay in the file. A complete replacement record atomically
changes the logical suffix on replay.

Recovery scans from the beginning. Discard a partial final header or body,
or a final body with bad CRC, truncate to the last valid offset and sync
before reuse. Reject bad length complements, invalid transitions or an
interior checksum failure. Never scan forward looking for another record.
A full last record surviving an interrupted fsync is valid and is synced
again on open. The POSIX adapter opens one WAL in an existing directory.
It syncs both the file and parent directory before use, including first
creation. No Phase 3 path renames a file. Any future rename must also
sync its destination directory before relying on it.

A complete final record with a bad CRC is discarded as a torn tail.
This favors recovery after interrupted appends. If storage silently
corrupts a previously synced last record, that policy can lose a vote
or acknowledged entry. Such corruption is outside our failure model.
Interior checksum failure stops recovery.

An fsync error is fatal. The driver blocks all new inputs and publication.
Destroy the replica and close the failed handle without retrying fsync.
After storage health is restored, open a fresh handle and validate the WAL
before rejoining. Retrying a failed sync cannot establish that previously
failed dirty pages were written. The fault-file test models loss of the
failed write and checks that no second sync reaches the failed handle.

### Crash and restart

Without a snapshot only term, vote and log survive. With a snapshot
the new follower restores the map and sessions at its boundary. Commit,
delivery and apply start at that index (zero without a snapshot). Election
and replication tracking start empty. An up-to-date heartbeat or new commitment drives
replay. Commit monotonicity is per process lifetime. The checker separately
retains the longest observed applied sequence across lifetimes and verifies
replay against it. The driver cannot access that test history.

The injected file separates staged bytes from the fsynced prefix. At
each write and sync boundary the test recovers a separate crash image
with unsynced bytes dropped. Selected live transitions also stop at those
boundaries and retain a seeded prefix of an incomplete append, from zero
through the entire record. Directed tests enumerate all byte cuts of
sample records and interrupt tail repair and directory sync. The simulated
network can retain packets sent before the crash. Tests check term and
vote history, committed physical majorities, leader histories, log
matching and applied prefixes. They do not simulate arbitrary sector
reordering, permanent media failure or lying storage controllers.

## Request and recovery paths

**Routing.** Every node uses the same static map of 16,384 slots. Compute
CRC16/XMODEM modulo 16,384 over the key bytes. If the first opening brace
has a following closing brace with nonempty contents, hash those contents
instead. Route wrapped commands by the inner key. Return
`-MOVED slot host:port` for another shard, a leader hint when available
on a follower, and a retryable error when the leader is unknown. Reject
multi-key requests spanning shards before proposing any change. A cluster
map command will expose slot ownership.

**Writes.** The leader proposes SET, DEL or INCR. Persist changed term and
vote before sending dependent RPCs or replies. Persist log changes before
acknowledging replication or counting the local copy toward a quorum.
After commitment, apply the command locally and return its result. A
follower cannot acknowledge a client write independently.

**Reads.** Before serving GET or EXISTS, the leader must have committed an
entry in its term (a no-op suffices). For ReadIndex, capture the commit
index, confirm leadership with a fresh heartbeat round tied to this request
and term, then wait until local application reaches that index. Abort on
leadership loss. A delayed acknowledgement from an earlier round cannot
authorize this read. PING checks connectivity only.

**Retries.** Plain commands have at-least-once semantics on retry. If an
INCR reply disappears, repeating it can increment the counter twice.
For duplicate suppression use a single wrapper for writes (Raft Section 8).

```text
RAFTKV.REQ clientId requestId cmd args...
RAFTKV.REQ alice 42 INCR visits
```

Wrapping a non-write such as GET, EXISTS or PING returns
`-ERR RAFTKV.REQ requires a write command` before proposal.

Allow one outstanding wrapped write per client
per shard. Use a unique stable client ID, increasing request IDs and the
same command and arguments on retry. Wait for a definitive result before
advancing. Each shard replicates its own session table as part of the KV
state machine. At apply time, compare the ID to the client's last ID.

- Newer or first request — execute once and atomically record the ID,
  command and result with the state change, including deterministic errors.
- Same ID and command — return the saved result. Reject reuse with different
  arguments.
- Older ID — reject as stale without changing the map.

If request 42 returned 7 internally and its reply was lost, the next leader
must return 7 on retry even if another client has since incremented visits.
Duplicate proposals can occupy multiple log positions. Only one changes
the value. The guarantee covers effects, not delivery of replies.

**Phase 4 regression test.** Start visits at 6. Commit Alice's wrapped
INCR (ID 42), then another client's INCR, then Alice's duplicate in a
second log slot. Applying that duplicate must return the saved result 7
for ID 42 and leave visits at 8. Assert both replies and the final value.
The one-outstanding-request rule lets the client advance only after it
has received its reply. Late stale IDs after advancement never execute.

**Recovery and compaction.** Store hard state and log updates in durable
records. Restore the latest complete snapshot, validate the WAL and replay
only confirmed committed entries beyond the snapshot. A valid log record
alone does not establish commitment. Snapshot the map and session table
at the same applied index, including that index and its term. Write and
fsync a temporary snapshot, atomically rename it and fsync its directory
before reclaiming covered log records. InstallSnapshot transfers this same
state to a follower that has fallen behind the retained log.

## Phase 4 client verification

**Encoding and apply.** Commands start with version byte 1 and use a
four-byte unsigned big-endian size before each argument. The empty byte
string belongs only to a Raft no-op. The decoder checks length and
arity before reading arguments. The internal reply tags are + for
status, : for integer, $ for present bytes, _ for absence and - for an
error. These are in-process results. The server maps these tags to RESP2 frames.
A single ordered apply transition updates the key and session together.
INCR parses signed decimal int64 with full consumption and checks overflow
before addition. Both error results are cacheable. Reboot rebuilds values
and sessions from confirmed log entries. A ticket binds a write reply to
an index and term. The service drops outstanding tickets on crash.

**ReadIndex.** Reject a follower with a leader hint when known. Until
the leader has committed in its term, return -TRYAGAIN. Capture the
commit index and issue an empty AppendEntries probe with an exclusive
round ID, even for requests sharing one logical tick. It references the
original zero sentinel and advertises no commit advance. This tagged
probe proves leadership contact only, even after compaction. Distinct successful responses
in this term count only for their own round. Once a majority including
the leader confirms, serve only after local apply reaches the captured
index. Clear rounds on leadership loss or cancellation. A lost probe
may cause a timeout. Clients can retry. No read is appended. Leader
leases would require bounded clock drift and a safe lease duration
relative to election timeouts. This protocol assumes neither.

**History model.** Each key starts absent. Clients use valid GET, SET,
DEL and INCR operations and obey the single-outstanding rule. A history
records invocation and observed completion in a single ordered sequence
of client events. Missing replies have no completion time. Search
partitions operations by key and tries unused operations invoked no later
than the earliest remaining response. Each trial runs an independent
sequential model and checks any observed reply. The search caches visited
states. Unknown operations may take effect at any later point or be
omitted. Wrapped retries are one logical effect bounded by the first
invocation and earliest known response. Plain retries remain separate.
The checker assumes correct session use. Invalid wrappers, stale IDs and
reused IDs are covered by service and machine tests. It does not verify
cross-key transactions. Worst-case search is exponential.

**Measurements.** Operations count invocation attempts including retries.
UNKNOWN counts attempts without an observed result. A dedup hit counts
only a retry whose observed response came from the cached-result branch.
ReadIndex counts completed GETs. Leader changes count changes of leader
identity after initial election. Every client seed loses a wrapped reply,
retries after leader failure, and runs overlapping requests during network
faults. Each recovery uses a real WAL. The separate fault-file suite
models power loss. Every vote publication is checked against a crash image
at the exact callback boundary in that simulation, before returning to
the network driver.

## Phase 5 snapshots

**Boundary.** The service serializes exactly the last applied index.
The node also rejects compaction beyond its delivered entries. A committed
batch can still be waiting for application. Counting it as applied would
skip commands on reboot. KV01 stores the included index and term, counted
key/value pairs and counted client sessions. Each session includes the
last ID, encoded inner command and saved reply, including errors. Both
tables use sorted binary names. Integers and lengths are little-endian
64-bit fields and a 32-bit CRC covers the portable image.

**Publication.** There is a single writer per replica. CK01 wraps the
portable image with local term, vote, boundary and retained suffix, with
a separate CRC. This makes the checkpoint sufficient to restart even
during WAL replacement. Local votes never travel in InstallSnapshot.

1. Write the sibling temporary file, fsync its contents, rename it over
   the checkpoint and fsync the parent directory.
2. Only now replace the WAL using the same four steps. Its checksummed
   WAL5 header identifies the included index. The initial generation has
   no header. Suffix lengths in subsequent records are relative to the
   new sentinel. Never append to the renamed-away file descriptor.
3. On open discard temporary files. Atomic replacement selects the newest
   published checkpoint that survived. If its generation exceeds the WAL
   generation, sync the directory again and finish WAL replacement before
   accepting input. An equal generation replays only subsequent deltas.
   Reject a newer WAL with a missing checkpoint or an invalid published
   image. Falling back after reclamation could silently lose committed
   writes. The failure model excludes corruption of synced data.

**Replication.** Raft section 7 permits replacing the prefix with its
last index and term. Absolute indexes stay unchanged. Entry zero in the
retained vector now holds the boundary term. A regular AppendEntries
below it is rejected with the follower's boundary as a retry hint. This
prevents a lost success reply from stranding a peer after compaction.
Only a successful probe can advance the confirmed match index. A leader whose next index falls at or below its
own boundary sends a whole snapshot. A follower acknowledges a duplicate
or older committed prefix without replacing anything. A newer install
keeps a suffix only on an exact index and term match, replaces both maps
and resets delivery to the boundary. A durable success advances match
and next monotonically. A delayed reply cannot roll progress back.

**Evidence.** The oracle expands compacted prefixes from its independently
certified history for cross-node comparisons. It checks the restored
machine against replay of that prefix. No replica reads the oracle.
The histories pause an old leader's timer, commit on a majority and
deliver pre-read replies late. They also pause application, force lag,
interrupt creation or installation, and redeliver an old snapshot after
a later commit. Counts of snapshots and installations cover completed
operations. Send attempts include packets lost to a partition. The
interruption count covers simulated process crashes. Only the injected
file models power cuts, including both possible rename outcomes.

Peak concurrency counts active attempts through reply or timeout.
Timed-out attempts retain no response timestamp. Retrying a wrapped write
can resolve its logical outcome. A new plain INCR cannot settle an earlier
timed-out INCR. SeededClients deliberately leaves one such write per
history. HighContention wraps the ambiguous write and checks that every
logical write has a definitive reply. Post-snapshot hits require the
retry to hit dedup and the same request to be present in a restored copy
of the serving node's checkpoint.

## Simplifications and verification

- Static groups of three or five voters, one process per replica. Two
  three-voter shards require six local processes. They share a host failure
  domain. A single node is only a future benchmark baseline.
- Keep the full dataset and latest result per client in memory. No session
  expiry means memory grows with distinct client IDs. Compaction bounds
  retained history, not dataset or session growth.
- Use a single ordered input stream per replica. Synchronous persistence
  can delay heartbeats. Measure that cost before optimizing it.
- Seeded simulation checks cross-node invariants. Live tests check external
  behavior through process crashes, peer faults and disk recovery. Real TCP
  schedules depend on OS timing. Only simulated traces replay byte-for-byte.

## Phase 6 networking

**Process ownership.** One replica takes a nonblocking exclusive flock on
its data directory before opening its WAL. The launcher uses distinct
directories and ports. Bind addresses are fixed at 127.0.0.1. Use only
trusted local peers. Cluster and node IDs detect misconfiguration. They
are plaintext assertions that another local process could forge. There is
no authentication, encryption or Byzantine fault tolerance.

**Peer lifecycle.** The lower ID initiates a full-duplex stream to the
higher ID. Every frame starts with RK01 and a four-byte little-endian
payload length from 1 through 8 MiB. Each side checks the cluster string,
source and destination IDs before accepting messages. The accepting side
requires a smaller configured member. The dialer requires exactly its
configured target. A second active connection for a peer is rejected.
An H payload carries one-byte source and destination IDs followed by the
cluster name. An M payload carries a one-byte RPC kind, seven little-endian
64-bit counters, two flags, optional entry term and command, then the
snapshot field. Variable byte strings use 64-bit little-endian lengths.

Readiness does not guarantee a whole frame. The receiver waits for all
declared bytes and the sender keeps the unwritten suffix. At most two
maximum-sized framed messages (16 MiB plus 16 bytes) may be pending per
peer. If a new RPC cannot fit, drop that new RPC. Messages while disconnected
are also dropped. Never evict a partial frame. Raft retries replication and
clients may have to retry a timed-out read. EOF, socket errors, 100 ticks
without a completed handshake or 300 ticks without a complete peer message
trigger disconnect. Dial backoff doubles from 2 to 100 ticks with an
additional uniform jitter of zero through the current backoff. The peer
listener caps active plus half-open sockets at 32.

**Client limits.** One flat array of 1–8 bulk strings, at most 64 KiB per
bulk. No nesting, inline commands, null request fields or SET options.
Each client has a 256 KiB input budget including queued wire lengths,
256 queued calls and a separate output buffer. Stop filling output at
128 KiB plus at most one reply. At most 256 clients can connect.
Malformed or truncated requests produce an error before closing when
the stream remains writable. PING can finish while a preceding write is
pending. Only the head reply retires. State-dependent calls from one
connection execute in order. Independent connections can overlap. A pending
ticket times out after 300 logical ticks and can still have an effect.
TRYAGAIN includes a leader hint, which can be stale. GET and EXISTS use
ReadIndex. No follower reads are enabled.

**Timing and persistence.** The server samples a monotonic clock and
supplies logical 10 ms ticks. Heartbeats are due every three ticks and
elections use 30–55 ticks. A blocking fsync or checkpoint delays the loop
and may cause several ticks to be processed together. No leases depend
on this clock. All incoming Raft traffic goes through Replica. Its finish
method persists before calling the TCP publisher. No callback can process
an acknowledgement while the local append is syncing. Storage failures
exit the process. Logs identify node, term, role, transitions, scheduled
heartbeat publication times and WAL sync durations in microseconds.

The latency experiment injects a stall immediately before the actual WAL
fsync on the elected leader via RAFTKV_DELAY_FILE. RAFTKV_SYNC_DELAY_MS
sets a fixed stall for the vote ordering test. Both default to disabled.
The reported sync time includes the injected delay. Heartbeat gaps use
consecutive scheduled replication timestamps across the group, including
a new leader after failover. They measure publication, not network receipt.
This experiment does not measure throughput.

**Compaction.** The server checks for 32 applied entries after a transition.
It defers compaction when the image plus framing allowance exceeds the
8 MiB cap. This avoids creating a checkpoint a lagging peer cannot receive.
Such a workload can grow the WAL and consume additional memory. Whole
snapshot transfer and synchronous fsync limit the scale of this version.
