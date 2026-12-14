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
The entries in this test are actual election no-ops, distinguished by term.

1. All nodes share index 1. S1 leads term 2 and replicates index 2 only to
   S2. Two copies cannot commit it.
2. S5 wins term 3 with S3 and S4. Its conflicting index 2 stays local.
3. S1 wins term 4 with S2 and S3. S2 also gets S1's new term-4 no-op at
   index 3. S3 receives only index 2. S1 now knows of three copies of the
   term-2 entry and only two of its term-4 entry.
4. If S1 fails here, S5 can win term 5 with S3 and S4. S3 votes for S5
   because its last term 3 beats S3's last term 2. S5 overwrites S3's index 2.
   Returning success for that index in step 3 would have been unsafe.
5. In the other branch S3 first acknowledges index 3 in term 4. That
   current-term majority commits both indexes. Any new election needs a
   voter from that majority. S5's term-3 tail is now too old to win.

The harness restarts the processes between directed campaigns to discard
recent leader contact. It preserves logs, votes and applied entries and
selectively delivers real outbox messages. In the randomized test it checks
each node transition before sending its output. The network hook checks
that network-only events never advance log lengths or commit indexes.
Unchanged pairs retain their previous checks. The checker counts physical
copies independently of leader acknowledgements and saves every elected
leader's log to test completeness even after a later step-down.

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

## Simplifications and verification

- Static groups of three or five voters, one process per replica. Two
  three-voter shards require six local processes. They share a host failure
  domain. A single node is only a future benchmark baseline.
- Keep the full dataset and latest result per client in memory. No session
  expiry means memory grows with distinct client IDs. Compaction bounds
  retained history, not dataset or session growth.
- Use a single ordered input stream per replica. Synchronous persistence
  can delay heartbeats. Measure that cost before optimizing it.
- Start with seeded elections and conflicting logs. Add crash and torn-write
  injection when persistence exists, then check concurrent histories,
  snapshot recovery, real process failover and slot routing. Until durable
  storage exists, simulation cannot establish crash-recovery safety.
