# RaftKV

RaftKV is a C++17 project for learning how to build a replicated, sharded
in-memory key-value store. Start with [the design](docs/DESIGN.md).

**Phase 0** includes the repository layout, build, smoke test and CI workflow.
There is no node executable yet. The smoke test checks the C++ language mode
and exercises GoogleTest discovery through CTest. It makes no consensus claims.

## Build and test

Use Linux, CMake 3.24 or newer, a C++17 compiler and Make or Ninja.
The first configure needs HTTPS access to GitHub for GoogleTest v1.15.2.
CMake verifies the archive's SHA-256 digest.

```sh
cmake -B build && cmake --build build && ctest --test-dir build
```

## Planned limits

- Local, single-region deployment on trusted hosts. No TLS or authentication.
  Processes on one host share a failure domain.
- One replica per process, fixed groups and slots. No membership changes,
  online migration, cross-shard commands or distributed transactions.
- RESP2 subset only. No expiration. Plain commands have at-least-once retry
  semantics. Duplicate suppression requires `RAFTKV.REQ`, stable IDs and
  one outstanding wrapped write per client per shard. Session count can grow.
- The dataset and sessions must fit in memory. No eviction or session expiry.
- Linearizable operations require a reachable majority. No stale follower
  reads, lease reads or synchronized-clock assumptions.
- Crash recovery assumes durable storage honors fsync. No Byzantine faults,
  disk loss or corruption beyond a torn final WAL record.
