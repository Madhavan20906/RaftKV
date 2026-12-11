# RaftKV

A fault-tolerant key-value store in Go, replicated with Raft. Every node is its own process, nodes talk over gRPC, state lives in an fsynced write-ahead log with snapshots, and the whole thing is tested for linearizability with [Porcupine](https://github.com/anishathalye/porcupine), both in a deterministic simulator and against a real cluster under `kill -9`, network partitions and full disks.

The Raft implementation is written from scratch. It is not derived from the MIT 6.5840 lab skeleton or from etcd's code (etcd's design, a pure state machine driven through `Ready()`, was the model for the API shape).

## Status

| Area | State |
|---|---|
| Raft: elections, PreVote, CheckQuorum, log replication, Figure 8 commit rule | Done, tested |
| Persistence: CRC-checked WAL with fsync, snapshots, InstallSnapshot, log compaction | Done, tested (incl. crash between snapshot and WAL rewrite) |
| KV: Get / Put / Append / CAS, exactly-once writes via client sessions | Done, tested |
| Reads: ReadIndex (no log write), optional leader leases | Done, tested |
| Batching (group commit) and pipelined AppendEntries | Done, measured |
| gRPC multi-process cluster, CLI, Docker Compose, Prometheus, Grafana dashboard | Done, checked by hand |
| Deterministic simulator + Porcupine | Done: 30,000 seeds, 0 violations |
| Chaos runs on real processes (kill -9, toxiproxy partitions and latency, disk full) | Done: 5 runs, 0 violations |
| CI (vet, unit, race, sharded simulator runs, chaos, docker build) | Workflow written, **not yet run on GitHub** |
| Sharding (shard controller + live migration) | **Not built.** See [Limitations](#limitations) |
| Membership changes (adding/removing nodes) | Not built |

## Architecture

```mermaid
flowchart LR
    C[Client / CLI / bench] -- gRPC KV API --> S
    subgraph Node process
      S[server: KV service<br/>sessions, ReadIndex wait] --> N[node: run loop<br/>group commit, Ready handling]
      N --> R[raft.Core<br/>pure state machine]
      N --> W[(storage: WAL + snapshot<br/>fsync)]
      N --> T[transport: gRPC streams<br/>one sender per peer]
      S --> K[kv.Store<br/>map + session table]
    end
    T <-- Raft messages --> P1[peer] & P2[peer]
```

`raft.Core` does no I/O. It takes `Tick()`, `Step(msg)`, `Propose()`, `ReadIndex()` and hands back a `Ready` struct: entries to persist, messages to send, entries to apply, reads that are now safe. The node loop follows one rule, **persist and fsync, then send, then apply**, which is what makes a vote or an ack a durable promise. Because the core is deterministic, the same code runs in the simulator (virtual time, fake disk, fake network) and in production.

A write:

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Followers
    C->>L: Put(k, v, clientID, seq)
    L->>L: Propose (batched with other requests)
    L->>L: append to WAL, fsync (one fsync per batch)
    L->>F: AppendEntries (pipelined, up to 64 in flight)
    F->>F: append, fsync
    F-->>L: ack(match index)
    L->>L: commit when a majority matches AND entry is from current term
    L->>L: apply to kv.Store (dedup by clientID/seq)
    L-->>C: OK
```

A read (ReadIndex): the leader records its commit index, confirms it is still leader with one heartbeat round that a majority acknowledges, waits until it has applied up to that index, and answers from memory. Nothing is written to the log. With `--lease-read` the heartbeat round is skipped while a lease is held (see below).

## What goes beyond the 6.5840 labs

- **Pure core, etcd-style.** All of Raft is a deterministic function of its inputs; storage, network and time are injected. This is what makes seeded, replayable simulation possible.
- **PreVote and CheckQuorum.** A partitioned node that rejoins cannot bump the term and depose a healthy leader; a leader that loses its majority steps down on its own. Followers ignore vote requests while they still hear from a leader.
- **Leader leases done carefully.** Lease reads count the tick at which each follower acknowledged a heartbeat and require a quorum ack within `electionTimeout - margin` ticks. A restarted node will not vote for one election timeout, because it may have promised a lease before the crash.
- **Pipelining with flow control.** Per-follower progress has three states (probe, replicate, snapshot) and an inflight window; rejected appends carry a conflict hint (term + first index of that term) so the leader skips back a whole term at a time.
- **Group commit.** The node loop folds up to `--max-batch` queued proposals into one Ready, so one fsync covers many client writes.
- **Crash-safe compaction.** Snapshots are written tmp → fsync → rename → fsync dir; the WAL is then rewritten into a new generation. If a crash hits between the two, recovery detects WAL entries that conflict with the snapshot (`staleTail`) and drops them.
- **Fail-stop on disk errors.** Any write or fsync error (for example `ENOSPC`) stops the node instead of letting it run with a log it can't trust.
- **A scripted Figure 8 test** that reproduces the paper's scenario step by step and shows that committing an old-term entry by counting replicas loses a committed write (`raft/figure8_test.go`).

## Testing

| Layer | What it does | Result |
|---|---|---|
| `raft` unit tests | Elections, split votes, conflict hints, stale appends, ReadIndex quorum, PreVote, CheckQuorum, Figure 8 (safe rule passes, unsafe rule is caught) | 11 tests pass |
| `storage` | WAL replay, torn tails, CRC corruption, snapshots, generation rewrite, crash between snapshot and rewrite, ENOSPC | 8 tests pass |
| `server` | Real 3-node gRPC cluster in one process: failover, restart and catch-up, retried writes applied once | 3 tests pass, also under `-race` |
| `sim` | Deterministic simulator: 5 nodes (or 3), message drop 5%, duplication 2%, delay and reordering, slow links, random partitions, crash/restart that loses unsynced writes, snapshots every 50 entries, retrying clients. Every run is checked for election safety, state machine safety (same entry applied at every index on every node) and linearizability with Porcupine | **30,000 seeds, 0 failures** (10,000 each for: 5 nodes default; 3 nodes with lease reads; 5 nodes with no pipelining/batching/PreVote/CheckQuorum) |
| `cmd/raftkv-chaos` | Real processes. Every directed link goes through its own toxiproxy proxy. Nemesis: `kill -9` (often the leader), random two-way partitions, 30–100 ms latency with jitter, disk full (node restarted with a byte budget, must stop itself). 8 clients, 5 keys, Get/Put/Append/CAS, Porcupine at the end | **5 runs × 60 s on 5 nodes, 649,134 operations, 0 linearizability violations** |

**Do the checkers catch real bugs?** They have to, or "0 violations" means nothing. Checked so far:

- Simulator with fsync turned off (`UnsafeNoSync`): state machine safety violations in 14 of 200 seeds.
- Figure 8 with the unsafe commit rule (`UnsafeCommitOldTerms`): the scripted test catches it every time. The random simulator did **not** catch it in 200 seeds, which is why the scripted test exists.
- Chaos run with exactly-once turned off (`--unsafe-no-dedup`): Porcupine reported non-linearizable histories in 2 of 3 runs.
- One thing the tests did **not** catch: removing the post-restart vote quarantine for lease reads produced 0 failures in 2,000 simulator seeds. It is kept because the argument for it is sound, not because a test demands it.
- A first attempt at planting a stale-read bug (leader answers reads locally, no ReadIndex) was **not** caught by the chaos test, even with CheckQuorum off. Clients leave a partitioned leader as soon as one of their writes times out, so they rarely read from it after the new leader has committed something. A sharper read-only nemesis would be needed.

Replay any simulator failure exactly:

```sh
RAFTKV_FIRST_SEED=1234 RAFTKV_SEEDS=1 go test ./sim -run TestRandomized -v
RAFTKV_DEBUG_SEED=1234 go test ./sim -run TestDebugSeed -v
```

## Results

Measured on one 4-vCPU VM (Xeon @ 2.30 GHz), all nodes and the load generator on the same machine, fsync on, 64 clients, 128-byte values. Full tables, settings and caveats: [docs/benchmarks.md](docs/benchmarks.md).

| | Result |
|---|---|
| Writes, 3 nodes | 14,687 ops/s, p50 3.1 ms, p99 17.6 ms |
| Writes, 5 nodes | 12,209 ops/s, p50 3.8 ms, p99 27.6 ms |
| 90% reads, 3 nodes (ReadIndex / lease) | 25,499 / 32,286 ops/s |
| Batching + pipelining vs neither, localhost | 6.1× (14,687 vs 2,418 ops/s) |
| Batching + pipelining vs neither, 2 ms one-way delay between nodes | 42× (8,678 vs 208 ops/s) |
| Leader failover (kill -9), 5 nodes, 20 kills | new leader p50 375 ms; first successful write p50 525 ms, max 726 ms |
| Linearizability violations | 0 in 30,000 simulator runs and 5 chaos runs (649,134 ops) |

On localhost batching does nearly all of the work and pipelining adds nothing measurable; with network delay between nodes pipelining adds 1.45× on top of batching. Every write setup has a p99.9 of about 125–135 ms, caused by synchronous snapshots (see Limitations).

## Running it

Requirements: Go 1.24+, Docker (optional), `toxiproxy-server` for chaos runs (`go install github.com/Shopify/toxiproxy/v2/cmd/server@v2.9.0`, then rename the binary to `toxiproxy-server`).

```sh
make build            # bin/raftkv-server, raftkv-cli, raftkv-bench, raftkv-chaos
make test             # unit tests + 180 simulator seeds
make sim SEEDS=10000  # long simulator run
make race
```

Local 3-node cluster by hand:

```sh
C=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for i in 1 2 3; do ./bin/raftkv-server --id=$i --cluster=$C --data=/tmp/raftkv/n$i --metrics=127.0.0.1:910$i & done
export RAFTKV_SERVERS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
./bin/raftkv-cli put greeting hello
./bin/raftkv-cli append greeting ", world"
./bin/raftkv-cli cas greeting "hello, world" bye
./bin/raftkv-cli get greeting
./bin/raftkv-cli status
```

Docker Compose (5 nodes, Prometheus, Grafana):

```sh
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml run --rm cli put hello world
docker compose -f deploy/docker-compose.yml run --rm cli status
docker compose -f deploy/docker-compose.yml kill n1     # watch another node take over
# Grafana: http://localhost:3000, dashboard "RaftKV". Prometheus: http://localhost:9090
```

Benchmarks and chaos:

```sh
./scripts/bench.sh                                   # everything in docs/benchmarks.md
./bin/raftkv-bench --spawn 5 --duration 30s          # one throughput run
./bin/raftkv-bench --spawn 3 --mode failover --runs 20
./bin/raftkv-chaos --nodes 5 --duration 60s --runs 5 --viz /tmp/viz
```

Useful server flags: `--max-batch` (1 = no batching), `--max-inflight` (1 = no pipelining), `--lease-read`, `--prevote`, `--check-quorum`, `--snapshot-every`, `--election-ticks`, `--tick`. Fault and demo flags: `RAFTKV_FAULT_DISK_FULL_AFTER_BYTES`, `--unsafe-no-fsync`, `--unsafe-no-dedup`.

## Limitations

These are real and you should be ready to talk about them.

- **No sharding.** The plan's stretch goal (a shard controller that is its own Raft group, several replica groups, live shard migration) is not built. The store is one Raft group.
- **Static membership.** No joint consensus or single-server changes; the cluster is fixed at start.
- **Session table never shrinks.** Every client ID stays in the dedup table (and in snapshots) forever. Real systems expire sessions.
- **Snapshots are synchronous.** Serializing the store and rewriting the WAL happen on the node's loop, which shows up as the p99.9 tail in the benchmarks (about 13 MB snapshot every 10,000 entries in the write benchmark).
- **All reads go to the leader.** No follower reads.
- **Leases assume bounded clock drift**, like every lease scheme. They are off by default.
- **Benchmarks run on one VM.** All nodes and the load generator share 4 vCPUs and one disk, so the numbers show relative effects (batching, cluster size) better than absolute capacity.
- **No etcd comparison** was run.
- **CI has not run on GitHub yet**; it was written and its steps were run locally.

## Interview prep: where to look in the code

- **Why can't a leader commit entries from a previous term by counting replicas?** `Core.maybeCommit` in `raft/core.go` (the `t != r.term` check) and the step-by-step reproduction in `raft/figure8_test.go`.
- **What happens during a split vote, and how do randomized timeouts fix it?** `Core.resetTimers`, `Core.Tick`, `Core.campaign` in `raft/core.go`; test `TestSplitVoteResolves` in `raft/core_test.go`.
- **How do you serve linearizable reads without writing them to the log?** `Core.ReadIndex`, `addRead`, `advanceReads`, `leaseValid`, plus `handleHeartbeatResp` in `raft/core.go`; the wait-for-apply in `Server.linearizableRead` (`server/server.go`).
- **What breaks if persistent state isn't fsynced before replying?** `Node.handleReady` in `node/node.go` (persist → fsync → send → apply), `Disk.Save` in `storage/wal.go`, and the simulator's disk model in `sim/disk.go`, which loses unsynced writes on crash; turning off sync makes the simulator find violations.
- **How does client deduplication survive a leader change?** `kv.Store.Apply` and `Snapshot`/`Restore` in `kv/store.go` (the session table is part of the replicated state and of every snapshot); `client/client.go` retries with the same seq; `TestRetryIsExactlyOnce` in `server/cluster_test.go`.

## Layout

```
raft/        Raft core (pure), log, progress tracking, tests incl. Figure 8
kv/          commands, state machine with sessions, Porcupine model
storage/     WAL + snapshots
node/        run loop that drives raft.Core against storage and transport
transport/   gRPC streaming transport
server/      KV gRPC service, ReadIndex wait, apply loop
client/      client library with leader discovery and retries
sim/         deterministic simulator and randomized tests
metrics/     Prometheus metrics
cmd/         raftkv-server, raftkv-cli, raftkv-bench, raftkv-chaos
deploy/      Docker Compose, Prometheus, Grafana
docs/        benchmarks and write-up
```
