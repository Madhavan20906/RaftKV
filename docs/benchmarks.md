# Benchmarks

Every number here comes from `scripts/bench.sh` (raw JSON lines in `bench-results/`). Nothing is estimated.

## Setup

- **Machine:** one cloud VM, Intel Xeon @ 2.30 GHz, 4 vCPU, 15 GB RAM, Linux, local virtual disk. All nodes **and** the load generator ran on this one machine, so they compete for the same 4 cores and the same disk.
- **Cluster:** separate `raftkv-server` processes talking gRPC over localhost, each with its own data directory, **fsync on** (except the one row marked unsafe).
- **Raft settings (defaults):** tick 10 ms, heartbeat every 5 ticks (50 ms), election timeout random in 300–600 ms, PreVote and CheckQuorum on, up to 64 AppendEntries in flight per follower, up to 1024 proposals per fsync, snapshot every 10,000 entries.
- **Load:** `raftkv-bench`, 64 concurrent closed-loop clients, 128-byte values, 100,000 keys chosen uniformly, 5 s warm-up then 30 s measured. Writes are `Put`. Reads are linearizable `Get`. Each throughput row is the median of 3 runs; the min..max column shows the spread.
- **Date:** 2026-12-11.

Because everything shares one small machine, read these as **relative** results (what batching buys, what a 5th node costs), not as the capacity of a real deployment.

## Throughput and latency

| Setup | ops/s (median) | ops/s (min..max) | p50 ms | p99 ms | p99.9 ms | errors | runs |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 nodes, writes | 14,687 | 14,655..15,020 | 3.14 | 17.6 | 132.5 | 0 | 3 |
| 5 nodes, writes | 12,209 | 12,165..12,481 | 3.79 | 27.6 | 129.6 | 0 | 3 |
| 3 nodes, writes, no batching | 6,693 | 6,609..6,964 | 8.55 | 18.4 | 124.0 | 0 | 3 |
| 3 nodes, writes, no pipelining | 16,434 | 15,638..17,038 | 2.76 | 14.9 | 126.2 | 0 | 3 |
| 3 nodes, writes, no batching or pipelining | 2,418 | 2,362..2,575 | 24.84 | 47.3 | 76.2 | 0 | 3 |
| 3 nodes, writes, fsync off (unsafe) | 19,840 | 17,782..21,427 | 2.11 | 11.8 | 136.2 | 0 | 3 |
| 3 nodes, 90% reads, ReadIndex | 25,499 | 24,766..26,874 | 2.25 | 6.2 | 17.9 | 0 | 3 |
| 3 nodes, 90% reads, lease reads | 32,286 | 31,131..32,370 | 1.72 | 5.8 | 15.8 | 0 | 3 |
| 5 nodes, 90% reads, ReadIndex | 19,658 | 19,521..20,619 | 2.94 | 7.9 | 23.9 | 0 | 3 |

What this shows:

- **Batching + pipelining vs neither: 6.1×** (14,687 vs 2,418 ops/s), and p50 drops from 24.8 ms to 3.1 ms.
- **Batching alone does almost all of it here.** Turning batching off costs 2.2×. Turning pipelining off made no difference within noise (it was even slightly faster in this set of runs). On localhost the round trip between nodes is microseconds and fsync dominates, so there is nothing for pipelining to hide. The next section adds network delay, and there pipelining matters.
- **5 nodes vs 3:** 17% lower write throughput and a higher p99 (27.6 vs 17.6 ms). The leader sends twice as many messages, and on this machine the extra two processes also take CPU and disk from the others.
- **fsync** costs about 26% of write throughput here (19,840 without vs 14,687 with). Running without it is unsafe; the simulator shows acknowledged writes being lost.
- **Reads:** ReadIndex reads are not written to the log, so a 90%-read mix runs at 25,499 ops/s on 3 nodes. Lease reads skip the heartbeat round and reach 32,286 ops/s (+27%), at the cost of assuming bounded clock drift.
- **The p99.9 tail** (~125–135 ms in every write setup) comes from snapshots. With 100,000 keys the store snapshot is about 13 MB, taken every 10,000 entries, and serializing it and rewriting the WAL happens on the node's loop. Making snapshots asynchronous is the obvious next fix.

## With network delay between nodes

Same 3-node write benchmark, but each node holds every incoming Raft message for 2 ms before processing it (`--bench-net-delay=2ms`), so a round trip between nodes takes about 4 ms, roughly like machines in different zones of a cloud region. Client traffic is not delayed. Median of 2 runs, 20 s each.

| Setup | ops/s (median) | ops/s (min..max) | p50 ms | p99 ms | p99.9 ms | errors | runs |
|---|---:|---:|---:|---:|---:|---:|---:|
| batching + pipelining | 8,678 | 8,632..8,724 | 6.61 | 22.3 | 96.7 | 0 | 2 |
| batching only (no pipelining) | 5,994 | 5,922..6,067 | 10.46 | 17.6 | 88.6 | 0 | 2 |
| pipelining only (no batching) | 7,242 | 7,215..7,269 | 8.13 | 19.5 | 93.4 | 0 | 2 |
| neither | 208 | 207..209 | 307.67 | 324.6 | 327.9 | 0 | 2 |

- **Batching + pipelining vs neither: 42×** (8,678 vs 208 ops/s). Without either, the leader replicates one entry per round trip (~4.8 ms including fsync), which caps it near 200 ops/s no matter how many clients wait.
- **Pipelining adds 1.45× on top of batching** once there is real latency to hide (8,678 vs 5,994).

## Leader failover

The leader is killed with `kill -9`; the benchmark measures, from the kill, (a) when a surviving node first reports a new leader and (b) when a client's write first succeeds. 20 kills per cluster size; the killed node is restarted and given time to catch up between kills.

| Cluster | kills | new leader p50 / p99 / max (ms) | first successful write p50 / p99 / max (ms) |
|---|---:|---:|---:|
| 3 nodes | 20 | 424 / 580 / 580 | 524 / 726 / 926 |
| 5 nodes | 20 | 375 / 568 / 665 | 525 / 726 / 726 |

The election timeout is 300–600 ms, so a new leader typically appears 375–425 ms after the crash. The write numbers are lumpy (524, 726, 926) because the client retries with exponential backoff, so the first success lands on a retry boundary. A shorter election timeout would fail over faster at the cost of more spurious elections under load.

## Not measured

- No comparison with etcd.
- No multi-machine runs.
- No sharding (not built).

## Reproduce

```sh
make build
./scripts/bench.sh                   # all of the above, about 35 minutes
REPEAT=1 DURATION=10s ./scripts/bench.sh   # quick look
```
