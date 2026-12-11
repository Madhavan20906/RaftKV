# Building RaftKV: what it took to trust a Raft implementation

RaftKV is a replicated key-value store: five processes on five ports, any two can die, and every acknowledged write survives. The interesting part was never the happy path. It was convincing myself that the system is *correct*, meaning linearizable, under the failures that real networks and disks produce. This post is about how the code is structured so that it can be tested, what the tests are, and the bugs they found.

## 1. Make the hard part pure

Raft's logic is subtle; its I/O is boring. So the Raft code (`raft/`) has no goroutines, no clocks, no sockets and no files. It is a state machine with five inputs:

```go
core.Tick()                 // time passes
core.Step(msg)              // a message arrived
core.Propose(cmds...)       // the leader should replicate these
core.ReadIndex(id)          // a linearizable read wants a safe index
core.Compact(index, snap)   // the application took a snapshot
```

and one output, `Ready()`: entries and hard state to persist, messages to send, committed entries to apply, reads that are now safe to serve. Whoever drives the core must handle a `Ready` in one order: **persist and fsync, then send, then apply.** That order is the whole durability story. A vote or an append ack is a promise, and a promise you can forget in a crash is not one.

Two drivers exist. `node/` drives the core with a real WAL, gRPC and a ticker. `sim/` drives the *same* core with a fake disk, a fake network and a virtual clock, all fed from one seeded random source. A seed fully determines a run, so any failure can be replayed exactly. (Getting there took one fix: the simulator iterated Go maps, whose order is random, when it failed client requests after a leadership change. A determinism test that runs each seed twice and compares a hash of every event caught it.)

## 2. The simulator

Each simulated run has 5 nodes (or 3) and 5 clients doing Get/Put/Append/CAS on 4 keys for 10 simulated seconds, with:

- 5% message loss, 2% duplication, random delays (which reorder messages), occasional very slow links;
- random partitions that heal;
- crashes that lose every write that was not fsynced, followed by restart from disk;
- a snapshot every 50 entries, so InstallSnapshot and compaction run constantly.

After every run three things are checked: at most one leader per term; every node applied the same entry at every index; and the client history, with real call and return times, is linearizable according to Porcupine. Operations whose outcome a client never learned are recorded as "may or may not have happened", which Porcupine supports.

30,000 seeds across three configurations ran with zero failures. That number only means something if the checker can fail, so I broke the system on purpose:

- **Skip fsync:** the simulator finds state machine safety violations in 14 of 200 seeds. A node acks an entry, crashes, forgets it, and a new leader is elected without it.
- **Commit old-term entries by counting replicas** (the Figure 8 bug from the Raft paper): the random simulator found it in **0** of 200 seeds. The scenario needs a very specific interleaving: a leader replicates an old entry to a majority, crashes before committing anything from its own term, and a node that never had the entry wins the next election. So I wrote that schedule as a scripted test (`raft/figure8_test.go`). With the unsafe rule, node 1 applies `[88]` at index 2 and node 5 later applies a different entry at the same index. With the real rule the test passes.

The honest lesson: randomized testing is very good at what it is good at, and some protocol bugs need a hand-written schedule.

## 3. Reads without the log

The simple way to make reads linearizable is to put them in the log. That costs an fsync per read. RaftKV uses **ReadIndex** instead: the leader notes its commit index, sends one heartbeat round, and if a majority answers it knows that nobody else could have been elected leader in the meantime; once it has applied up to the noted index it answers from memory. Reads that arrive while a round is in flight share the next round.

Leases go one step further and skip the round. The leader remembers, per follower, the tick of the last heartbeat that follower acknowledged. While a quorum's acknowledgements are younger than one election timeout minus a safety margin, no other leader can exist, because followers refuse to vote for anyone while they have heard from a leader within an election timeout. Two details matter: the lease is measured from when the heartbeat was *sent* (the follower echoes the send tick), and a node that just restarted refuses to vote for one election timeout, since it may have made that promise before it crashed. Leases still assume clocks drift by a bounded amount, so they are off by default.

## 4. The real cluster

The production path adds a CRC-checked WAL (torn tails are truncated on restart, a corrupt record stops replay), snapshots written with the usual tmp-fsync-rename-fsync-dir dance, and a WAL rewrite after each snapshot. A crash between "snapshot saved" and "WAL rewritten" used to leave log entries that conflicted with the snapshot; recovery now detects that and drops them. Any disk error stops the node; limping on with an uncertain log is how replicated systems lose data.

The chaos harness (`cmd/raftkv-chaos`) starts real processes and routes every directed Raft link through its own toxiproxy proxy, so it can cut exactly the links of a partition or add latency to a few of them. Its nemesis kills nodes with SIGKILL (often the leader), partitions the cluster at random, slows links down, and restarts a node with a tiny disk budget to check that it stops on `ENOSPC`. Eight clients hammer five keys, and Porcupine checks the history at the end.

Five 60-second runs on a five-node cluster: about 649,000 operations, zero violations. Turning exactly-once off (`--unsafe-no-dedup`) makes two of three runs fail, because a write retried after a leader crash is applied twice.

One planted bug was *not* caught: letting the leader answer reads without ReadIndex. Clients abandon a partitioned leader as soon as a write to it times out, so they almost never read from it after the other side has moved on. That is a gap in the nemesis, and it is noted in the README rather than hidden.

## 5. Making it fast

Two changes carry most of the throughput:

- **Group commit.** The node loop drains up to `--max-batch` pending proposals into one `Ready`, so one fsync covers many writes.
- **Pipelining.** The leader keeps up to `--max-inflight` AppendEntries in flight per follower instead of waiting for each ack.

On one 4-vCPU VM with three nodes and fsync on, the two together take writes from 2,418 to 14,687 ops/s (6.1×), but almost all of that is batching: with nodes on localhost the round trip is microseconds, so there is nothing for pipelining to hide. Adding 2 ms of delay to every Raft message changes the picture: without either optimization the leader is stuck at one entry per round trip, 208 ops/s; with both it does 8,678 ops/s (42×), and pipelining alone is worth 1.45× on top of batching. The full tables, including 3 vs 5 nodes, read paths and failover time, are in [benchmarks.md](benchmarks.md).

The remaining tail (p99.9 around 130 ms) comes from snapshots, which are serialized on the node's main loop.

## 6. What I would do next

- Sharding: a shard controller that is its own Raft group, and live migration of shards between groups, with the session table moving with the shard.
- Membership changes.
- Session expiry, so the dedup table does not grow forever.
- Snapshots taken off the hot path (copy-on-write or incremental), which is where the p99.9 tail comes from.
- A read-only nemesis that would catch stale reads.
