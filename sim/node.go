package sim

import (
	"math/rand"
	"slices"

	"github.com/Madhavan20906/RaftKV/kv"
	"github.com/Madhavan20906/RaftKV/raft"
)

type writeWaiter struct {
	term   uint64
	client int
	opID   int
}

type readWaiter struct {
	client int
	opID   int
	key    string
	index  uint64
}

// node is one simulated server: a Raft core, its disk, and the KV store.
// Everything in it except the disk is lost on a crash.
type node struct {
	s   *sim
	idx int
	id  raft.NodeID

	up         bool
	restartAt  int64
	tickPeriod int64
	nextTick   int64

	disk    disk
	core    *raft.Core
	store   *kv.Store
	applied uint64

	writes     map[uint64]writeWaiter // log index -> waiter
	reads      map[uint64]readWaiter  // read request id -> waiter
	readyReads []readWaiter
	reqSeq     uint64
	wasLeader  bool
}

func (n *node) config() raft.Config {
	peers := make([]raft.NodeID, n.s.opts.Nodes)
	for i := range peers {
		peers[i] = raft.NodeID(i + 1)
	}
	o := n.s.opts
	return raft.Config{
		ID:                   n.id,
		Peers:                peers,
		ElectionTick:         10,
		HeartbeatTick:        1,
		MaxInflight:          o.MaxInflight,
		MaxEntriesPerMsg:     o.MaxEntries,
		PreVote:              o.PreVote,
		CheckQuorum:          o.CheckQuorum,
		LeaseRead:            o.LeaseRead,
		Rand:                 rand.New(rand.NewSource(n.s.rng.Int63())),
		UnsafeCommitOldTerms: o.UnsafeCommitOldTerms,
	}
}

// start boots (or reboots) the node from whatever is durable on its disk.
func (n *node) start() {
	d := n.disk.durable.clone()
	n.disk.cur = d.clone()
	n.core = raft.NewCore(n.config(), d.hs, d.snap, d.ents)
	n.store = kv.NewStore()
	n.applied = 0
	if d.snap != nil {
		if err := n.store.Restore(d.snap.Data); err != nil {
			n.s.fail("node %d: bad snapshot on disk: %v", n.id, err)
		}
		n.applied = d.snap.Index
	}
	n.writes = map[uint64]writeWaiter{}
	n.reads = map[uint64]readWaiter{}
	n.readyReads = nil
	n.wasLeader = false
	n.up = true
	n.restartAt = 0
	n.nextTick = n.s.now + n.tickPeriod
}

func (n *node) crash() {
	n.up = false
	n.s.crashCount++
	n.disk.crash()
	n.core = nil
	n.store = nil
	n.writes, n.reads, n.readyReads = nil, nil, nil
}

// process drains the core's Ready in the order the package raft requires:
// persist, sync, send, apply.
func (n *node) process() {
	for n.up && n.core.HasReady() {
		rd := n.core.Ready()
		if rd.HardState != nil {
			n.disk.setHardState(*rd.HardState)
		}
		if rd.Snapshot != nil {
			n.disk.installSnapshot(rd.Snapshot)
		}
		n.disk.append(rd.Entries)
		if rd.MustSync {
			if !n.s.opts.UnsafeNoSync {
				n.disk.sync()
			} else if n.s.rng.Float64() < 0.1 {
				n.disk.sync() // background writeback, eventually
			}
		}
		for _, m := range rd.Messages {
			n.s.sendRaft(m)
		}
		if rd.SoftState != nil {
			n.onSoftState(*rd.SoftState)
		}
		if rd.Snapshot != nil {
			if err := n.store.Restore(rd.Snapshot.Data); err != nil {
				n.s.fail("node %d: bad snapshot: %v", n.id, err)
			}
			n.applied = rd.Snapshot.Index
			for _, idx := range sortedKeys(n.writes) {
				if idx <= n.applied {
					n.s.respond(n.writes[idx].client, clientResp{opID: n.writes[idx].opID, notLeader: true})
					delete(n.writes, idx)
				}
			}
		}
		for _, e := range rd.Committed {
			n.apply(e)
		}
		for _, rs := range rd.ReadStates {
			if w, ok := n.reads[rs.RequestID]; ok {
				delete(n.reads, rs.RequestID)
				w.index = rs.Index
				n.readyReads = append(n.readyReads, w)
			}
		}
		n.serveReads()
		n.maybeSnapshot()
	}
}

func (n *node) onSoftState(ss raft.SoftState) {
	if ss.Role == raft.Leader {
		n.s.observeLeader(n.id, ss.Term)
		n.wasLeader = true
		return
	}
	if n.wasLeader {
		// Lost leadership: in-flight requests may or may not commit. Tell
		// clients to retry; the session table makes retries safe.
		n.wasLeader = false
		// Iterate in key order: map order is random and would make the
		// simulation non-deterministic.
		for _, idx := range sortedKeys(n.writes) {
			w := n.writes[idx]
			n.s.respond(w.client, clientResp{opID: w.opID, notLeader: true, hint: ss.Lead})
			delete(n.writes, idx)
		}
		for _, id := range sortedKeys(n.reads) {
			w := n.reads[id]
			n.s.respond(w.client, clientResp{opID: w.opID, notLeader: true, hint: ss.Lead})
			delete(n.reads, id)
		}
		for _, w := range n.readyReads {
			n.s.respond(w.client, clientResp{opID: w.opID, notLeader: true, hint: ss.Lead})
		}
		n.readyReads = nil
	}
}

func (n *node) apply(e raft.Entry) {
	if e.Index <= n.applied {
		return
	}
	if e.Index != n.applied+1 {
		n.s.fail("node %d: applying %d after %d", n.id, e.Index, n.applied)
		return
	}
	n.s.observeApply(n.id, e)
	n.applied = e.Index
	if len(e.Data) == 0 {
		return
	}
	cmd, err := kv.DecodeCommand(e.Data)
	if err != nil {
		n.s.fail("node %d: corrupt entry %d", n.id, e.Index)
		return
	}
	res := n.store.Apply(cmd)
	if w, ok := n.writes[e.Index]; ok {
		delete(n.writes, e.Index)
		if w.term == e.Term {
			n.s.respond(w.client, clientResp{opID: w.opID, ok: true, result: res})
		} else {
			n.s.respond(w.client, clientResp{opID: w.opID, notLeader: true})
		}
	}
}

func (n *node) serveReads() {
	kept := n.readyReads[:0]
	for _, w := range n.readyReads {
		if w.index > n.applied {
			kept = append(kept, w)
			continue
		}
		v, found := n.store.Get(w.key)
		n.s.respond(w.client, clientResp{opID: w.opID, ok: true, result: kv.Result{Value: v, Found: found}})
	}
	n.readyReads = kept
}

func (n *node) maybeSnapshot() {
	every := n.s.opts.SnapshotEvery
	if every == 0 {
		return
	}
	st := n.core.Status()
	if n.applied < st.SnapIndex+every {
		return
	}
	snap, err := n.core.Compact(n.applied, n.store.Snapshot())
	if err != nil {
		return
	}
	n.disk.compact(snap)
	n.disk.sync() // snapshot files are written with fsync + rename
}

func (n *node) handleClient(r clientReq) {
	if !n.core.IsLeader() {
		n.s.respond(r.client, clientResp{opID: r.opID, notLeader: true, hint: n.core.Lead()})
		return
	}
	if r.cmd.Op == kv.OpGet {
		n.reqSeq++
		if err := n.core.ReadIndex(n.reqSeq); err != nil {
			n.s.respond(r.client, clientResp{opID: r.opID, notLeader: true})
			return
		}
		n.reads[n.reqSeq] = readWaiter{client: r.client, opID: r.opID, key: r.cmd.Key}
		n.process()
		return
	}
	if res, dup := n.store.Duplicate(r.cmd.ClientID, r.cmd.Seq); dup {
		n.s.respond(r.client, clientResp{opID: r.opID, ok: true, result: res})
		return
	}
	idx, term, err := n.core.Propose(r.cmd.Encode())
	if err != nil {
		n.s.respond(r.client, clientResp{opID: r.opID, notLeader: true})
		return
	}
	n.writes[idx] = writeWaiter{term: term, client: r.client, opID: r.opID}
	n.process()
}

func sortedKeys[V any](m map[uint64]V) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
