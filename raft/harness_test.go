package raft

import (
	"fmt"
	"math/rand"
	"testing"
)

// harness wires a few cores together with a fully scripted network: the
// test decides which messages are delivered. It is the unit-test
// counterpart of the randomized simulator in package sim.
type harness struct {
	t       *testing.T
	ids     []NodeID
	cores   map[NodeID]*Core
	applied map[NodeID]map[uint64]Entry
	// drop, when it returns true, discards a message.
	drop      func(m Message) bool
	violation string
}

func newHarness(t *testing.T, n int, tweak func(*Config)) *harness {
	h := &harness{t: t, cores: map[NodeID]*Core{}, applied: map[NodeID]map[uint64]Entry{}}
	for i := 1; i <= n; i++ {
		h.ids = append(h.ids, NodeID(i))
	}
	for _, id := range h.ids {
		cfg := Config{ID: id, Peers: h.ids, ElectionTick: 10, HeartbeatTick: 1, Rand: rand.New(rand.NewSource(int64(id)))}
		if tweak != nil {
			tweak(&cfg)
		}
		h.cores[id] = NewCore(cfg, HardState{}, nil, nil)
		h.applied[id] = map[uint64]Entry{}
	}
	return h
}

// isolate makes the harness drop every message to or from the given nodes.
func isolate(ids ...NodeID) func(Message) bool {
	set := map[NodeID]bool{}
	for _, id := range ids {
		set[id] = true
	}
	return func(m Message) bool { return set[m.From] || set[m.To] }
}

// settle delivers messages until the cluster is quiet. Applied entries are
// compared across nodes as they are applied.
func (h *harness) settle() {
	defer func() {
		if p := recover(); p != nil {
			h.violation = fmt.Sprint("panic: ", p)
		}
	}()
	for round := 0; round < 1000 && h.violation == ""; round++ {
		var msgs []Message
		for _, id := range h.ids {
			c := h.cores[id]
			for c.HasReady() {
				rd := c.Ready()
				msgs = append(msgs, rd.Messages...)
				for _, e := range rd.Committed {
					h.recordApply(id, e)
				}
			}
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if h.drop != nil && h.drop(m) {
				continue
			}
			h.cores[m.To].Step(m)
		}
	}
	if h.violation == "" {
		h.t.Fatal("cluster did not settle")
	}
}

func (h *harness) recordApply(id NodeID, e Entry) {
	h.applied[id][e.Index] = e
	for other, m := range h.applied {
		if prev, ok := m[e.Index]; ok && (prev.Term != e.Term || string(prev.Data) != string(e.Data)) {
			if h.violation == "" {
				h.violation = fmt.Sprintf("node %d applied %v at %d but node %d applied %v", other, prev, e.Index, id, e)
			}
		}
	}
}

// elect ticks id until it starts an election, then lets messages flow.
func (h *harness) elect(id NodeID) {
	c := h.cores[id]
	for i := 0; i < 100 && !c.IsLeader() && h.violation == ""; i++ {
		c.Tick()
		h.settle()
	}
	if !c.IsLeader() && h.violation == "" {
		h.t.Fatalf("node %d failed to become leader (role %v term %d)", id, c.role, c.term)
	}
}

func (h *harness) leaderTick(id NodeID, n int) {
	for i := 0; i < n; i++ {
		h.cores[id].Tick()
		h.settle()
	}
}

// restart simulates a crash and reboot of id with everything it had
// written still on disk (the harness treats every write as durable).
func (h *harness) restart(id NodeID) {
	old := h.cores[id]
	hs := HardState{Term: old.term, Vote: old.vote}
	ents := old.LogEntries(1, old.LastIndex())
	h.cores[id] = NewCore(old.cfg, hs, nil, ents)
}
