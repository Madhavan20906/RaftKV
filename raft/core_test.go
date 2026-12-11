package raft

import (
	"testing"
)

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	h := newHarness(t, 1, nil)
	h.elect(1)
	idx, _, err := h.cores[1].Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	h.settle()
	if got := h.applied[1][idx]; string(got.Data) != "x" {
		t.Fatalf("entry %d not applied: %+v", idx, got)
	}
}

func TestElectionAndReplication(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.elect(1)
	for i := 0; i < 10; i++ {
		if _, _, err := h.cores[1].Propose([]byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	h.settle()
	h.leaderTick(1, 2) // heartbeats carry the commit index to followers
	for _, id := range h.ids {
		if n := len(h.applied[id]); n != 11 { // 10 entries + leader no-op
			t.Fatalf("node %d applied %d entries, want 11", id, n)
		}
	}
	if h.violation != "" {
		t.Fatal(h.violation)
	}
}

func TestFollowerRejectsProposals(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.elect(1)
	if _, _, err := h.cores[2].Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("got %v, want ErrNotLeader", err)
	}
}

// TestSplitVoteResolves: two candidates in the same term split the vote;
// randomized timeouts make a later term elect a single leader.
func TestSplitVoteResolves(t *testing.T) {
	h := newHarness(t, 4, nil)
	// Nodes 1 and 2 campaign at the same moment in term 1. With 4 nodes
	// neither can reach 3 votes if 3 votes for 1 and 4 votes for 2.
	h.drop = func(m Message) bool {
		return (m.Type == MsgVote && ((m.From == 1 && m.To == 4) || (m.From == 2 && m.To == 3)))
	}
	h.cores[1].campaign(false)
	h.cores[2].campaign(false)
	h.settle()
	if h.cores[1].IsLeader() || h.cores[2].IsLeader() {
		t.Fatal("expected a split vote")
	}
	h.drop = nil
	// Keep ticking everyone; the randomized timeouts break the tie.
	for i := 0; i < 200; i++ {
		for _, id := range h.ids {
			h.cores[id].Tick()
		}
		h.settle()
		leaders := 0
		for _, id := range h.ids {
			if h.cores[id].IsLeader() {
				leaders++
			}
		}
		if leaders == 1 {
			return
		}
	}
	t.Fatal("no single leader emerged")
}

// TestConflictHintSkipsTerms checks that a follower with a long divergent
// suffix is repaired in a few round trips, not one per entry.
func TestConflictHintSkipsTerms(t *testing.T) {
	l := newLog(nil, nil)
	for i := uint64(1); i <= 100; i++ {
		term := uint64(1)
		if i > 10 {
			term = 2
		}
		l.append(Entry{Term: term, Index: i})
	}
	// Leader asks about index 100 with term 5: the follower answers with
	// the last index whose term is <= 5, i.e. its whole log.
	if idx, term := l.conflictHint(100, 5); idx != 100 || term != 2 {
		t.Fatalf("got (%d,%d)", idx, term)
	}
	// Leader asks about index 100 with term 1: skip the whole term-2 run.
	if idx, term := l.conflictHint(100, 1); idx != 10 || term != 1 {
		t.Fatalf("got (%d,%d)", idx, term)
	}
}

// TestStaleAppendDoesNotTruncate: a delayed AppendEntries that arrives
// after a newer one must not cut off entries the newer one appended.
func TestStaleAppendDoesNotTruncate(t *testing.T) {
	l := newLog(nil, nil)
	ents := []Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}, {Term: 1, Index: 3}}
	if _, ok := l.maybeAppend(0, 0, 0, ents); !ok {
		t.Fatal("append failed")
	}
	if _, ok := l.maybeAppend(0, 0, 0, ents[:1]); !ok {
		t.Fatal("stale append failed")
	}
	if l.lastIndex() != 3 {
		t.Fatalf("stale message truncated the log to %d", l.lastIndex())
	}
}

func TestReadIndexNeedsQuorumAck(t *testing.T) {
	h := newHarness(t, 3, nil)
	h.elect(1)
	leader := h.cores[1]
	// Cut the leader off. A read must not be answered.
	h.drop = isolate(1)
	if err := leader.ReadIndex(42); err != nil {
		t.Fatal(err)
	}
	h.settle()
	h.leaderTick(1, 3)
	if rd := leader.Ready(); len(rd.ReadStates) != 0 {
		t.Fatalf("isolated leader served a read: %+v", rd.ReadStates)
	}
	// Heal: the next heartbeat round confirms leadership.
	h.drop = nil
	var got []ReadState
	for i := 0; i < 3 && len(got) == 0; i++ {
		leader.Tick()
		for round := 0; round < 10; round++ {
			for _, id := range h.ids {
				c := h.cores[id]
				for c.HasReady() {
					rd := c.Ready()
					got = append(got, rd.ReadStates...)
					for _, m := range rd.Messages {
						h.cores[m.To].Step(m)
					}
				}
			}
		}
	}
	if len(got) != 1 || got[0].RequestID != 42 {
		t.Fatalf("read not confirmed after healing: %+v", got)
	}
}

func TestPreVoteDoesNotDisruptLeader(t *testing.T) {
	h := newHarness(t, 3, func(c *Config) { c.PreVote = true; c.CheckQuorum = true })
	h.elect(1)
	term := h.cores[1].Term()
	// Node 3 is partitioned and times out many times.
	h.drop = isolate(3)
	for i := 0; i < 100; i++ {
		h.cores[3].Tick()
		h.cores[1].Tick()
		h.cores[2].Tick()
		h.settle()
	}
	if h.cores[3].Term() != term {
		t.Fatalf("pre-vote should keep the isolated node's term at %d, got %d", term, h.cores[3].Term())
	}
	// Reconnect: the leader keeps its term and leadership.
	h.drop = nil
	for i := 0; i < 5; i++ {
		h.cores[1].Tick()
		h.settle()
	}
	if !h.cores[1].IsLeader() || h.cores[1].Term() != term {
		t.Fatalf("leader was disrupted: leader=%v term=%d", h.cores[1].IsLeader(), h.cores[1].Term())
	}
}

func TestCheckQuorumStepsDown(t *testing.T) {
	h := newHarness(t, 3, func(c *Config) { c.CheckQuorum = true })
	h.elect(1)
	h.drop = isolate(1)
	for i := 0; i < 30; i++ {
		h.cores[1].Tick()
		h.settle()
	}
	if h.cores[1].IsLeader() {
		t.Fatal("leader without a quorum did not step down")
	}
}
