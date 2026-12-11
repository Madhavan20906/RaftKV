package raft

import "testing"

// runFigure8 scripts the scenario from Figure 8 of the Raft paper, adapted
// to leaders that append a no-op when elected. It returns the harness so
// the caller can inspect what got committed.
//
//  1. S1 leads term 1; the no-op at index 1 commits everywhere.
//  2. S1 appends X at index 2, which only reaches S2. S1 is cut off.
//  3. S5 wins term 2 (votes S3, S4, S5) and appends its no-op at index 2,
//     which reaches nobody. S5 is cut off.
//  4. S1 wins term 3 (votes S1, S2, S3), appends a no-op at index 3, and
//     copies X to S3 but not the new no-op. Now X (term 1) is on S1, S2
//     and S3: a majority.
//  5. S1 crashes. S5 wins term 4 with votes from S3 and S4, because its
//     last entry (term 2) beats theirs (term 1). It overwrites index 2.
//
// Whether X was ever reported committed decides whether step 5 is a bug.
func runFigure8(t *testing.T, unsafe bool) *harness {
	h := newHarness(t, 5, func(c *Config) {
		c.MaxEntriesPerMsg = 1
		c.UnsafeCommitOldTerms = unsafe
	})
	// 1.
	h.elect(1)
	h.leaderTick(1, 2)

	// 2.
	h.drop = func(m Message) bool { return !(m.From == 1 && m.To == 2) && !(m.From == 2 && m.To == 1) }
	if _, _, err := h.cores[1].Propose([]byte("X")); err != nil {
		t.Fatal(err)
	}
	h.settle()
	if got := h.cores[2].LastIndex(); got != 2 {
		t.Fatalf("S2 should hold X at index 2, last=%d", got)
	}

	// 3. S5 collects votes, but its AppendEntries reach nobody.
	h.drop = func(m Message) bool {
		return m.From == 1 || m.To == 1 || m.From == 2 || m.To == 2 || (m.From == 5 && m.Type == MsgApp)
	}
	h.elect(5)
	if h.cores[5].Term() != 2 {
		t.Fatalf("S5 should lead term 2, got %d", h.cores[5].Term())
	}

	// 4. S5 is gone. S1 gets S2 and S3. Once S3 holds X, messages from S1
	// to S3 carrying index 3 are dropped, so S3 never gets the no-op.
	h.drop = func(m Message) bool {
		if m.From == 5 || m.To == 5 || m.From == 4 || m.To == 4 {
			return true
		}
		if m.From == 1 && m.To == 3 && m.Type == MsgApp && h.cores[3].LastIndex() >= 2 {
			for _, e := range m.Entries {
				if e.Index >= 3 {
					return true
				}
			}
		}
		return false
	}
	h.restart(1) // S1 was cut off; it reboots and campaigns again
	h.elect(1)
	if h.cores[1].Term() != 3 {
		t.Fatalf("S1 should lead term 3, got %d", h.cores[1].Term())
	}
	h.leaderTick(1, 3)
	if tm, _ := h.cores[3].EntryTerm(2); tm != 1 || h.cores[3].LastIndex() != 2 {
		t.Fatalf("S3 should hold X (term 1) at index 2 only")
	}

	// 5.
	h.drop = isolate(1)
	h.restart(5)
	h.elect(5)
	h.leaderTick(5, 5)
	return h
}

// With the correct rule, S1 never commits X by counting replicas, so S5
// overwriting it is legal and nobody applied X.
func TestFigure8SafeRule(t *testing.T) {
	h := runFigure8(t, false)
	if h.violation != "" {
		t.Fatalf("unexpected violation: %s", h.violation)
	}
	for _, id := range h.ids {
		if e, ok := h.applied[id][2]; ok && string(e.Data) == "X" {
			t.Fatalf("node %d applied X, which was never safely committed", id)
		}
	}
}

// Without the rule, S1 commits X in term 3 and applies it, and then S5
// replaces it: a committed entry is lost. The harness catches this either
// as two different entries applied at index 2 or as a follower being told
// to truncate an entry it already knew was committed.
func TestFigure8UnsafeRuleLosesCommittedEntry(t *testing.T) {
	h := runFigure8(t, true)
	if e := h.applied[1][2]; string(e.Data) != "X" {
		t.Fatalf("expected S1 to have (wrongly) committed X, applied=%+v", h.applied[1])
	}
	if h.violation == "" {
		t.Fatal("the unsafe rule should have produced a safety violation")
	}
	t.Logf("caught as expected: %s", h.violation)
}
