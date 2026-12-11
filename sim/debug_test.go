package sim

import (
	"fmt"
	"testing"
)

func TestDebugSeed(t *testing.T) {
	o := DefaultOptions(1)
	o.Crashes = false
	o.Partitions = false
	o.DropRate = 0
	o.DupRate = 0
	o.SlowRate = 0
	debugHook = func(s *sim) {
		if s.now%500 != 0 {
			return
		}
		line := fmt.Sprintf("t=%d pending=%d hist=%d |", s.now, s.pendingOps, len(s.history))
		for _, n := range s.nodes {
			if !n.up {
				line += " down |"
				continue
			}
			st := n.core.Status()
			line += fmt.Sprintf(" %d:%s t%d c%d a%d l%d lead%d |", n.id, st.Role, st.Term, st.Commit, n.applied, st.LastIndex, st.Lead)
		}
		fmt.Println(line)
		if s.now == 15000 {
			for _, c := range s.clients {
				if c.busy {
					fmt.Printf("client %d busy op=%+v guess=%d deadline=%d\n", c.idx, c.cmd, c.guess, c.deadline)
				}
			}
			for _, n := range s.nodes {
				fmt.Printf("node %d reads=%v ready=%v writes=%v\n", n.id, n.reads, n.readyReads, n.writes)
			}
		}
	}
	defer func() { debugHook = nil }()
	fmt.Println(Run(o))
}
