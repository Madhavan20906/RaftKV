package sim

import "github.com/Madhavan20906/RaftKV/raft"

// diskState is what a node has written to its disk.
type diskState struct {
	hs   raft.HardState
	snap *raft.Snapshot
	ents []raft.Entry
}

func (d diskState) clone() diskState {
	c := diskState{hs: d.hs, snap: d.snap}
	c.ents = append([]raft.Entry(nil), d.ents...)
	return c
}

// disk models a disk with a volatile write cache. Writes land in cur; only
// sync (fsync) copies them to durable. A crash throws cur away, which is
// exactly what happens to un-fsynced writes on a real machine.
type disk struct {
	cur     diskState
	durable diskState
}

func (d *disk) setHardState(hs raft.HardState) { d.cur.hs = hs }

func (d *disk) append(ents []raft.Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	n := 0
	for n < len(d.cur.ents) && d.cur.ents[n].Index < first {
		n++
	}
	d.cur.ents = append(d.cur.ents[:n:n], ents...)
}

// installSnapshot replaces the log with a snapshot received from a leader.
func (d *disk) installSnapshot(s *raft.Snapshot) {
	d.cur.snap = s
	d.cur.ents = nil
}

// compact records a locally taken snapshot and drops the entries it
// covers, keeping the tail.
func (d *disk) compact(s *raft.Snapshot) {
	d.cur.snap = s
	n := 0
	for n < len(d.cur.ents) && d.cur.ents[n].Index <= s.Index {
		n++
	}
	d.cur.ents = append([]raft.Entry(nil), d.cur.ents[n:]...)
}

func (d *disk) sync() { d.durable = d.cur.clone() }

// crash loses everything that was not synced.
func (d *disk) crash() { d.cur = d.durable.clone() }
