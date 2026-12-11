package raft

import "fmt"

// raftLog is the in-memory view of the log: an optional snapshot that
// covers indexes 1..snapIndex followed by the entries after it.
//
// stable marks how far the log has been handed to the caller for
// persistence; entries above it are reported in the next Ready.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	entries   []Entry // entries[i].Index == snapIndex+1+i

	committed uint64
	applied   uint64

	// firstUnstable is the first index not yet handed out in a Ready.
	firstUnstable uint64
	bytes         int // approximate payload bytes held in entries
}

func newLog(snap *Snapshot, ents []Entry) *raftLog {
	l := &raftLog{}
	if snap != nil {
		l.snapIndex, l.snapTerm = snap.Index, snap.Term
		l.committed, l.applied = snap.Index, snap.Index
	}
	for _, e := range ents {
		if e.Index <= l.snapIndex {
			continue
		}
		if e.Index != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: gap in restored log: have last %d, got %d", l.lastIndex(), e.Index))
		}
		l.entries = append(l.entries, e)
		l.bytes += e.size()
	}
	l.firstUnstable = l.lastIndex() + 1
	return l
}

func (l *raftLog) firstIndex() uint64 { return l.snapIndex + 1 }

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of the entry at index i. ok is false when i is
// compacted away or beyond the end of the log.
func (l *raftLog) term(i uint64) (t uint64, ok bool) {
	if i == l.snapIndex {
		return l.snapTerm, true
	}
	if i < l.snapIndex || i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-l.snapIndex-1].Term, true
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	tt, ok := l.term(i)
	return ok && tt == t
}

// isUpToDate implements the election restriction (§5.4.1): a candidate's
// log is at least as up-to-date as ours.
func (l *raftLog) isUpToDate(lastIdx, lastTerm uint64) bool {
	myTerm := l.lastTerm()
	return lastTerm > myTerm || (lastTerm == myTerm && lastIdx >= l.lastIndex())
}

// slice returns entries in [lo, hi), limited to maxEntries and maxBytes but
// always at least one entry if the range is non-empty.
func (l *raftLog) slice(lo, hi uint64, maxEntries, maxBytes int) []Entry {
	if lo < l.firstIndex() || hi > l.lastIndex()+1 || lo > hi {
		panic(fmt.Sprintf("raft: slice [%d,%d) out of range [%d,%d]", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	if lo == hi {
		return nil
	}
	src := l.entries[lo-l.snapIndex-1 : hi-l.snapIndex-1]
	n, sz := 0, 0
	for n < len(src) {
		if n > 0 && ((maxEntries > 0 && n >= maxEntries) || (maxBytes > 0 && sz+src[n].size() > maxBytes)) {
			break
		}
		sz += src[n].size()
		n++
	}
	out := make([]Entry, n)
	copy(out, src[:n])
	return out
}

// append adds entries that directly follow the current last index.
func (l *raftLog) append(ents ...Entry) {
	for _, e := range ents {
		if e.Index != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: append index %d after last %d", e.Index, l.lastIndex()))
		}
		l.entries = append(l.entries, e)
		l.bytes += e.size()
	}
}

// truncateFrom deletes entries with index >= i.
func (l *raftLog) truncateFrom(i uint64) {
	if i <= l.committed {
		panic(fmt.Sprintf("raft: truncating committed entry %d (commit %d)", i, l.committed))
	}
	if i > l.lastIndex() {
		return
	}
	for _, e := range l.entries[i-l.snapIndex-1:] {
		l.bytes -= e.size()
	}
	l.entries = l.entries[:i-l.snapIndex-1]
	if l.firstUnstable > i {
		l.firstUnstable = i
	}
}

// maybeAppend handles the log part of AppendEntries. It returns the index
// of the last new entry and false if the previous entry does not match.
// Entries that already match are left untouched, so a delayed or
// duplicated message can never truncate entries a newer message appended.
func (l *raftLog) maybeAppend(prevIdx, prevTerm, commit uint64, ents []Entry) (uint64, bool) {
	if !l.matchTerm(prevIdx, prevTerm) {
		return 0, false
	}
	lastNew := prevIdx + uint64(len(ents))
	for k, e := range ents {
		t, ok := l.term(e.Index)
		if ok && t == e.Term {
			continue
		}
		if e.Index <= l.snapIndex {
			// Covered by our snapshot, so it must match. Skip.
			continue
		}
		// First conflicting or new entry: drop our suffix and append.
		l.truncateFrom(e.Index)
		l.append(ents[k:]...)
		break
	}
	if c := min(commit, lastNew); c > l.committed {
		l.committed = c
	}
	return lastNew, true
}

// conflictHint finds the largest index <= idx whose term is <= term. Both
// sides use it to skip a whole term of mismatching entries per round trip
// instead of decrementing nextIndex by one.
func (l *raftLog) conflictHint(idx, term uint64) (uint64, uint64) {
	if li := l.lastIndex(); idx > li {
		idx = li
	}
	for idx > l.snapIndex {
		t, _ := l.term(idx)
		if t <= term {
			return idx, t
		}
		idx--
	}
	return l.snapIndex, l.snapTerm
}

// restore replaces the whole log with a snapshot.
func (l *raftLog) restore(s *Snapshot) {
	l.snapIndex, l.snapTerm = s.Index, s.Term
	l.entries = nil
	l.bytes = 0
	l.committed = s.Index
	l.applied = s.Index
	l.firstUnstable = s.Index + 1
}

// compact discards entries up to and including i, which must be applied.
func (l *raftLog) compact(i uint64) bool {
	if i <= l.snapIndex || i > l.applied {
		return false
	}
	t, _ := l.term(i)
	for _, e := range l.entries[:i-l.snapIndex] {
		l.bytes -= e.size()
	}
	rest := l.entries[i-l.snapIndex:]
	l.entries = append([]Entry(nil), rest...)
	l.snapIndex, l.snapTerm = i, t
	if l.firstUnstable <= i {
		l.firstUnstable = i + 1
	}
	return true
}

func (l *raftLog) unstable() []Entry {
	if l.firstUnstable > l.lastIndex() {
		return nil
	}
	return l.slice(l.firstUnstable, l.lastIndex()+1, 0, 0)
}

func (l *raftLog) markStable() { l.firstUnstable = l.lastIndex() + 1 }

func (l *raftLog) toApply() []Entry {
	if l.committed <= l.applied {
		return nil
	}
	lo := l.applied + 1
	if lo < l.firstIndex() {
		panic("raft: committed entries were compacted before being applied")
	}
	return l.slice(lo, l.committed+1, 0, 0)
}
