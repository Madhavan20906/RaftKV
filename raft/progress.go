package raft

// replState says how the leader is currently replicating to one follower.
type replState uint8

const (
	// stateProbe: the leader does not know where the follower's log matches
	// its own. It sends one AppendEntries at a time and waits.
	stateProbe replState = iota
	// stateReplicate: logs match up to Match. The leader streams entries
	// optimistically, advancing Next before acknowledgements arrive
	// (pipelining), bounded by the inflight window.
	stateReplicate
	// stateSnapshot: the follower is so far behind that the entries it
	// needs were compacted; a snapshot is on its way.
	stateSnapshot
)

func (s replState) String() string {
	return [...]string{"probe", "replicate", "snapshot"}[s]
}

// progress is the leader's view of one follower.
type progress struct {
	match, next uint64
	state       replState

	// inflight holds the last index carried by each unacknowledged
	// AppendEntries, oldest first. Its length is the pipelining depth.
	inflight []uint64

	probeSent       bool   // probe state: a message is outstanding
	pendingSnapshot uint64 // snapshot state: index of the snapshot sent
	snapWait        int    // heartbeats seen while waiting on a snapshot

	recentActive bool   // heard from since the last quorum check
	readAck      uint64 // highest read-index context acknowledged
	leaseAck     uint64 // highest lease tick acknowledged
}

func (p *progress) becomeProbe() {
	if p.state == stateSnapshot {
		p.next = max(p.match+1, p.pendingSnapshot+1)
	} else {
		p.next = p.match + 1
	}
	p.state = stateProbe
	p.probeSent = false
	p.pendingSnapshot = 0
	p.inflight = p.inflight[:0]
}

func (p *progress) becomeReplicate() {
	p.state = stateReplicate
	p.next = p.match + 1
	p.probeSent = false
	p.inflight = p.inflight[:0]
}

func (p *progress) becomeSnapshot(idx uint64) {
	p.state = stateSnapshot
	p.pendingSnapshot = idx
	p.snapWait = 0
	p.probeSent = false
	p.inflight = p.inflight[:0]
}

// maybeUpdate records a successful acknowledgement up to n.
func (p *progress) maybeUpdate(n uint64) bool {
	updated := false
	if p.match < n {
		p.match = n
		updated = true
		p.probeSent = false
	}
	if p.next < n+1 {
		p.next = n + 1
	}
	return updated
}

// freeTo releases inflight slots for messages acknowledged up to n.
func (p *progress) freeTo(n uint64) {
	i := 0
	for i < len(p.inflight) && p.inflight[i] <= n {
		i++
	}
	p.inflight = p.inflight[i:]
}

func (p *progress) paused(maxInflight int) bool {
	switch p.state {
	case stateProbe:
		return p.probeSent
	case stateReplicate:
		return len(p.inflight) >= maxInflight
	default:
		return true
	}
}
