package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
)

var (
	// ErrNotLeader is returned for requests that only a leader can serve.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrCompacted is returned when compacting to an index already covered.
	ErrCompacted = errors.New("raft: index already compacted")
	// ErrUnapplied is returned when compacting beyond the applied index.
	ErrUnapplied = errors.New("raft: cannot compact past the applied index")
)

// Config tunes a Core. Ticks are logical; the runtime decides how long a
// tick lasts (package node uses 10ms by default).
type Config struct {
	ID    NodeID
	Peers []NodeID // every voter, including ID

	ElectionTick  int // base election timeout; the real one is in [E, 2E)
	HeartbeatTick int

	// MaxInflight bounds how many AppendEntries may be outstanding to one
	// follower. 1 disables pipelining.
	MaxInflight int
	// MaxEntriesPerMsg / MaxBytesPerMsg bound one AppendEntries. A value
	// of 1 entry disables batching on the wire.
	MaxEntriesPerMsg int
	MaxBytesPerMsg   int

	// PreVote runs a non-binding poll before an election so that a node
	// cut off by a partition cannot inflate terms and depose a healthy
	// leader when it reconnects (thesis §9.6).
	PreVote bool
	// CheckQuorum makes a leader step down if it has not heard from a
	// majority within an election timeout, and makes followers ignore vote
	// requests while they believe a leader is alive.
	CheckQuorum bool
	// LeaseRead lets a leader answer ReadIndex without a heartbeat round
	// while it holds a lease. Requires CheckQuorum. Its safety assumes
	// clocks advance at the same rate within LeaseMargin ticks.
	LeaseRead   bool
	LeaseMargin int

	// Rand drives the randomized election timeouts. Seeding it makes the
	// whole core deterministic.
	Rand *rand.Rand

	// UnsafeCommitOldTerms disables the rule that a leader only commits
	// entries from its own term by counting replicas (§5.4.2). It exists
	// only so tests can demonstrate the Figure 8 anomaly. Never set it.
	UnsafeCommitOldTerms bool
}

func (c *Config) setDefaults() {
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 1
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 64
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = 1024
	}
	if c.MaxBytesPerMsg == 0 {
		c.MaxBytesPerMsg = 1 << 20
	}
	if c.LeaseMargin == 0 {
		c.LeaseMargin = 2
	}
	if c.LeaseRead {
		c.CheckQuorum = true
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewSource(int64(c.ID)))
	}
}

// Stats are monotonically increasing counters exposed for metrics.
type Stats struct {
	ElectionsStarted uint64
	TimesLeader      uint64
	SnapshotsSent    uint64
	SnapshotsApplied uint64
	ReadIndexLeases  uint64
	ReadIndexRounds  uint64
}

type readReq struct {
	id    uint64
	index uint64
	seq   uint64
}

// Core is one Raft peer as a deterministic state machine. It is not safe
// for concurrent use.
type Core struct {
	cfg   Config
	id    NodeID
	peers []NodeID // other voters

	term uint64
	vote NodeID
	lead NodeID
	role Role

	log      *raftLog
	snapshot *Snapshot // newest local snapshot, used to catch up followers

	prs   map[NodeID]*progress
	votes map[NodeID]bool

	tick              uint64
	electionElapsed   int
	heartbeatElapsed  int
	randomizedTimeout int

	msgs            []Message
	readStates      []ReadState
	pendingReads    []readReq
	readsAwaitTerm  []uint64 // reads that arrived before the leader committed in its term
	readSeq         uint64
	readBroadcast   bool
	pendingSnapshot *Snapshot

	prevHS HardState
	prevSS SoftState

	// voteQuarantine: with lease reads, a freshly (re)started node refuses
	// to vote for one election timeout. It may have acknowledged a
	// leader's heartbeat just before crashing, and that leader may still
	// be serving reads under a lease that counted on this node's promise.
	voteQuarantine bool

	stats Stats
}

// NewCore builds a peer from what was found on stable storage. Pass a
// zero HardState, nil snapshot and no entries for a brand-new node.
func NewCore(cfg Config, hs HardState, snap *Snapshot, ents []Entry) *Core {
	cfg.setDefaults()
	if cfg.ID == None {
		panic("raft: config needs a non-zero ID")
	}
	r := &Core{
		cfg:  cfg,
		id:   cfg.ID,
		term: hs.Term,
		vote: hs.Vote,
		log:  newLog(snap, ents),
	}
	if !slices.Contains(cfg.Peers, cfg.ID) {
		panic("raft: Peers must include the node's own ID")
	}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			r.peers = append(r.peers, p)
		}
	}
	slices.Sort(r.peers)
	if snap != nil {
		s := *snap
		r.snapshot = &s
	}
	r.prevHS = hs
	r.voteQuarantine = cfg.LeaseRead
	r.becomeFollower(r.term, None)
	r.prevSS = r.softState()
	return r
}

func (r *Core) quorum() int { return (len(r.peers)+1)/2 + 1 }

// ---------------------------------------------------------------------------
// Role transitions

func (r *Core) resetTimers() {
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.randomizedTimeout = r.cfg.ElectionTick + r.cfg.Rand.Intn(r.cfg.ElectionTick)
}

func (r *Core) becomeFollower(term uint64, lead NodeID) {
	if term != r.term {
		r.term = term
		r.vote = None
	}
	r.role = Follower
	r.lead = lead
	r.resetTimers()
	r.clearLeaderState()
}

func (r *Core) clearLeaderState() {
	r.prs = nil
	r.pendingReads = nil
	r.readsAwaitTerm = nil
	r.readBroadcast = false
}

func (r *Core) becomePreCandidate() {
	r.role = PreCandidate
	r.lead = None
	r.votes = map[NodeID]bool{}
	r.resetTimers()
	r.clearLeaderState()
}

func (r *Core) becomeCandidate() {
	r.term++
	r.vote = r.id
	r.role = Candidate
	r.lead = None
	r.votes = map[NodeID]bool{}
	r.resetTimers()
	r.clearLeaderState()
	r.stats.ElectionsStarted++
}

func (r *Core) becomeLeader() {
	r.role = Leader
	r.lead = r.id
	r.resetTimers()
	r.stats.TimesLeader++
	last := r.log.lastIndex()
	r.prs = make(map[NodeID]*progress, len(r.peers))
	for _, p := range r.peers {
		r.prs[p] = &progress{next: last + 1, recentActive: true}
	}
	r.pendingReads = nil
	r.readsAwaitTerm = nil
	// A new leader cannot know which older entries are committed until it
	// commits one of its own, so it appends a no-op right away (§8).
	r.log.append(Entry{Term: r.term, Index: last + 1})
	r.maybeCommit()
	r.bcastAppend()
}

func (r *Core) campaign(pre bool) {
	var term uint64
	var t MsgType
	if pre {
		r.becomePreCandidate()
		term, t = r.term+1, MsgPreVote
	} else {
		r.becomeCandidate()
		term, t = r.term, MsgVote
	}
	r.votes[r.id] = true
	if r.quorum() == 1 {
		r.advanceElection()
		return
	}
	for _, p := range r.peers {
		r.send(Message{Type: t, To: p, Term: term, LogIndex: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
	}
}

func (r *Core) advanceElection() {
	granted, rejected := 0, 0
	for _, v := range r.votes {
		if v {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= r.quorum():
		if r.role == PreCandidate {
			r.campaign(false)
		} else {
			r.becomeLeader()
		}
	case rejected >= r.quorum():
		r.becomeFollower(r.term, None)
	}
}

// ---------------------------------------------------------------------------
// Inputs

// Tick advances logical time by one tick.
func (r *Core) Tick() {
	r.tick++
	if r.voteQuarantine && r.tick >= uint64(r.cfg.ElectionTick) {
		r.voteQuarantine = false
	}
	r.electionElapsed++
	if r.role == Leader {
		r.heartbeatElapsed++
		if r.electionElapsed >= r.cfg.ElectionTick {
			r.electionElapsed = 0
			if r.cfg.CheckQuorum && !r.quorumActive() {
				r.becomeFollower(r.term, None)
				return
			}
		}
		if r.heartbeatElapsed >= r.cfg.HeartbeatTick {
			r.heartbeatElapsed = 0
			r.bcastHeartbeat()
		}
		return
	}
	if r.electionElapsed >= r.randomizedTimeout {
		r.campaign(r.cfg.PreVote)
	}
}

func (r *Core) quorumActive() bool {
	n := 1
	for _, pr := range r.prs {
		if pr.recentActive {
			n++
		}
		pr.recentActive = false
	}
	return n >= r.quorum()
}

// Step feeds a message from a peer into the state machine.
func (r *Core) Step(m Message) {
	switch {
	case m.Term > r.term:
		if (m.Type == MsgVote || m.Type == MsgPreVote) && (r.voteQuarantine ||
			(r.cfg.CheckQuorum && r.lead != None && r.electionElapsed < r.cfg.ElectionTick)) {
			// We heard from a live leader less than an election timeout
			// ago. Granting (or even noticing) this vote could depose it,
			// and would break the promise lease reads rely on.
			return
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote never changes our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A grant carries the term we would campaign in.
		default:
			lead := None
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	case m.Term < r.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat, MsgSnap:
			// Tell the stale leader about the newer term so it steps down.
			r.send(Message{Type: MsgAppResp, To: m.From})
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVote(m)
		return
	}

	switch r.role {
	case Follower:
		r.stepFollower(m)
	case PreCandidate, Candidate:
		r.stepCandidate(m)
	case Leader:
		r.stepLeader(m)
	}
}

func (r *Core) handleVote(m Message) {
	resp := MsgVoteResp
	if m.Type == MsgPreVote {
		resp = MsgPreVoteResp
	}
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == MsgPreVote && m.Term > r.term)
	if canVote && r.log.isUpToDate(m.LogIndex, m.LogTerm) {
		r.send(Message{Type: resp, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.vote = m.From
			r.electionElapsed = 0
		}
		return
	}
	r.send(Message{Type: resp, To: m.From, Term: r.term, Reject: true})
}

func (r *Core) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	}
}

func (r *Core) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp, MsgHeartbeat, MsgSnap:
		// Someone won this term; m.Term == r.term here.
		r.becomeFollower(r.term, m.From)
		r.stepFollower(m)
	case MsgPreVoteResp:
		if r.role != PreCandidate || (!m.Reject && m.Term != r.term+1) {
			return
		}
		r.votes[m.From] = !m.Reject
		r.advanceElection()
	case MsgVoteResp:
		if r.role != Candidate {
			return
		}
		r.votes[m.From] = !m.Reject
		r.advanceElection()
	}
}

func (r *Core) stepLeader(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	switch m.Type {
	case MsgAppResp:
		pr.recentActive = true
		r.handleAppResp(m, pr)
	case MsgHeartbeatResp:
		pr.recentActive = true
		r.handleHeartbeatResp(m, pr)
	}
}

// ---------------------------------------------------------------------------
// Follower side of replication

func (r *Core) handleAppend(m Message) {
	if m.LogIndex < r.log.committed {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
		return
	}
	if last, ok := r.log.maybeAppend(m.LogIndex, m.LogTerm, m.Commit, m.Entries); ok {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: last})
		return
	}
	hint, hintTerm := r.log.conflictHint(m.LogIndex, m.LogTerm)
	r.send(Message{Type: MsgAppResp, To: m.From, Index: m.LogIndex, Reject: true, RejectHint: hint, HintTerm: hintTerm})
}

func (r *Core) handleHeartbeat(m Message) {
	if c := min(m.Commit, r.log.lastIndex()); c > r.log.committed {
		r.log.committed = c
	}
	r.send(Message{Type: MsgHeartbeatResp, To: m.From, Context: m.Context, LeaseTick: m.LeaseTick})
}

func (r *Core) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil || s.Index <= r.log.committed {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.committed})
		return
	}
	if r.log.matchTerm(s.Index, s.Term) {
		// Our log already contains the snapshot's last entry, so the
		// snapshot only tells us those entries are committed.
		r.log.committed = s.Index
		r.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
		return
	}
	cp := *s
	r.log.restore(&cp)
	r.snapshot = &cp
	r.pendingSnapshot = &cp
	r.stats.SnapshotsApplied++
	r.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
}

// ---------------------------------------------------------------------------
// Leader side of replication

func (r *Core) handleAppResp(m Message, pr *progress) {
	if m.Reject {
		switch pr.state {
		case stateReplicate:
			if m.Index <= pr.match {
				return // stale
			}
		case stateProbe:
			if m.Index != pr.next-1 {
				return // answer to an older probe
			}
		case stateSnapshot:
			return
		}
		hint := m.RejectHint
		if m.HintTerm > 0 {
			hint, _ = r.log.conflictHint(hint, m.HintTerm)
		}
		pr.becomeProbe()
		pr.next = max(min(hint+1, m.Index), pr.match+1)
		r.sendAppend(m.From, false)
		return
	}
	if pr.maybeUpdate(m.Index) {
		switch pr.state {
		case stateProbe:
			pr.becomeReplicate()
		case stateSnapshot:
			if pr.match >= pr.pendingSnapshot {
				pr.becomeReplicate()
			}
		}
		if r.maybeCommit() {
			r.releaseReadsAwaitingTerm()
		}
	}
	pr.freeTo(m.Index)
	for r.sendAppend(m.From, false) {
	}
}

func (r *Core) handleHeartbeatResp(m Message, pr *progress) {
	if m.Context > pr.readAck {
		pr.readAck = m.Context
		r.advanceReads()
	}
	if m.LeaseTick > pr.leaseAck {
		pr.leaseAck = m.LeaseTick
	}
	switch pr.state {
	case stateProbe:
		pr.probeSent = false
	case stateReplicate:
		// An AppendEntries may have been lost. Free a slot and send
		// (possibly empty) so a gap turns into a rejection we can act on.
		if pr.match < r.log.lastIndex() && len(pr.inflight) > 0 {
			pr.inflight = pr.inflight[1:]
		}
	case stateSnapshot:
		pr.snapWait++
		if pr.snapWait > 3*r.cfg.ElectionTick {
			pr.becomeProbe() // assume the snapshot was lost; retry
		}
	}
	if pr.match < r.log.lastIndex() {
		r.sendAppend(m.From, pr.state == stateReplicate)
	}
}

// sendAppend sends the next AppendEntries (or snapshot) to one follower.
// It reports whether a message was sent.
func (r *Core) sendAppend(to NodeID, allowEmpty bool) bool {
	pr := r.prs[to]
	if pr.state == stateSnapshot {
		return false
	}
	if pr.paused(r.cfg.MaxInflight) && !(allowEmpty && pr.state == stateReplicate) {
		return false
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		// The entries this follower needs are compacted: send a snapshot.
		if r.snapshot == nil {
			panic(fmt.Sprintf("raft: need snapshot for %d at next=%d but have none", to, pr.next))
		}
		r.send(Message{Type: MsgSnap, To: to, Snapshot: r.snapshot})
		pr.becomeSnapshot(r.snapshot.Index)
		r.stats.SnapshotsSent++
		return true
	}
	var ents []Entry
	if pr.next <= r.log.lastIndex() {
		ents = r.log.slice(pr.next, r.log.lastIndex()+1, r.cfg.MaxEntriesPerMsg, r.cfg.MaxBytesPerMsg)
	}
	if len(ents) == 0 && !allowEmpty && !(pr.state == stateProbe && pr.match < prev) {
		return false
	}
	r.send(Message{Type: MsgApp, To: to, LogIndex: prev, LogTerm: prevTerm, Entries: ents, Commit: r.log.committed})
	switch pr.state {
	case stateReplicate:
		if n := len(ents); n > 0 {
			last := ents[n-1].Index
			pr.next = last + 1
			pr.inflight = append(pr.inflight, last)
		}
	case stateProbe:
		pr.probeSent = true
	}
	return true
}

func (r *Core) bcastAppend() {
	for _, p := range r.peers {
		for r.sendAppend(p, false) {
		}
	}
}

func (r *Core) bcastHeartbeat() {
	for _, p := range r.peers {
		pr := r.prs[p]
		r.send(Message{
			Type:      MsgHeartbeat,
			To:        p,
			Commit:    min(pr.match, r.log.committed),
			Context:   r.readSeq,
			LeaseTick: r.tick,
		})
	}
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, but only if that entry is from the current term. An entry from
// an older term can be replicated on a majority and still be overwritten
// by a later leader (Figure 8), so it is committed only indirectly.
func (r *Core) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.peers)+1)
	matches = append(matches, r.log.lastIndex())
	for _, p := range r.peers {
		matches = append(matches, r.prs[p].match)
	}
	slices.Sort(matches)
	q := matches[len(matches)-r.quorum()]
	if q <= r.log.committed {
		return false
	}
	if t, _ := r.log.term(q); t != r.term && !r.cfg.UnsafeCommitOldTerms {
		return false
	}
	r.log.committed = q
	return true
}

// ---------------------------------------------------------------------------
// Local requests

// Propose appends commands to the leader's log and starts replicating
// them. It returns the index of the first new entry and the term.
func (r *Core) Propose(data ...[]byte) (uint64, uint64, error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	first := r.log.lastIndex() + 1
	for i, d := range data {
		if len(d) == 0 {
			panic("raft: empty proposal (reserved for no-ops)")
		}
		r.log.append(Entry{Term: r.term, Index: first + uint64(i), Data: d})
	}
	r.maybeCommit()
	r.bcastAppend()
	return first, r.term, nil
}

// ReadIndex starts a linearizable read. When the leader has confirmed it
// is still the leader, Ready reports a ReadState with the given request ID
// and the commit index the read must wait for. Reads never enter the log.
func (r *Core) ReadIndex(reqID uint64) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if t, _ := r.log.term(r.log.committed); t != r.term {
		// Our commit index may lag the true one until our no-op commits.
		r.readsAwaitTerm = append(r.readsAwaitTerm, reqID)
		return nil
	}
	r.addRead(reqID)
	return nil
}

func (r *Core) addRead(id uint64) {
	idx := r.log.committed
	if r.quorum() == 1 {
		r.readStates = append(r.readStates, ReadState{id, idx})
		return
	}
	if r.cfg.LeaseRead && r.leaseValid() {
		r.stats.ReadIndexLeases++
		r.readStates = append(r.readStates, ReadState{id, idx})
		return
	}
	// The read is confirmed by the next heartbeat round. All reads that
	// arrive before that round share it.
	r.pendingReads = append(r.pendingReads, readReq{id: id, index: idx, seq: r.readSeq + 1})
	r.readBroadcast = true
}

func (r *Core) releaseReadsAwaitingTerm() {
	if len(r.readsAwaitTerm) == 0 {
		return
	}
	if t, _ := r.log.term(r.log.committed); t != r.term {
		return
	}
	ids := r.readsAwaitTerm
	r.readsAwaitTerm = nil
	for _, id := range ids {
		r.addRead(id)
	}
}

func (r *Core) advanceReads() {
	for len(r.pendingReads) > 0 {
		rr := r.pendingReads[0]
		acks := 1
		for _, pr := range r.prs {
			if pr.readAck >= rr.seq {
				acks++
			}
		}
		if acks < r.quorum() {
			return
		}
		r.readStates = append(r.readStates, ReadState{rr.id, rr.index})
		r.pendingReads = r.pendingReads[1:]
	}
}

// leaseValid reports whether a quorum acknowledged a heartbeat recently
// enough that no other leader can have been elected since.
func (r *Core) leaseValid() bool {
	acks := []uint64{r.tick}
	for _, pr := range r.prs {
		acks = append(acks, pr.leaseAck)
	}
	slices.Sort(acks)
	q := acks[len(acks)-r.quorum()]
	return q > 0 && r.tick < q+uint64(r.cfg.ElectionTick-r.cfg.LeaseMargin)
}

// Compact records that the application took a snapshot of its state at
// index (which it must have applied) and discards the log up to it.
func (r *Core) Compact(index uint64, data []byte) (*Snapshot, error) {
	if index <= r.log.snapIndex {
		return nil, ErrCompacted
	}
	if index > r.log.applied {
		return nil, ErrUnapplied
	}
	t, _ := r.log.term(index)
	r.log.compact(index)
	r.snapshot = &Snapshot{Index: index, Term: t, Data: data}
	return r.snapshot, nil
}

// ---------------------------------------------------------------------------
// Output

func (r *Core) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

func (r *Core) softState() SoftState { return SoftState{Lead: r.lead, Role: r.role, Term: r.term} }

// HasReady reports whether Ready would return anything.
func (r *Core) HasReady() bool {
	return r.softState() != r.prevSS || (HardState{r.term, r.vote}) != r.prevHS ||
		r.pendingSnapshot != nil || r.log.firstUnstable <= r.log.lastIndex() ||
		len(r.msgs) > 0 || r.log.committed > r.log.applied || len(r.readStates) > 0 || r.readBroadcast
}

// Ready returns and clears the accumulated outputs. The caller must
// handle the result fully before the next Ready.
func (r *Core) Ready() Ready {
	var rd Ready
	if ss := r.softState(); ss != r.prevSS {
		rd.SoftState = &ss
		r.prevSS = ss
	}
	if hs := (HardState{r.term, r.vote}); hs != r.prevHS {
		rd.HardState = &hs
		r.prevHS = hs
		rd.MustSync = true
	}
	if r.pendingSnapshot != nil {
		rd.Snapshot = r.pendingSnapshot
		r.pendingSnapshot = nil
		rd.MustSync = true
	}
	if ents := r.log.unstable(); len(ents) > 0 {
		rd.Entries = ents
		r.log.markStable()
		rd.MustSync = true
	}
	if r.readBroadcast && r.role == Leader {
		r.readSeq++
		r.stats.ReadIndexRounds++
		r.bcastHeartbeat()
	}
	r.readBroadcast = false
	rd.Messages, r.msgs = r.msgs, nil
	if ents := r.log.toApply(); len(ents) > 0 {
		rd.Committed = ents
		r.log.applied = ents[len(ents)-1].Index
	}
	rd.ReadStates, r.readStates = r.readStates, nil
	return rd
}

// ---------------------------------------------------------------------------
// Introspection

// Status is a snapshot of the node's state for debugging and metrics.
type Status struct {
	ID        NodeID
	Term      uint64
	Vote      NodeID
	Lead      NodeID
	Role      Role
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	SnapIndex uint64
	LogBytes  int
	Stats     Stats
	Progress  map[NodeID]ProgressStatus
}

// ProgressStatus is the leader's view of one follower.
type ProgressStatus struct {
	Match, Next uint64
	State       string
	Inflight    int
}

// Status returns a copy of the node's current state.
func (r *Core) Status() Status {
	s := Status{
		ID: r.id, Term: r.term, Vote: r.vote, Lead: r.lead, Role: r.role,
		Commit: r.log.committed, Applied: r.log.applied, LastIndex: r.log.lastIndex(),
		SnapIndex: r.log.snapIndex, LogBytes: r.log.bytes, Stats: r.stats,
	}
	if r.role == Leader {
		s.Progress = map[NodeID]ProgressStatus{}
		for id, pr := range r.prs {
			s.Progress[id] = ProgressStatus{pr.match, pr.next, pr.state.String(), len(pr.inflight)}
		}
	}
	return s
}

// ID returns the node's ID.
func (r *Core) ID() NodeID { return r.id }

// Term returns the current term.
func (r *Core) Term() uint64 { return r.term }

// IsLeader reports whether the node believes it is the leader.
func (r *Core) IsLeader() bool { return r.role == Leader }

// Lead returns the node's idea of the current leader.
func (r *Core) Lead() NodeID { return r.lead }

// CommittedEntryTerm returns the term of the log entry at index i if it is
// still held in the log, for invariant checks.
func (r *Core) EntryTerm(i uint64) (uint64, bool) { return r.log.term(i) }

// LastIndex returns the index of the last log entry.
func (r *Core) LastIndex() uint64 { return r.log.lastIndex() }

// LogEntries returns a copy of the entries in [lo, hi] for tests.
func (r *Core) LogEntries(lo, hi uint64) []Entry {
	lo = max(lo, r.log.firstIndex())
	hi = min(hi, r.log.lastIndex())
	if lo > hi {
		return nil
	}
	return r.log.slice(lo, hi+1, 0, 0)
}
