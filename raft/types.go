// Package raft implements the Raft consensus algorithm as a pure,
// deterministic state machine.
//
// The core (type Core) owns no goroutines, timers, sockets or files. It is
// driven from the outside by three kinds of input:
//
//   - Tick() advances logical time by one tick,
//   - Step(msg) delivers a message from a peer,
//   - Propose / ReadIndex / Compact are local requests.
//
// Every input may produce output, which the caller collects with Ready().
// A Ready must be handled in this order:
//
//  1. persist HardState, Snapshot and Entries to stable storage and fsync,
//  2. send Messages to peers,
//  3. apply the Snapshot and then the Committed entries to the state machine,
//  4. serve ReadStates once the applied index reaches their Index.
//
// Keeping the core free of concurrency is what makes the simulator in
// package sim able to replay any failure exactly from a seed.
package raft

import "fmt"

// NodeID identifies a member of a Raft group. Zero means "no node".
type NodeID uint64

// None is the zero NodeID.
const None NodeID = 0

// Entry is one slot of the replicated log. An entry with nil Data is a
// no-op, which a new leader appends to commit entries from older terms.
type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

func (e Entry) size() int { return len(e.Data) + 16 }

// HardState is the state that must be on stable storage before the node
// answers any RPC: the current term and the vote cast in it.
type HardState struct {
	Term uint64
	Vote NodeID
}

// IsEmpty reports whether hs is the zero value.
func (hs HardState) IsEmpty() bool { return hs == HardState{} }

// Snapshot is a point-in-time image of the state machine that replaces the
// log prefix up to and including Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MsgType enumerates the messages exchanged between peers.
type MsgType uint8

const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
)

var msgNames = map[MsgType]string{
	MsgPreVote:       "PreVote",
	MsgPreVoteResp:   "PreVoteResp",
	MsgVote:          "Vote",
	MsgVoteResp:      "VoteResp",
	MsgApp:           "App",
	MsgAppResp:       "AppResp",
	MsgHeartbeat:     "Heartbeat",
	MsgHeartbeatResp: "HeartbeatResp",
	MsgSnap:          "Snap",
}

func (t MsgType) String() string {
	if s, ok := msgNames[t]; ok {
		return s
	}
	return fmt.Sprintf("Msg(%d)", uint8(t))
}

// Message is the single envelope for every RPC and response. Which fields
// are meaningful depends on Type:
//
//	PreVote/Vote:        LogIndex, LogTerm = candidate's last log position
//	App:                 LogIndex, LogTerm = previous entry; Entries; Commit
//	AppResp (success):   Index = highest index known to match the leader
//	AppResp (reject):    Index = rejected LogIndex; RejectHint/HintTerm
//	Heartbeat:           Commit; Context = read-index sequence; LeaseTick
//	HeartbeatResp:       Context, LeaseTick echoed back
//	Snap:                Snapshot
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64

	LogIndex uint64
	LogTerm  uint64
	Entries  []Entry
	Commit   uint64

	Index      uint64
	Reject     bool
	RejectHint uint64
	HintTerm   uint64

	Context   uint64
	LeaseTick uint64

	Snapshot *Snapshot
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d->%d t%d idx=%d lt=%d n=%d c=%d i=%d rej=%v",
		m.Type, m.From, m.To, m.Term, m.LogIndex, m.LogTerm, len(m.Entries), m.Commit, m.Index, m.Reject)
}

// Role is the Raft role of a node.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// SoftState is volatile state that callers like to observe (for metrics,
// leader hints and failing in-flight requests after a leadership change).
type SoftState struct {
	Lead NodeID
	Role Role
	Term uint64
}

// ReadState tells the caller that the read request identified by RequestID
// may be served once the local state machine has applied Index.
type ReadState struct {
	RequestID uint64
	Index     uint64
}

// Ready bundles all outputs that accumulated since the previous call to
// Ready. See the package comment for the order in which to handle it.
type Ready struct {
	SoftState  *SoftState // non-nil if it changed
	HardState  *HardState // non-nil if it changed and must be persisted
	Snapshot   *Snapshot  // non-nil if a snapshot must be persisted and applied
	Entries    []Entry    // to append to stable storage; truncate at Entries[0].Index first
	Messages   []Message  // to send after persisting
	Committed  []Entry    // to apply, in order, after the snapshot
	ReadStates []ReadState
	// MustSync is true when HardState or Entries changed. Durability of
	// those is what makes votes and acknowledgements safe.
	MustSync bool
}

// Empty reports whether there is nothing to do.
func (rd *Ready) Empty() bool {
	return rd.SoftState == nil && rd.HardState == nil && rd.Snapshot == nil &&
		len(rd.Entries) == 0 && len(rd.Messages) == 0 && len(rd.Committed) == 0 &&
		len(rd.ReadStates) == 0
}
