// Package sim is a deterministic simulator for RaftKV.
//
// A whole cluster (Raft cores, simulated disks, KV state machines, a lossy
// network and retrying clients) runs in a single goroutine on virtual time.
// Every random choice comes from one seeded generator, so a seed fully
// determines a run: any failure it finds can be replayed exactly.
//
// While it runs, the simulator checks Raft's safety properties directly
// (one leader per term, every replica applies the same entry at each
// index). At the end it checks the clients' history for linearizability
// with porcupine.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Madhavan20906/RaftKV/kv"
	"github.com/Madhavan20906/RaftKV/raft"
)

// Options configures one simulated run. Times are virtual milliseconds.
type Options struct {
	Seed     int64
	Nodes    int
	Clients  int
	Keys     int
	Duration int64 // time during which faults happen and clients issue ops
	Drain    int64 // time after healing for outstanding ops to finish

	TickMillis int64 // nominal tick length; each node drifts by +-1ms

	DropRate    float64
	DupRate     float64
	MaxDelay    int64   // normal message delay is 1..MaxDelay ms
	SlowRate    float64 // fraction of messages delayed up to 300ms (reordering)
	Partitions  bool
	Crashes     bool
	FaultPeriod int64 // how often a fault may start

	SnapshotEvery uint64 // applied entries between snapshots (0 = never)

	PreVote     bool
	CheckQuorum bool
	LeaseRead   bool
	MaxInflight int
	MaxEntries  int

	// UnsafeNoSync acknowledges writes before they are durable; the disk
	// flushes in the background. Used to show the checker catches it.
	UnsafeNoSync bool
	// UnsafeCommitOldTerms disables the §5.4.2 commit rule.
	UnsafeCommitOldTerms bool

	CheckTimeout time.Duration
	VizPath      string // where to write a porcupine visualization on failure
}

// DefaultOptions returns a hostile but realistic configuration.
func DefaultOptions(seed int64) Options {
	return Options{
		Seed:          seed,
		Nodes:         5,
		Clients:       5,
		Keys:          4,
		Duration:      10_000,
		Drain:         20_000,
		TickMillis:    10,
		DropRate:      0.05,
		DupRate:       0.02,
		MaxDelay:      15,
		SlowRate:      0.03,
		Partitions:    true,
		Crashes:       true,
		FaultPeriod:   400,
		SnapshotEvery: 50,
		PreVote:       true,
		CheckQuorum:   true,
		MaxInflight:   8,
		MaxEntries:    16,
		CheckTimeout:  20 * time.Second,
	}
}

// Result summarizes a run.
type Result struct {
	Seed            int64
	OpsOK           int
	OpsUnknown      int
	Linearizability porcupine.CheckResult
	SafetyViolation string // non-empty if an invariant broke
	LivenessFailure string // non-empty if ops did not finish after healing
	Elections       int    // distinct terms that had a leader
	MaxTerm         uint64
	Crashes         int
	Partitions      int
	SnapshotsSent   uint64
	Messages        int
	TraceHash       uint64 // identical for identical seeds
	SimMillis       int64
}

// OK reports whether the run passed every check.
func (r Result) OK() bool {
	return r.SafetyViolation == "" && r.LivenessFailure == "" && r.Linearizability == porcupine.Ok
}

func (r Result) String() string {
	return fmt.Sprintf("seed=%d ok=%d unknown=%d lin=%s elections=%d maxTerm=%d crashes=%d partitions=%d snaps=%d msgs=%d safety=%q liveness=%q",
		r.Seed, r.OpsOK, r.OpsUnknown, r.Linearizability, r.Elections, r.MaxTerm, r.Crashes, r.Partitions,
		r.SnapshotsSent, r.Messages, r.SafetyViolation, r.LivenessFailure)
}

// ---------------------------------------------------------------------------

var debugHook func(*sim)

type evKind uint8

const (
	evRaft evKind = iota
	evClientReq
	evClientResp
)

type event struct {
	at   int64
	seq  uint64
	kind evKind
	from raft.NodeID // for raft messages
	to   int         // node index (raft/req) or client index (resp)
	msg  raft.Message
	req  clientReq
	resp clientResp
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int)       { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x interface{}) { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() interface{} {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type clientReq struct {
	client int
	opID   int // index into history
	cmd    kv.Command
}

type clientResp struct {
	opID      int
	ok        bool
	notLeader bool
	hint      raft.NodeID
	result    kv.Result
}

type sim struct {
	opts  Options
	rng   *rand.Rand
	now   int64
	seq   uint64
	queue eventQueue
	nodes []*node

	group      []int // partition group per node; all 0 when healed
	partUntil  int64
	draining   bool
	clients    []*client
	history    []porcupine.Operation
	pendingOps int

	leaders   map[uint64]raft.NodeID
	appliedAt map[uint64]uint64 // index -> hash(term, data)
	violation string

	trace      uint64
	res        Result
	crashCount int
}

// Run executes one simulation.
func Run(opts Options) Result {
	s := &sim{
		opts:      opts,
		rng:       rand.New(rand.NewSource(opts.Seed)),
		leaders:   map[uint64]raft.NodeID{},
		appliedAt: map[uint64]uint64{},
		trace:     14695981039346656037,
	}
	s.res.Seed = opts.Seed
	s.group = make([]int, opts.Nodes)
	for i := 0; i < opts.Nodes; i++ {
		n := &node{s: s, idx: i, id: raft.NodeID(i + 1)}
		n.tickPeriod = opts.TickMillis - 1 + s.rng.Int63n(3)
		n.nextTick = s.rng.Int63n(opts.TickMillis) + 1
		n.start()
		s.nodes = append(s.nodes, n)
	}
	for i := 0; i < opts.Clients; i++ {
		s.clients = append(s.clients, &client{
			idx: i, clientID: uint64(i + 1), nextAt: s.rng.Int63n(50),
			guess: s.rng.Intn(opts.Nodes),
		})
	}
	s.loopSafe()
	s.finish()
	return s.res
}

// loopSafe turns an assertion panic inside Raft into a reported violation,
// so a broken configuration produces a result instead of killing the run.
func (s *sim) loopSafe() {
	defer func() {
		if p := recover(); p != nil {
			s.fail("panic: %v", p)
		}
	}()
	s.loop()
}

func (s *sim) hashIn(vals ...uint64) {
	for _, v := range vals {
		s.trace ^= v
		s.trace *= 1099511628211
	}
}

func (s *sim) push(e *event) {
	s.seq++
	e.seq = s.seq
	heap.Push(&s.queue, e)
}

func (s *sim) delay() int64 {
	if s.rng.Float64() < s.opts.SlowRate {
		return 1 + s.rng.Int63n(300)
	}
	return 1 + s.rng.Int63n(s.opts.MaxDelay)
}

func (s *sim) sendRaft(m raft.Message) {
	s.res.Messages++
	if s.rng.Float64() < s.opts.DropRate {
		return
	}
	to := int(m.To) - 1
	copies := 1
	if s.rng.Float64() < s.opts.DupRate {
		copies = 2
	}
	for c := 0; c < copies; c++ {
		s.push(&event{at: s.now + s.delay(), kind: evRaft, from: m.From, to: to, msg: m})
	}
}

func (s *sim) loop() {
	end := s.opts.Duration + s.opts.Drain
	for s.now = 0; s.now <= end; s.now++ {
		if !s.draining && s.now >= s.opts.Duration {
			s.startDrain()
		}
		if !s.draining {
			s.maybeFault()
		}
		// Ticks.
		for _, n := range s.nodes {
			if n.up && s.now >= n.nextTick {
				n.nextTick += n.tickPeriod
				n.core.Tick()
				n.process()
			}
		}
		// Deliveries due now.
		for s.queue.Len() > 0 && s.queue[0].at <= s.now {
			e := heap.Pop(&s.queue).(*event)
			s.deliver(e)
		}
		// Clients.
		for _, c := range s.clients {
			c.step(s)
		}
		if debugHook != nil {
			debugHook(s)
		}
		if s.violation != "" {
			break
		}
		if s.draining && s.pendingOps == 0 {
			break
		}
	}
	s.res.SimMillis = s.now
}

func (s *sim) deliver(e *event) {
	switch e.kind {
	case evRaft:
		n := s.nodes[e.to]
		if !n.up || s.group[e.to] != s.group[int(e.from)-1] {
			return
		}
		s.hashIn(uint64(e.msg.Type), uint64(e.msg.From), uint64(e.msg.To), e.msg.Term, e.msg.Index, uint64(s.now))
		n.core.Step(e.msg)
		n.process()
	case evClientReq:
		n := s.nodes[e.to]
		if !n.up {
			return
		}
		n.handleClient(e.req)
	case evClientResp:
		s.clients[e.to].receive(s, e.resp)
	}
}

func (s *sim) respond(client int, r clientResp) {
	if s.rng.Float64() < s.opts.DropRate {
		return
	}
	s.push(&event{at: s.now + s.delay(), kind: evClientResp, to: client, resp: r})
}

// ---------------------------------------------------------------------------
// Faults

func (s *sim) maybeFault() {
	if s.now%s.opts.FaultPeriod != 0 || s.now == 0 {
		return
	}
	if s.opts.Partitions && s.partUntil == 0 && s.rng.Float64() < 0.5 {
		s.partition()
	}
	if s.opts.Crashes && s.rng.Float64() < 0.5 {
		n := s.nodes[s.rng.Intn(len(s.nodes))]
		if n.up {
			n.crash()
			n.restartAt = s.now + 50 + s.rng.Int63n(1500)
		}
	}
	if s.partUntil != 0 && s.now >= s.partUntil {
		s.heal()
	}
	for _, n := range s.nodes {
		if !n.up && n.restartAt != 0 && s.now >= n.restartAt {
			n.start()
		}
	}
}

func (s *sim) partition() {
	s.res.Partitions++
	// Random split; often isolate the current leader to force elections.
	for i := range s.group {
		s.group[i] = s.rng.Intn(2)
	}
	if s.rng.Float64() < 0.5 {
		for i, n := range s.nodes {
			if n.up && n.core.IsLeader() {
				for j := range s.group {
					s.group[j] = 0
				}
				s.group[i] = 1
			}
		}
	}
	s.partUntil = s.now + 200 + s.rng.Int63n(2000)
}

func (s *sim) heal() {
	for i := range s.group {
		s.group[i] = 0
	}
	s.partUntil = 0
}

func (s *sim) startDrain() {
	s.draining = true
	s.heal()
	for _, n := range s.nodes {
		if !n.up {
			n.start()
		}
	}
}

// ---------------------------------------------------------------------------
// Invariants

func (s *sim) fail(format string, a ...interface{}) {
	if s.violation == "" {
		s.violation = fmt.Sprintf("t=%dms: ", s.now) + fmt.Sprintf(format, a...)
	}
}

func (s *sim) observeLeader(id raft.NodeID, term uint64) {
	if prev, ok := s.leaders[term]; ok && prev != id {
		s.fail("election safety: nodes %d and %d both leader in term %d", prev, id, term)
		return
	}
	s.leaders[term] = id
	if term > s.res.MaxTerm {
		s.res.MaxTerm = term
	}
}

func (s *sim) observeApply(id raft.NodeID, e raft.Entry) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d/", e.Term)
	h.Write(e.Data)
	sum := h.Sum64()
	if prev, ok := s.appliedAt[e.Index]; ok && prev != sum {
		s.fail("state machine safety: node %d applied a different entry at index %d", id, e.Index)
		return
	}
	s.appliedAt[e.Index] = sum
	s.hashIn(uint64(id), e.Index, sum)
}

func (s *sim) finish() {
	s.res.Elections = len(s.leaders)
	s.res.Crashes = s.crashCount
	s.res.TraceHash = s.trace
	s.res.SafetyViolation = s.violation
	for _, n := range s.nodes {
		if n.core != nil {
			s.res.SnapshotsSent += n.core.Status().Stats.SnapshotsSent
		}
	}
	for i := range s.history {
		if s.history[i].Return == 0 {
			s.history[i].Return = kv.UnknownReturn
			s.history[i].Output = kv.ModelOutput{Unknown: true}
			s.res.OpsUnknown++
		} else {
			s.res.OpsOK++
		}
	}
	if s.violation == "" && s.pendingOps > 0 {
		s.res.LivenessFailure = fmt.Sprintf("%d operations still pending %dms after the network healed", s.pendingOps, s.opts.Drain)
	}
	if s.violation != "" {
		s.res.Linearizability = "Skipped"
		return
	}
	s.res.Linearizability = kv.CheckHistory(s.history, s.opts.CheckTimeout, s.opts.VizPath)
}
