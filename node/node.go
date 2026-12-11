// Package node runs a raft.Core for real: it owns the goroutine that
// ticks the core, feeds it messages and proposals, persists each Ready to
// disk, hands messages to the transport and committed entries to the
// application.
//
// All access to the core happens on one goroutine (run), so the core
// itself needs no locks.
package node

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Madhavan20906/RaftKV/metrics"
	"github.com/Madhavan20906/RaftKV/raft"
	"github.com/Madhavan20906/RaftKV/storage"
)

var (
	ErrStopped       = errors.New("node: stopped")
	ErrLeaderChanged = errors.New("node: leadership changed before the request finished")
)

// Transport delivers messages to peers. Send must not block.
type Transport interface {
	Send(msgs []raft.Message)
}

// Apply is one batch of work for the state machine, in log order.
type Apply struct {
	Snapshot *raft.Snapshot // restore this first, if set
	Entries  []raft.Entry
}

// Config configures a Node.
type Config struct {
	Raft         raft.Config
	TickInterval time.Duration
	// MaxProposalBatch caps how many queued proposals are folded into one
	// Ready (one fsync, one AppendEntries). 1 disables batching.
	MaxProposalBatch int
	Storage          *storage.Disk
	Transport        Transport
	// OnSoftState is called on the node goroutine whenever the leader,
	// role or term changes. It must not block.
	OnSoftState func(raft.SoftState)
	// OnFatal is called if the node cannot continue (a disk error). The
	// node has already stopped. Default: log.Fatal.
	OnFatal func(error)
	Logger  *log.Logger
}

type proposal struct {
	data     []byte
	register func(index, term uint64)
	errc     chan error
}

type readReq struct {
	resp chan readResp
}

type readResp struct {
	index uint64
	err   error
}

type compactReq struct {
	index uint64
	data  []byte
}

// Node is a running Raft peer.
type Node struct {
	cfg  Config
	core *raft.Core
	disk *storage.Disk

	recvc    chan raft.Message
	propc    chan proposal
	readc    chan readReq
	compactc chan compactReq
	statusc  chan chan raft.Status
	applyc   chan Apply
	stopc    chan struct{}
	done     chan struct{}

	nextRead uint64
	reads    map[uint64]readReq

	lead      atomic.Uint64
	leader    atomic.Bool
	term      atomic.Uint64
	stopped   atomic.Bool
	once      sync.Once
	lastSt    raft.Stats
	lastGauge time.Time
}

// Start recovers a node from the state on disk and starts its goroutine.
func Start(cfg Config, st storage.State) *Node {
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 10 * time.Millisecond
	}
	if cfg.MaxProposalBatch == 0 {
		cfg.MaxProposalBatch = 1024
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.OnFatal == nil {
		cfg.OnFatal = func(err error) { cfg.Logger.Fatalf("node: fatal: %v", err) }
	}
	if cfg.Raft.Rand == nil {
		cfg.Raft.Rand = rand.New(rand.NewSource(time.Now().UnixNano() + int64(cfg.Raft.ID)))
	}
	n := &Node{
		cfg:      cfg,
		disk:     cfg.Storage,
		core:     raft.NewCore(cfg.Raft, st.HardState, st.Snapshot, st.Entries),
		recvc:    make(chan raft.Message, 8192),
		propc:    make(chan proposal, 8192),
		readc:    make(chan readReq, 8192),
		compactc: make(chan compactReq, 4),
		statusc:  make(chan chan raft.Status),
		applyc:   make(chan Apply, 1024),
		stopc:    make(chan struct{}),
		done:     make(chan struct{}),
		reads:    map[uint64]readReq{},
	}
	go n.run()
	return n
}

// ApplyC returns the channel of committed work, in order. The application
// must drain it; the node blocks when it is full (back-pressure).
func (n *Node) ApplyC() <-chan Apply { return n.applyc }

// Step hands a message from a peer to the node. It never blocks; if the
// node is overloaded the message is dropped, which Raft tolerates.
func (n *Node) Step(m raft.Message) {
	select {
	case n.recvc <- m:
	default:
		metrics.MessagesDropped.Inc()
	}
}

// Propose submits a command. register is called on the node goroutine
// with the entry's index and term before the entry can possibly commit,
// so the caller can set up a waiter without racing the apply path.
func (n *Node) Propose(ctx context.Context, data []byte, register func(index, term uint64)) error {
	p := proposal{data: data, register: register, errc: make(chan error, 1)}
	select {
	case n.propc <- p:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
	select {
	case err := <-p.errc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
}

// ReadIndex returns an index such that serving a read from local state
// once that index is applied is linearizable.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	r := readReq{resp: make(chan readResp, 1)}
	select {
	case n.readc <- r:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.done:
		return 0, ErrStopped
	}
	select {
	case res := <-r.resp:
		return res.index, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.done:
		return 0, ErrStopped
	}
}

// Compact tells the node the application took a snapshot at index. It
// never blocks: if a compaction is already queued this one is skipped,
// which only means the log stays longer until the next snapshot.
func (n *Node) Compact(index uint64, data []byte) {
	select {
	case n.compactc <- compactReq{index, data}:
	default:
	}
}

// Status returns the core's status.
func (n *Node) Status() raft.Status {
	c := make(chan raft.Status, 1)
	select {
	case n.statusc <- c:
		return <-c
	case <-n.done:
		return raft.Status{}
	}
}

// Leader returns the leader this node knows of, and whether it is itself.
func (n *Node) Leader() (raft.NodeID, bool) {
	return raft.NodeID(n.lead.Load()), n.leader.Load()
}

// Term returns the current term.
func (n *Node) Term() uint64 { return n.term.Load() }

// Stop stops the node goroutine. It does not close storage.
func (n *Node) Stop() {
	n.once.Do(func() { close(n.stopc) })
	<-n.done
}

// Done is closed when the node goroutine exits.
func (n *Node) Done() <-chan struct{} { return n.done }

func (n *Node) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.core.Tick()
		case m := <-n.recvc:
			n.core.Step(m)
			// Drain whatever else arrived so one Ready covers it all.
			for i := 0; i < 256; i++ {
				select {
				case m := <-n.recvc:
					n.core.Step(m)
					continue
				default:
				}
				break
			}
		case p := <-n.propc:
			n.propose(p)
		case r := <-n.readc:
			n.read(r)
			for i := 0; i < 1024; i++ {
				select {
				case r := <-n.readc:
					n.read(r)
					continue
				default:
				}
				break
			}
		case c := <-n.compactc:
			n.compact(c)
		case c := <-n.statusc:
			c <- n.core.Status()
		case <-n.stopc:
			n.failReads(ErrStopped)
			return
		}
		if err := n.handleReady(); err != nil {
			n.stopped.Store(true)
			n.failReads(ErrStopped)
			go n.cfg.OnFatal(err)
			return
		}
	}
}

// propose folds queued proposals into one batch, up to MaxProposalBatch.
// This is request batching: one fsync and one AppendEntries carry many
// client writes.
func (n *Node) propose(first proposal) {
	batch := []proposal{first}
	for len(batch) < n.cfg.MaxProposalBatch {
		select {
		case p := <-n.propc:
			batch = append(batch, p)
			continue
		default:
		}
		break
	}
	datas := make([][]byte, len(batch))
	for i, p := range batch {
		datas[i] = p.data
	}
	idx, term, err := n.core.Propose(datas...)
	for i, p := range batch {
		if err == nil && p.register != nil {
			p.register(idx+uint64(i), term)
		}
		p.errc <- err
	}
}

func (n *Node) read(r readReq) {
	n.nextRead++
	id := n.nextRead
	if err := n.core.ReadIndex(id); err != nil {
		r.resp <- readResp{err: err}
		return
	}
	n.reads[id] = r
}

func (n *Node) failReads(err error) {
	for id, r := range n.reads {
		r.resp <- readResp{err: err}
		delete(n.reads, id)
	}
}

func (n *Node) compact(c compactReq) {
	snap, err := n.core.Compact(c.index, c.data)
	if err != nil {
		return
	}
	if err := n.disk.Compact(snap); err != nil {
		n.cfg.Logger.Printf("node: compaction failed: %v", err)
		go n.cfg.OnFatal(err)
		return
	}
	metrics.SnapshotsTaken.Inc()
}

// handleReady persists, sends and applies, strictly in that order.
func (n *Node) handleReady() error {
	for n.core.HasReady() {
		rd := n.core.Ready()

		// 1. Durability first. A vote or an AppendEntries acknowledgement
		// in rd.Messages is a promise that this state survives a crash.
		if rd.Snapshot != nil {
			if err := n.disk.InstallSnapshot(rd.Snapshot); err != nil {
				return err
			}
			metrics.SnapshotsInstalled.Inc()
		}
		if rd.HardState != nil || len(rd.Entries) > 0 {
			if err := n.disk.Save(rd.HardState, rd.Entries, rd.MustSync); err != nil {
				return err
			}
			if len(rd.Entries) > 0 {
				metrics.ReadyBatchEntries.Observe(float64(len(rd.Entries)))
			}
		}

		// 2. Then talk.
		if len(rd.Messages) > 0 {
			for _, m := range rd.Messages {
				metrics.MessagesSent.WithLabelValues(m.Type.String()).Inc()
			}
			n.cfg.Transport.Send(rd.Messages)
		}

		if rd.SoftState != nil {
			n.onSoftState(*rd.SoftState)
		}

		// 3. Then apply. Blocks if the application is behind.
		if rd.Snapshot != nil || len(rd.Committed) > 0 {
			select {
			case n.applyc <- Apply{Snapshot: rd.Snapshot, Entries: rd.Committed}:
			case <-n.stopc:
				return nil
			}
		}

		for _, rs := range rd.ReadStates {
			if r, ok := n.reads[rs.RequestID]; ok {
				delete(n.reads, rs.RequestID)
				r.resp <- readResp{index: rs.Index}
			}
		}
	}
	n.updateGauges()
	return nil
}

func (n *Node) onSoftState(ss raft.SoftState) {
	if raft.NodeID(n.lead.Load()) != ss.Lead {
		metrics.LeaderChanges.Inc()
	}
	n.lead.Store(uint64(ss.Lead))
	n.leader.Store(ss.Role == raft.Leader)
	n.term.Store(ss.Term)
	if ss.Role != raft.Leader {
		// Reads waiting for a heartbeat round can no longer be confirmed.
		n.failReads(ErrLeaderChanged)
	}
	metrics.Term.Set(float64(ss.Term))
	metrics.LeaderID.Set(float64(ss.Lead))
	if ss.Role == raft.Leader {
		metrics.IsLeader.Set(1)
	} else {
		metrics.IsLeader.Set(0)
	}
	if n.cfg.OnSoftState != nil {
		n.cfg.OnSoftState(ss)
	}
}

func (n *Node) updateGauges() {
	if time.Since(n.lastGauge) < 100*time.Millisecond {
		return
	}
	n.lastGauge = time.Now()
	st := n.core.Status()
	metrics.CommitIndex.Set(float64(st.Commit))
	metrics.LogEntries.Set(float64(st.LastIndex - st.SnapIndex))
	metrics.LogBytes.Set(float64(st.LogBytes))
	if d := st.Stats.ElectionsStarted - n.lastSt.ElectionsStarted; d > 0 {
		metrics.ElectionsStarted.Add(float64(d))
	}
	if d := st.Stats.ReadIndexRounds - n.lastSt.ReadIndexRounds; d > 0 {
		metrics.ReadIndexRounds.Add(float64(d))
	}
	if d := st.Stats.ReadIndexLeases - n.lastSt.ReadIndexLeases; d > 0 {
		metrics.ReadIndexLeases.Add(float64(d))
	}
	n.lastSt = st.Stats
}
