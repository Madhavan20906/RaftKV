// Package server is a RaftKV node: a Raft node, the KV state machine and
// the gRPC services that expose them.
package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/Madhavan20906/RaftKV/kv"
	"github.com/Madhavan20906/RaftKV/metrics"
	"github.com/Madhavan20906/RaftKV/node"
	pb "github.com/Madhavan20906/RaftKV/proto/raftkvpb"
	"github.com/Madhavan20906/RaftKV/raft"
	"github.com/Madhavan20906/RaftKV/storage"
	"github.com/Madhavan20906/RaftKV/transport"
)

// Config configures a server.
type Config struct {
	ID raft.NodeID
	// Cluster maps every node ID to its client-facing address. Clients are
	// redirected to these addresses.
	Cluster map[raft.NodeID]string
	// PeerDial optionally overrides the address used to reach a peer for
	// Raft traffic (for example a toxiproxy in front of it).
	PeerDial map[raft.NodeID]string
	Listen   string
	DataDir  string

	TickInterval   time.Duration
	ElectionTick   int
	HeartbeatTick  int
	MaxInflight    int
	MaxBatch       int // proposals per Ready and entries per AppendEntries
	PreVote        bool
	CheckQuorum    bool
	LeaseRead      bool
	SnapshotEvery  uint64 // applied entries between snapshots
	NoSync         bool   // unsafe, for measuring fsync cost only
	FailAfterBytes int64  // fault injection: disk full after N bytes
	// UnsafeNoDedup drops the client ID from writes, which turns off the
	// session table: a retried write is applied again. It exists only to
	// show that the chaos test catches duplicated writes.
	UnsafeNoDedup bool
	// NetDelay delays every incoming Raft message (benchmarks only: it
	// emulates latency between machines).
	NetDelay time.Duration

	RequestTimeout time.Duration
	Logger         *log.Logger
	// OnFatal is called when the node must stop (disk error). Defaults to
	// log.Fatal, i.e. exit the process.
	OnFatal func(error)
}

type writeWaiter struct {
	term  uint64
	start time.Time
	ch    chan writeResult
}

type writeResult struct {
	res kv.Result
	err error
}

// Server is one RaftKV node.
type Server struct {
	pb.UnimplementedKVServer
	cfg  Config
	node *node.Node
	disk *storage.Disk
	tr   *transport.GRPC
	grpc *grpc.Server
	lis  net.Listener

	mu           sync.Mutex
	store        *kv.Store
	applied      uint64
	lastSnapshot uint64
	writes       map[uint64]writeWaiter
	readWaiters  map[uint64][]chan struct{}

	stopOnce  sync.Once
	applyDone chan struct{}
}

// New opens storage, recovers state and starts serving.
func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 3 * time.Second
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 10000
	}
	s := &Server{
		cfg:         cfg,
		store:       kv.NewStore(),
		writes:      map[uint64]writeWaiter{},
		readWaiters: map[uint64][]chan struct{}{},
		applyDone:   make(chan struct{}),
	}
	disk, st, err := storage.Open(cfg.DataDir, storage.Options{
		NoSync:         cfg.NoSync,
		FailAfterBytes: cfg.FailAfterBytes,
		OnSync:         func(d time.Duration) { metrics.FsyncSeconds.Observe(d.Seconds()) },
	})
	if err != nil {
		return nil, fmt.Errorf("open storage: %w", err)
	}
	s.disk = disk
	if st.Snapshot != nil {
		if err := s.store.Restore(st.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("restore snapshot: %w", err)
		}
		s.applied = st.Snapshot.Index
		s.lastSnapshot = st.Snapshot.Index
	}

	peers := make([]raft.NodeID, 0, len(cfg.Cluster))
	dial := map[raft.NodeID]string{}
	for id, addr := range cfg.Cluster {
		peers = append(peers, id)
		dial[id] = addr
		if a, ok := cfg.PeerDial[id]; ok {
			dial[id] = a
		}
	}
	s.tr = transport.NewGRPC(cfg.ID, dial, cfg.Logger)

	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, err
	}
	s.lis = lis

	onFatal := cfg.OnFatal
	if onFatal == nil {
		onFatal = func(err error) { cfg.Logger.Fatalf("raftkv: node %d stopping: %v", cfg.ID, err) }
	}
	s.node = node.Start(node.Config{
		Raft: raft.Config{
			ID:               cfg.ID,
			Peers:            peers,
			ElectionTick:     cfg.ElectionTick,
			HeartbeatTick:    cfg.HeartbeatTick,
			MaxInflight:      cfg.MaxInflight,
			MaxEntriesPerMsg: cfg.MaxBatch,
			PreVote:          cfg.PreVote,
			CheckQuorum:      cfg.CheckQuorum,
			LeaseRead:        cfg.LeaseRead,
		},
		TickInterval:     cfg.TickInterval,
		MaxProposalBatch: cfg.MaxBatch,
		Storage:          disk,
		Transport:        s.tr,
		OnSoftState:      s.onSoftState,
		OnFatal:          onFatal,
		Logger:           cfg.Logger,
	}, st)

	go s.applyLoop()

	s.grpc = grpc.NewServer(transport.ServerOptions()...)
	pb.RegisterKVServer(s.grpc, s)
	pb.RegisterRaftServer(s.grpc, &transport.Receiver{Self: cfg.ID, Step: s.node.Step, Delay: cfg.NetDelay})
	go func() {
		if err := s.grpc.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			cfg.Logger.Printf("grpc: %v", err)
		}
	}()
	return s, nil
}

// Addr returns the listening address.
func (s *Server) Addr() string { return s.lis.Addr().String() }

// Node exposes the Raft node (for tests and status).
func (s *Server) Node() *node.Node { return s.node }

// Stop shuts the server down (gracefully for tests; a real crash is kill -9).
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		s.grpc.Stop()
		s.node.Stop()
		s.tr.Close()
		<-s.applyDone
		s.disk.Close()
	})
}

// applyLoop applies committed entries to the store in log order and wakes
// the requests waiting on them.
func (s *Server) applyLoop() {
	defer close(s.applyDone)
	for {
		var a node.Apply
		select {
		case a = <-s.node.ApplyC():
		case <-s.node.Done():
			return
		}
		s.mu.Lock()
		if a.Snapshot != nil {
			if err := s.store.Restore(a.Snapshot.Data); err != nil {
				s.mu.Unlock()
				s.cfg.Logger.Fatalf("restore snapshot: %v", err)
			}
			s.applied = a.Snapshot.Index
			s.lastSnapshot = a.Snapshot.Index
			// Writes we were waiting on at or below the snapshot index were
			// replaced; we cannot tell their outcome from here.
			for idx, w := range s.writes {
				if idx <= s.applied {
					w.ch <- writeResult{err: node.ErrLeaderChanged}
					delete(s.writes, idx)
				}
			}
		}
		for _, e := range a.Entries {
			if e.Index <= s.applied {
				continue
			}
			s.applied = e.Index
			var res kv.Result
			if len(e.Data) > 0 {
				cmd, err := kv.DecodeCommand(e.Data)
				if err != nil {
					s.mu.Unlock()
					s.cfg.Logger.Fatalf("corrupt log entry %d: %v", e.Index, err)
				}
				res = s.store.Apply(cmd)
			}
			if w, ok := s.writes[e.Index]; ok {
				delete(s.writes, e.Index)
				if w.term == e.Term {
					metrics.CommitSeconds.Observe(time.Since(w.start).Seconds())
					w.ch <- writeResult{res: res}
				} else {
					// A different leader's entry took this slot.
					w.ch <- writeResult{err: node.ErrLeaderChanged}
				}
			}
		}
		for idx, chs := range s.readWaiters {
			if idx <= s.applied {
				for _, c := range chs {
					close(c)
				}
				delete(s.readWaiters, idx)
			}
		}
		metrics.AppliedIndex.Set(float64(s.applied))
		var snapData []byte
		snapIdx := s.applied
		if s.applied >= s.lastSnapshot+s.cfg.SnapshotEvery {
			snapData = s.store.Snapshot()
			s.lastSnapshot = s.applied
		}
		s.mu.Unlock()
		if snapData != nil {
			s.node.Compact(snapIdx, snapData)
		}
	}
}

func (s *Server) onSoftState(ss raft.SoftState) {
	if ss.Role == raft.Leader {
		return
	}
	// We are no longer leader: entries we proposed may or may not commit.
	// Fail the waiters so clients retry elsewhere; the session table makes
	// the retry safe.
	s.mu.Lock()
	for idx, w := range s.writes {
		w.ch <- writeResult{err: node.ErrLeaderChanged}
		delete(s.writes, idx)
	}
	s.mu.Unlock()
}

func (s *Server) header(code pb.Code, err error) *pb.Header {
	h := &pb.Header{Code: code, NodeId: uint64(s.cfg.ID)}
	if lead, _ := s.node.Leader(); lead != raft.None {
		h.LeaderId = uint64(lead)
		h.LeaderAddr = s.cfg.Cluster[lead]
	}
	if err != nil {
		h.Error = err.Error()
	}
	return h
}

func (s *Server) errHeader(err error) *pb.Header {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return s.header(pb.Code_NOT_LEADER, err)
	case errors.Is(err, node.ErrLeaderChanged), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled), errors.Is(err, node.ErrStopped):
		return s.header(pb.Code_UNAVAILABLE, err)
	default:
		return s.header(pb.Code_INTERNAL, err)
	}
}

// propose replicates a command and waits for its result.
func (s *Server) propose(ctx context.Context, cmd kv.Command) (kv.Result, error) {
	if _, isLeader := s.node.Leader(); !isLeader {
		return kv.Result{}, raft.ErrNotLeader
	}
	if cmd.ClientID != 0 {
		s.mu.Lock()
		res, dup := s.store.Duplicate(cmd.ClientID, cmd.Seq)
		s.mu.Unlock()
		if dup {
			return res, nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	ch := make(chan writeResult, 1)
	start := time.Now()
	err := s.node.Propose(ctx, cmd.Encode(), func(index, term uint64) {
		s.mu.Lock()
		s.writes[index] = writeWaiter{term: term, start: start, ch: ch}
		s.mu.Unlock()
	})
	if err != nil {
		return kv.Result{}, err
	}
	select {
	case r := <-ch:
		return r.res, r.err
	case <-ctx.Done():
		return kv.Result{}, ctx.Err()
	}
}

// linearizableRead waits until a read of local state is linearizable.
func (s *Server) linearizableRead(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	idx, err := s.node.ReadIndex(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.applied >= idx {
		s.mu.Unlock()
		return nil
	}
	c := make(chan struct{})
	s.readWaiters[idx] = append(s.readWaiters[idx], c)
	s.mu.Unlock()
	select {
	case <-c:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func observe(op string, start time.Time, h *pb.Header) {
	metrics.RequestSeconds.WithLabelValues(op, h.Code.String()).Observe(time.Since(start).Seconds())
}

// Get implements a linearizable read with ReadIndex (or through the log).
func (s *Server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	start := time.Now()
	resp := &pb.GetResponse{}
	defer func() { observe("get", start, resp.Header) }()
	if req.ViaLog {
		res, err := s.propose(ctx, kv.Command{Op: kv.OpGet, Key: req.Key})
		if err != nil {
			resp.Header = s.errHeader(err)
			return resp, nil
		}
		resp.Header, resp.Value, resp.Found = s.header(pb.Code_OK, nil), res.Value, res.Found
		return resp, nil
	}
	if err := s.linearizableRead(ctx); err != nil {
		resp.Header = s.errHeader(err)
		return resp, nil
	}
	s.mu.Lock()
	resp.Value, resp.Found = s.store.Get(req.Key)
	s.mu.Unlock()
	resp.Header = s.header(pb.Code_OK, nil)
	return resp, nil
}

func (s *Server) write(ctx context.Context, op kv.Op, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	start := time.Now()
	resp := &pb.WriteResponse{}
	cmd := kv.Command{Op: op, ClientID: req.ClientId, Seq: req.Seq, Key: req.Key, Value: req.Value}
	if s.cfg.UnsafeNoDedup {
		cmd.ClientID, cmd.Seq = 0, 0
	}
	_, err := s.propose(ctx, cmd)
	if err != nil {
		resp.Header = s.errHeader(err)
	} else {
		resp.Header = s.header(pb.Code_OK, nil)
	}
	observe(op.String(), start, resp.Header)
	return resp, nil
}

// Put sets a key.
func (s *Server) Put(ctx context.Context, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	return s.write(ctx, kv.OpPut, req)
}

// Append appends to a key.
func (s *Server) Append(ctx context.Context, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	return s.write(ctx, kv.OpAppend, req)
}

// CAS sets a key to value if it currently equals expected.
func (s *Server) CAS(ctx context.Context, req *pb.CASRequest) (*pb.CASResponse, error) {
	start := time.Now()
	resp := &pb.CASResponse{}
	res, err := s.propose(ctx, kv.Command{Op: kv.OpCAS, ClientID: req.ClientId, Seq: req.Seq,
		Key: req.Key, Expected: req.Expected, Value: req.Value})
	if err != nil {
		resp.Header = s.errHeader(err)
	} else {
		resp.Header, resp.Swapped, resp.Value = s.header(pb.Code_OK, nil), res.OK, res.Value
	}
	observe("cas", start, resp.Header)
	return resp, nil
}

// Status reports this node's view of the cluster.
func (s *Server) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	st := s.node.Status()
	s.mu.Lock()
	applied, keys := s.applied, s.store.Len()
	s.mu.Unlock()
	resp := &pb.StatusResponse{
		Header: s.header(pb.Code_OK, nil), Term: st.Term, Role: st.Role.String(),
		Commit: st.Commit, Applied: applied, LastIndex: st.LastIndex, SnapshotIndex: st.SnapIndex,
		Keys: uint64(keys),
	}
	for id, p := range st.Progress {
		resp.Peers = append(resp.Peers, &pb.PeerProgress{Id: uint64(id), Match: p.Match, Next: p.Next, State: p.State, Inflight: uint32(p.Inflight)})
	}
	return resp, nil
}
