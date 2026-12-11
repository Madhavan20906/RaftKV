// Package transport carries Raft messages between nodes over gRPC.
//
// For every peer there is one goroutine that owns a client stream to that
// peer and a bounded queue. Send never blocks: if a peer is slow or down,
// its queue fills and further messages to it are dropped. Raft is designed
// for lossy networks, so dropping is always safe; blocking the Raft loop
// on one bad peer would not be.
package transport

import (
	"context"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Madhavan20906/RaftKV/metrics"
	pb "github.com/Madhavan20906/RaftKV/proto/raftkvpb"
	"github.com/Madhavan20906/RaftKV/raft"
)

const (
	queueSize   = 4096
	maxBatch    = 256
	maxMsgBytes = 512 << 20
)

// GRPC is a Transport that sends to peers over gRPC streams.
type GRPC struct {
	self   raft.NodeID
	peers  map[raft.NodeID]*peer
	logger *log.Logger
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type peer struct {
	id   raft.NodeID
	addr string
	q    chan raft.Message
}

// NewGRPC starts one sender per peer. addrs maps peer IDs to the address
// to dial (which may be a proxy, as in the chaos setup).
func NewGRPC(self raft.NodeID, addrs map[raft.NodeID]string, logger *log.Logger) *GRPC {
	ctx, cancel := context.WithCancel(context.Background())
	t := &GRPC{self: self, peers: map[raft.NodeID]*peer{}, logger: logger, ctx: ctx, cancel: cancel}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		p := &peer{id: id, addr: addr, q: make(chan raft.Message, queueSize)}
		t.peers[id] = p
		t.wg.Add(1)
		go t.runPeer(p)
	}
	return t
}

// Send queues messages for their peers without blocking.
func (t *GRPC) Send(msgs []raft.Message) {
	for _, m := range msgs {
		p, ok := t.peers[m.To]
		if !ok {
			continue
		}
		select {
		case p.q <- m:
		default:
			metrics.MessagesDropped.Inc()
		}
	}
}

// Close stops all senders.
func (t *GRPC) Close() {
	t.cancel()
	t.wg.Wait()
}

func (t *GRPC) runPeer(p *peer) {
	defer t.wg.Done()
	backoff := 20 * time.Millisecond
	for t.ctx.Err() == nil {
		err := t.stream(p)
		if t.ctx.Err() != nil {
			return
		}
		if err != nil {
			t.logger.Printf("transport: peer %d (%s): %v; reconnecting", p.id, p.addr, err)
		}
		// While disconnected, drop what is queued: it is stale by the
		// time we reconnect and Raft will resend what matters.
		drain(p.q)
		select {
		case <-time.After(backoff):
		case <-t.ctx.Done():
			return
		}
		backoff = min(backoff*2, time.Second)
	}
}

func drain(q chan raft.Message) {
	for {
		select {
		case <-q:
			metrics.MessagesDropped.Inc()
		default:
			return
		}
	}
}

func (t *GRPC) stream(p *peer) error {
	conn, err := grpc.NewClient(p.addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMsgBytes)))
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	st, err := pb.NewRaftClient(conn).Stream(ctx)
	if err != nil {
		return err
	}
	batch := &pb.MessageBatch{}
	for {
		select {
		case m := <-p.q:
			batch.Messages = append(batch.Messages[:0], ToProto(m))
			for len(batch.Messages) < maxBatch {
				select {
				case m := <-p.q:
					batch.Messages = append(batch.Messages, ToProto(m))
					continue
				default:
				}
				break
			}
			if err := st.Send(batch); err != nil {
				return err
			}
		case <-t.ctx.Done():
			st.CloseAndRecv()
			return nil
		}
	}
}

// Receiver is the server side: it passes every message to step.
type Receiver struct {
	pb.UnimplementedRaftServer
	Self raft.NodeID
	Step func(raft.Message)
	// Delay holds every incoming message for this long before stepping it,
	// in arrival order. It emulates network latency between nodes for
	// benchmarks; leave it zero in real use.
	Delay time.Duration
}

type delayed struct {
	at time.Time
	m  raft.Message
}

// Stream implements pb.RaftServer.
func (r *Receiver) Stream(st pb.Raft_StreamServer) error {
	step := r.Step
	if r.Delay > 0 {
		line := make(chan delayed, 1<<16)
		defer close(line)
		go func() {
			for d := range line {
				time.Sleep(time.Until(d.at))
				r.Step(d.m)
			}
		}()
		step = func(m raft.Message) { line <- delayed{time.Now().Add(r.Delay), m} }
	}
	for {
		b, err := st.Recv()
		if err != nil {
			return err
		}
		for _, pm := range b.Messages {
			m := FromProto(pm)
			if m.To == r.Self {
				step(m)
			}
		}
	}
}

// ServerOptions returns gRPC server options sized for snapshots.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(maxMsgBytes), grpc.MaxSendMsgSize(maxMsgBytes)}
}

// ToProto converts a Raft message to its wire form.
func ToProto(m raft.Message) *pb.RaftMessage {
	pm := &pb.RaftMessage{
		Type: uint32(m.Type), From: uint64(m.From), To: uint64(m.To), Term: m.Term,
		LogIndex: m.LogIndex, LogTerm: m.LogTerm, Commit: m.Commit, Index: m.Index,
		Reject: m.Reject, RejectHint: m.RejectHint, HintTerm: m.HintTerm,
		Context: m.Context, LeaseTick: m.LeaseTick,
	}
	if len(m.Entries) > 0 {
		pm.Entries = make([]*pb.Entry, len(m.Entries))
		for i, e := range m.Entries {
			pm.Entries[i] = &pb.Entry{Term: e.Term, Index: e.Index, Data: e.Data}
		}
	}
	if m.Snapshot != nil {
		pm.Snapshot = &pb.Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Data: m.Snapshot.Data}
	}
	return pm
}

// FromProto converts a wire message back.
func FromProto(pm *pb.RaftMessage) raft.Message {
	m := raft.Message{
		Type: raft.MsgType(pm.Type), From: raft.NodeID(pm.From), To: raft.NodeID(pm.To), Term: pm.Term,
		LogIndex: pm.LogIndex, LogTerm: pm.LogTerm, Commit: pm.Commit, Index: pm.Index,
		Reject: pm.Reject, RejectHint: pm.RejectHint, HintTerm: pm.HintTerm,
		Context: pm.Context, LeaseTick: pm.LeaseTick,
	}
	if len(pm.Entries) > 0 {
		m.Entries = make([]raft.Entry, len(pm.Entries))
		for i, e := range pm.Entries {
			m.Entries[i] = raft.Entry{Term: e.Term, Index: e.Index, Data: e.Data}
		}
	}
	if pm.Snapshot != nil {
		m.Snapshot = &raft.Snapshot{Index: pm.Snapshot.Index, Term: pm.Snapshot.Term, Data: pm.Snapshot.Data}
	}
	return m
}
