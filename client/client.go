// Package client is the RaftKV client library.
//
// A Client finds the leader, follows redirects and retries on failure.
// Every write carries the client's ID and a per-request sequence number;
// a retry reuses the same number, so the cluster executes each write
// exactly once even when the leader changes while the request is in
// flight. A Client must not be used by several goroutines at once (create
// one per goroutine; each gets its own ID).
package client

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Madhavan20906/RaftKV/proto/raftkvpb"
)

// ErrTimeout is returned when no server answered within the deadline.
var ErrTimeout = errors.New("client: no answer before the deadline")

// Pool shares gRPC connections between clients.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewPool returns an empty connection pool.
func NewPool() *Pool { return &Pool{conns: map[string]*grpc.ClientConn{}} }

func (p *Pool) get(addr string) (pb.KVClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return pb.NewKVClient(c), nil
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = c
	return pb.NewKVClient(c), nil
}

// Close closes all connections.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = map[string]*grpc.ClientConn{}
}

// Client talks to one RaftKV cluster.
type Client struct {
	pool     *Pool
	addrs    []string
	leader   string
	next     int
	clientID uint64
	seq      uint64

	// AttemptTimeout bounds one RPC to one server.
	AttemptTimeout time.Duration
	// Deadline bounds a whole operation including retries.
	Deadline time.Duration
}

// New creates a client for the given server addresses.
func New(pool *Pool, addrs []string) *Client {
	var b [8]byte
	crand.Read(b[:])
	id := binary.LittleEndian.Uint64(b[:]) | 1
	return &Client{pool: pool, addrs: addrs, clientID: id,
		AttemptTimeout: 1 * time.Second, Deadline: 30 * time.Second}
}

// ID returns the client's ID.
func (c *Client) ID() uint64 { return c.clientID }

func (c *Client) target() string {
	if c.leader != "" {
		return c.leader
	}
	a := c.addrs[c.next%len(c.addrs)]
	return a
}

// rotate forgets the leader and moves to the next address.
func (c *Client) rotate() {
	c.leader = ""
	c.next++
}

// do runs call against servers until one returns OK or the deadline
// passes. call returns the response header.
func (c *Client) do(ctx context.Context, call func(context.Context, pb.KVClient) (*pb.Header, error)) error {
	ctx, cancel := context.WithTimeout(ctx, c.Deadline)
	defer cancel()
	backoff := 5 * time.Millisecond
	for {
		addr := c.target()
		kvc, err := c.pool.get(addr)
		if err != nil {
			return err
		}
		actx, acancel := context.WithTimeout(ctx, c.AttemptTimeout)
		h, err := call(actx, kvc)
		acancel()
		switch {
		case err == nil && h.Code == pb.Code_OK:
			c.leader = addr
			return nil
		case err == nil && h.Code == pb.Code_NOT_LEADER && h.LeaderAddr != "" && h.LeaderAddr != addr:
			c.leader = h.LeaderAddr
			continue // redirect right away
		case err == nil && h.Code == pb.Code_INTERNAL:
			return fmt.Errorf("server %s: %s", addr, h.Error)
		default:
			c.rotate()
		}
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 200*time.Millisecond)
	}
}

// Get returns the value of key and whether it exists. Reads are
// linearizable (ReadIndex on the leader).
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	var resp *pb.GetResponse
	err := c.do(ctx, func(ctx context.Context, k pb.KVClient) (*pb.Header, error) {
		r, err := k.Get(ctx, &pb.GetRequest{Key: key})
		if err != nil {
			return nil, err
		}
		resp = r
		return r.Header, nil
	})
	if err != nil {
		return "", false, err
	}
	return resp.Value, resp.Found, nil
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	c.seq++
	req := &pb.WriteRequest{ClientId: c.clientID, Seq: c.seq, Key: key, Value: value}
	return c.do(ctx, func(ctx context.Context, k pb.KVClient) (*pb.Header, error) {
		r, err := k.Put(ctx, req)
		if err != nil {
			return nil, err
		}
		return r.Header, nil
	})
}

// Append appends value to key.
func (c *Client) Append(ctx context.Context, key, value string) error {
	c.seq++
	req := &pb.WriteRequest{ClientId: c.clientID, Seq: c.seq, Key: key, Value: value}
	return c.do(ctx, func(ctx context.Context, k pb.KVClient) (*pb.Header, error) {
		r, err := k.Append(ctx, req)
		if err != nil {
			return nil, err
		}
		return r.Header, nil
	})
}

// CAS sets key to value if its current value equals expected (a missing
// key counts as ""). It returns whether it swapped and the value after.
func (c *Client) CAS(ctx context.Context, key, expected, value string) (bool, string, error) {
	c.seq++
	req := &pb.CASRequest{ClientId: c.clientID, Seq: c.seq, Key: key, Expected: expected, Value: value}
	var resp *pb.CASResponse
	err := c.do(ctx, func(ctx context.Context, k pb.KVClient) (*pb.Header, error) {
		r, err := k.CAS(ctx, req)
		if err != nil {
			return nil, err
		}
		resp = r
		return r.Header, nil
	})
	if err != nil {
		return false, "", err
	}
	return resp.Swapped, resp.Value, nil
}

// Status asks one specific server for its status.
func (c *Client) Status(ctx context.Context, addr string) (*pb.StatusResponse, error) {
	k, err := c.pool.get(addr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
	defer cancel()
	return k.Status(ctx, &pb.StatusRequest{})
}
