package server

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/Madhavan20906/RaftKV/client"
	"github.com/Madhavan20906/RaftKV/kv"
	pb "github.com/Madhavan20906/RaftKV/proto/raftkvpb"
	"github.com/Madhavan20906/RaftKV/raft"
)

type testCluster struct {
	t       *testing.T
	dir     string
	members map[raft.NodeID]string
	servers map[raft.NodeID]*Server
	pool    *client.Pool
}

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func newTestCluster(t *testing.T, n int) *testCluster {
	c := &testCluster{t: t, dir: t.TempDir(), members: map[raft.NodeID]string{}, servers: map[raft.NodeID]*Server{}, pool: client.NewPool()}
	for i := 1; i <= n; i++ {
		c.members[raft.NodeID(i)] = freeAddr(t)
	}
	for id := range c.members {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Stop()
		}
		c.pool.Close()
	})
	return c
}

func (c *testCluster) start(id raft.NodeID) {
	s, err := New(Config{
		ID: id, Cluster: c.members, Listen: c.members[id],
		DataDir:      filepath.Join(c.dir, fmt.Sprintf("n%d", id)),
		TickInterval: 5 * time.Millisecond, ElectionTick: 20, HeartbeatTick: 2,
		PreVote: true, CheckQuorum: true, SnapshotEvery: 200,
		Logger:  log.New(io.Discard, "", 0),
		OnFatal: func(err error) { c.t.Errorf("node %d fatal: %v", id, err) },
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.servers[id] = s
}

func (c *testCluster) stop(id raft.NodeID) {
	c.servers[id].Stop()
	delete(c.servers, id)
}

func (c *testCluster) client() *client.Client {
	addrs := make([]string, 0, len(c.members))
	for i := 1; i <= len(c.members); i++ {
		addrs = append(addrs, c.members[raft.NodeID(i)])
	}
	cl := client.New(c.pool, addrs)
	cl.Deadline = 10 * time.Second
	cl.AttemptTimeout = 500 * time.Millisecond
	return cl
}

func (c *testCluster) leader() raft.NodeID {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, s := range c.servers {
			if _, ok := s.Node().Leader(); ok {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return 0
}

func TestClusterBasic(t *testing.T) {
	c := newTestCluster(t, 3)
	cl := c.client()
	ctx := context.Background()
	if err := cl.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Append(ctx, "a", "2"); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := cl.Get(ctx, "a"); err != nil || !ok || v != "12" {
		t.Fatalf("get: %q %v %v", v, ok, err)
	}
	if ok, v, err := cl.CAS(ctx, "a", "nope", "3"); err != nil || ok || v != "12" {
		t.Fatalf("cas should fail: %v %q %v", ok, v, err)
	}
	if ok, v, err := cl.CAS(ctx, "a", "12", "3"); err != nil || !ok || v != "3" {
		t.Fatalf("cas should succeed: %v %q %v", ok, v, err)
	}
}

func TestClusterFailoverAndRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	cl := c.client()
	ctx := context.Background()
	for i := 0; i < 500; i++ {
		if err := cl.Append(ctx, "log", "x"); err != nil {
			t.Fatal(err)
		}
	}
	old := c.leader()
	c.stop(old)
	// Writes keep working on the remaining majority.
	for i := 0; i < 100; i++ {
		if err := cl.Append(ctx, "log", "y"); err != nil {
			t.Fatalf("write after failover: %v", err)
		}
	}
	if c.leader() == old {
		t.Fatal("old leader still leading")
	}
	// The old leader comes back from its disk (snapshot + WAL) and
	// catches up.
	c.start(old)
	want := 600
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.servers[old].mu.Lock()
		v, _ := c.servers[old].store.Get("log")
		c.servers[old].mu.Unlock()
		if len(v) == want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node has %d bytes, want %d", len(v), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if v, _, err := cl.Get(ctx, "log"); err != nil || len(v) != want {
		t.Fatalf("final read: len=%d err=%v", len(v), err)
	}
}

// TestRetryIsExactlyOnce sends the same (client, seq) twice, as a client
// would after a lost reply, and checks the append happened once.
func TestRetryIsExactlyOnce(t *testing.T) {
	c := newTestCluster(t, 3)
	cl := c.client()
	ctx := context.Background()
	if err := cl.Put(ctx, "k", ""); err != nil {
		t.Fatal(err)
	}
	lead := c.servers[c.leader()]
	for i := 0; i < 2; i++ {
		if _, err := lead.write(ctx, kv.OpAppend, wreq(42, 7, "k", "once")); err != nil {
			t.Fatal(err)
		}
	}
	if v, _, _ := cl.Get(ctx, "k"); v != "once" {
		t.Fatalf("duplicate append executed: %q", v)
	}
}

func wreq(client, seq uint64, k, v string) *pb.WriteRequest {
	return &pb.WriteRequest{ClientId: client, Seq: seq, Key: k, Value: v}
}
