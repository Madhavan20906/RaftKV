// Package launcher starts and kills raftkv-server processes on the local
// machine. The benchmark and chaos tools use it so every measurement runs
// against real processes talking gRPC over TCP, with real fsyncs.
package launcher

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Madhavan20906/RaftKV/client"
	"github.com/Madhavan20906/RaftKV/raft"
)

// Cluster is a set of local server processes.
type Cluster struct {
	Bin       string   // path to raftkv-server
	Dir       string   // data and logs go under here
	N         int      // number of nodes
	BasePort  int      // node i listens on BasePort+i
	ExtraArgs []string // passed to every server
	// PeerDial, if set, returns the --peer-dial value for node id.
	PeerDial func(id raft.NodeID) string
	// Env, if set, returns extra environment for node id's next start.
	Env func(id raft.NodeID) []string

	mu    sync.Mutex
	procs map[raft.NodeID]*exec.Cmd
	exits map[raft.NodeID]chan error
}

// ID returns the node IDs 1..N.
func (c *Cluster) IDs() []raft.NodeID {
	ids := make([]raft.NodeID, c.N)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	return ids
}

// Addr returns node id's client address.
func (c *Cluster) Addr(id raft.NodeID) string {
	return fmt.Sprintf("127.0.0.1:%d", c.BasePort+int(id))
}

// Addrs returns all client addresses in ID order.
func (c *Cluster) Addrs() []string {
	var out []string
	for _, id := range c.IDs() {
		out = append(out, c.Addr(id))
	}
	return out
}

func (c *Cluster) clusterFlag() string {
	var parts []string
	for _, id := range c.IDs() {
		parts = append(parts, fmt.Sprintf("%d=%s", id, c.Addr(id)))
	}
	return strings.Join(parts, ",")
}

// StartAll starts every node.
func (c *Cluster) StartAll() error {
	for _, id := range c.IDs() {
		if err := c.Start(id); err != nil {
			return err
		}
	}
	return nil
}

// Start starts node id (again).
func (c *Cluster) Start(id raft.NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.procs == nil {
		c.procs = map[raft.NodeID]*exec.Cmd{}
		c.exits = map[raft.NodeID]chan error{}
	}
	if _, running := c.procs[id]; running {
		return nil
	}
	data := filepath.Join(c.Dir, fmt.Sprintf("n%d", id))
	args := []string{
		"--id", fmt.Sprint(id), "--cluster", c.clusterFlag(), "--data", data,
		"--metrics", fmt.Sprintf("127.0.0.1:%d", c.BasePort+100+int(id)),
	}
	if c.PeerDial != nil {
		args = append(args, "--peer-dial", c.PeerDial(id))
	}
	args = append(args, c.ExtraArgs...)
	cmd := exec.Command(c.Bin, args...)
	logf, err := os.OpenFile(filepath.Join(c.Dir, fmt.Sprintf("n%d.log", id)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Env = os.Environ()
	if c.Env != nil {
		cmd.Env = append(cmd.Env, c.Env(id)...)
	}
	if err := cmd.Start(); err != nil {
		logf.Close()
		return err
	}
	exit := make(chan error, 1)
	go func() {
		exit <- cmd.Wait()
		logf.Close()
		c.mu.Lock()
		if c.procs[id] == cmd {
			delete(c.procs, id)
		}
		c.mu.Unlock()
	}()
	c.procs[id] = cmd
	c.exits[id] = exit
	return nil
}

// Kill sends SIGKILL to node id: no shutdown code runs, exactly like a
// power cut for the process (the OS page cache survives, which is why
// the chaos tests also inject disk faults).
func (c *Cluster) Kill(id raft.NodeID) {
	c.mu.Lock()
	cmd := c.procs[id]
	exit := c.exits[id]
	c.mu.Unlock()
	if cmd == nil {
		return
	}
	cmd.Process.Signal(syscall.SIGKILL)
	select {
	case <-exit:
	case <-time.After(5 * time.Second):
	}
}

// Running reports whether node id's process is alive.
func (c *Cluster) Running(id raft.NodeID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.procs[id]
	return ok
}

// StopAll kills every node.
func (c *Cluster) StopAll() {
	for _, id := range c.IDs() {
		c.Kill(id)
	}
}

// WaitLeader polls until some node reports being leader and returns it.
func (c *Cluster) WaitLeader(ctx context.Context, pool *client.Pool) (raft.NodeID, error) {
	cl := client.New(pool, c.Addrs())
	cl.AttemptTimeout = 200 * time.Millisecond
	for {
		for _, id := range c.IDs() {
			if !c.Running(id) {
				continue
			}
			st, err := cl.Status(ctx, c.Addr(id))
			if err == nil && st.Role == "leader" {
				return id, nil
			}
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
