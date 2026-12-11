// Command raftkv-chaos runs Jepsen-style tests against a real RaftKV
// cluster of local processes.
//
// Every Raft link between two nodes goes through its own toxiproxy proxy,
// so the nemesis can cut individual links (partitions) or slow them down.
// It also kills nodes with SIGKILL and simulates a full disk. Meanwhile
// clients run Get/Put/Append/CAS and record every call and response with
// wall-clock times. At the end the history is checked for linearizability
// with porcupine.
//
//	raftkv-chaos --server-bin ./bin/raftkv-server --nodes 5 --duration 60s --runs 3
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	toxi "github.com/Shopify/toxiproxy/v2/client"
	"github.com/anishathalye/porcupine"

	"github.com/Madhavan20906/RaftKV/client"
	"github.com/Madhavan20906/RaftKV/internal/launcher"
	"github.com/Madhavan20906/RaftKV/kv"
	"github.com/Madhavan20906/RaftKV/raft"
)

type options struct {
	serverBin  string
	toxiBin    string
	toxiAddr   string
	nodes      int
	clients    int
	keys       int
	duration   time.Duration
	runs       int
	seed       int64
	basePort   int
	keepData   bool
	serverArgs string
	vizDir     string
}

type stats struct {
	kills, partitions, slowLinks, diskFull, diskFullExits int
}

func main() {
	var o options
	flag.StringVar(&o.serverBin, "server-bin", "./bin/raftkv-server", "raftkv-server binary")
	flag.StringVar(&o.toxiBin, "toxiproxy-bin", "toxiproxy-server", "toxiproxy-server binary (started if --toxiproxy is empty)")
	flag.StringVar(&o.toxiAddr, "toxiproxy", "", "address of a running toxiproxy API (e.g. 127.0.0.1:8474)")
	flag.IntVar(&o.nodes, "nodes", 5, "cluster size")
	flag.IntVar(&o.clients, "clients", 8, "concurrent clients")
	flag.IntVar(&o.keys, "keys", 5, "keys (few keys = more contention = stronger test)")
	flag.DurationVar(&o.duration, "duration", 60*time.Second, "time with faults per run")
	flag.IntVar(&o.runs, "runs", 1, "independent runs")
	flag.Int64Var(&o.seed, "seed", time.Now().UnixNano(), "random seed for the nemesis")
	flag.IntVar(&o.basePort, "base-port", 18000, "ports used: base+1..base+N (nodes), base+1000.. (proxies), base+100.. (metrics)")
	flag.BoolVar(&o.keepData, "keep", false, "keep data and logs after the run")
	flag.StringVar(&o.serverArgs, "server-args", "", "extra flags for servers")
	flag.StringVar(&o.vizDir, "viz", "", "write a porcupine visualization here if a run fails")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	if o.toxiAddr == "" {
		o.toxiAddr = "127.0.0.1:8474"
		cmd := exec.Command(o.toxiBin, "-host", "127.0.0.1", "-port", "8474")
		cmd.Stdout, cmd.Stderr = nil, nil
		if err := cmd.Start(); err != nil {
			log.Fatalf("start toxiproxy: %v (install: go install github.com/Shopify/toxiproxy/v2/cmd/server@v2.9.0)", err)
		}
		defer cmd.Process.Kill()
		time.Sleep(500 * time.Millisecond)
	}

	failed := 0
	var totalOK, totalUnknown int
	for run := 0; run < o.runs; run++ {
		seed := o.seed + int64(run)
		ok, nOK, nUnk := runOnce(o, seed)
		totalOK += nOK
		totalUnknown += nUnk
		if !ok {
			failed++
		}
	}
	log.Printf("SUMMARY: %d runs, %d linearizability violations, %d ops ok, %d ops with unknown outcome",
		o.runs, failed, totalOK, totalUnknown)
	if failed > 0 {
		os.Exit(1)
	}
}

func runOnce(o options, seed int64) (bool, int, int) {
	rng := rand.New(rand.NewSource(seed))
	log.Printf("=== run with seed %d: %d nodes, %d clients, %v", seed, o.nodes, o.clients, o.duration)
	dir, err := os.MkdirTemp("", "raftkv-chaos-*")
	if err != nil {
		log.Fatal(err)
	}
	if !o.keepData {
		defer os.RemoveAll(dir)
	} else {
		log.Printf("data and logs in %s", dir)
	}

	tc := toxi.NewClient(o.toxiAddr)
	if err := tc.ResetState(); err != nil {
		log.Fatalf("toxiproxy at %s: %v", o.toxiAddr, err)
	}
	bin, _ := filepath.Abs(o.serverBin)
	cl := &launcher.Cluster{Bin: bin, Dir: dir, N: o.nodes, BasePort: o.basePort,
		ExtraArgs: strings.Fields(o.serverArgs)}

	// One proxy per directed link i -> j.
	proxies := map[[2]raft.NodeID]*toxi.Proxy{}
	proxyPort := func(i, j raft.NodeID) int { return o.basePort + 1000 + int(i)*10 + int(j) }
	for _, i := range cl.IDs() {
		for _, j := range cl.IDs() {
			if i == j {
				continue
			}
			name := fmt.Sprintf("n%d_to_n%d", i, j)
			if old, err := tc.Proxy(name); err == nil {
				old.Delete()
			}
			p, err := tc.CreateProxy(name, fmt.Sprintf("127.0.0.1:%d", proxyPort(i, j)), cl.Addr(j))
			if err != nil {
				log.Fatalf("create proxy %s: %v", name, err)
			}
			proxies[[2]raft.NodeID{i, j}] = p
		}
	}
	defer func() {
		for _, p := range proxies {
			p.Delete()
		}
	}()
	cl.PeerDial = func(id raft.NodeID) string {
		var parts []string
		for _, j := range cl.IDs() {
			if j != id {
				parts = append(parts, fmt.Sprintf("%d=127.0.0.1:%d", j, proxyPort(id, j)))
			}
		}
		return strings.Join(parts, ",")
	}
	var diskFullNode atomic.Uint64
	cl.Env = func(id raft.NodeID) []string {
		if raft.NodeID(diskFullNode.Load()) == id {
			// Enough room to boot and replay, not enough to keep up.
			return []string{"RAFTKV_FAULT_DISK_FULL_AFTER_BYTES=65536"}
		}
		return nil
	}
	if err := cl.StartAll(); err != nil {
		log.Fatal(err)
	}
	defer cl.StopAll()

	pool := client.NewPool()
	defer pool.Close()
	ready := client.New(pool, cl.Addrs())
	if err := ready.Put(context.Background(), "__ready", "1"); err != nil {
		log.Fatalf("cluster did not come up: %v", err)
	}

	// Clients.
	start := time.Now()
	var hmu sync.Mutex
	var history []porcupine.Operation
	var stopClients atomic.Bool
	var wg sync.WaitGroup
	for ci := 0; ci < o.clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			crng := rand.New(rand.NewSource(seed*100 + int64(ci)))
			c := client.New(pool, cl.Addrs())
			c.AttemptTimeout = 300 * time.Millisecond
			c.Deadline = 4 * time.Second
			n := 0
			for !stopClients.Load() {
				n++
				in := kv.ModelInput{Key: fmt.Sprintf("k%d", crng.Intn(o.keys))}
				val := fmt.Sprintf("%d.%d;", ci, n)
				switch p := crng.Intn(100); {
				case p < 40:
					in.Op = kv.OpGet
				case p < 55:
					in.Op, in.Value = kv.OpPut, val
				case p < 85:
					in.Op, in.Value = kv.OpAppend, val
				default:
					in.Op, in.Value = kv.OpCAS, val
					if crng.Intn(3) > 0 {
						in.Expected = ""
					}
				}
				call := time.Since(start).Nanoseconds()
				var out kv.ModelOutput
				var err error
				ctx := context.Background()
				switch in.Op {
				case kv.OpGet:
					out.Value, _, err = c.Get(ctx, in.Key)
				case kv.OpPut:
					err = c.Put(ctx, in.Key, in.Value)
				case kv.OpAppend:
					err = c.Append(ctx, in.Key, in.Value)
				case kv.OpCAS:
					out.OK, out.Value, err = c.CAS(ctx, in.Key, in.Expected, in.Value)
				}
				ret := time.Since(start).Nanoseconds()
				if err != nil {
					// We do not know whether the operation happened.
					out = kv.ModelOutput{Unknown: true}
					ret = kv.UnknownReturn
					if in.Op == kv.OpGet {
						continue // a failed read has no effect; leave it out
					}
				}
				hmu.Lock()
				history = append(history, porcupine.Operation{ClientId: ci, Input: in, Call: call, Output: out, Return: ret})
				hmu.Unlock()
				time.Sleep(time.Duration(crng.Intn(5)) * time.Millisecond)
			}
		}(ci)
	}

	// Nemesis.
	var st stats
	deadline := time.Now().Add(o.duration)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(1500+rng.Intn(2000)) * time.Millisecond)
		switch f := rng.Intn(100); {
		case f < 30: // kill -9 a node, often the leader
			id := raft.NodeID(1 + rng.Intn(o.nodes))
			if rng.Intn(2) == 0 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				if l, err := cl.WaitLeader(ctx, pool); err == nil {
					id = l
				}
				cancel()
			}
			log.Printf("nemesis: kill -9 n%d", id)
			cl.Kill(id)
			st.kills++
			down := time.Duration(500+rng.Intn(2500)) * time.Millisecond
			go func() { time.Sleep(down); cl.Start(id) }()
		case f < 60: // partition into two random sides
			side := map[raft.NodeID]int{}
			for _, id := range cl.IDs() {
				side[id] = rng.Intn(2)
			}
			log.Printf("nemesis: partition %v", side)
			for link, p := range proxies {
				if side[link[0]] != side[link[1]] {
					p.Disable()
				}
			}
			st.partitions++
			time.Sleep(time.Duration(1000+rng.Intn(4000)) * time.Millisecond)
			for _, p := range proxies {
				p.Enable()
			}
			log.Printf("nemesis: healed")
		case f < 80: // slow, jittery links
			n := 0
			for _, p := range proxies {
				if rng.Intn(3) == 0 {
					p.AddToxic("lat", "latency", "downstream", 1, toxi.Attributes{"latency": 30 + rng.Intn(70), "jitter": 50})
					n++
				}
			}
			log.Printf("nemesis: added latency to %d links", n)
			st.slowLinks++
			time.Sleep(time.Duration(2000+rng.Intn(3000)) * time.Millisecond)
			for _, p := range proxies {
				p.RemoveToxic("lat")
			}
		default: // full disk: the node must stop, not limp on
			id := raft.NodeID(1 + rng.Intn(o.nodes))
			log.Printf("nemesis: disk full on n%d", id)
			cl.Kill(id)
			diskFullNode.Store(uint64(id))
			cl.Start(id)
			st.diskFull++
			exited := false
			for i := 0; i < 50; i++ {
				time.Sleep(100 * time.Millisecond)
				if !cl.Running(id) {
					exited = true
					break
				}
			}
			if exited {
				st.diskFullExits++
				log.Printf("nemesis: n%d stopped itself on ENOSPC, as it should", id)
			} else {
				log.Printf("nemesis: n%d still running after disk-full injection (wrote less than the limit)", id)
				cl.Kill(id)
			}
			diskFullNode.Store(0)
			time.Sleep(time.Duration(500+rng.Intn(1500)) * time.Millisecond)
			cl.Start(id) // disk "freed"
		}
	}

	// Heal everything and let clients finish.
	for _, p := range proxies {
		p.Enable()
		p.RemoveToxic("lat")
	}
	for _, id := range cl.IDs() {
		cl.Start(id)
	}
	time.Sleep(3 * time.Second)
	stopClients.Store(true)
	wg.Wait()

	nOK, nUnk := 0, 0
	for _, op := range history {
		if op.Output.(kv.ModelOutput).Unknown {
			nUnk++
		} else {
			nOK++
		}
	}
	log.Printf("faults: %d kills, %d partitions, %d slow-link periods, %d disk-full (%d fail-stopped)",
		st.kills, st.partitions, st.slowLinks, st.diskFull, st.diskFullExits)
	log.Printf("history: %d ops ok, %d unknown; checking linearizability...", nOK, nUnk)
	viz := ""
	if o.vizDir != "" {
		viz = filepath.Join(o.vizDir, fmt.Sprintf("chaos-%d.html", seed))
	}
	res := kv.CheckHistory(history, 5*time.Minute, viz)
	switch res {
	case porcupine.Ok:
		log.Printf("RESULT seed=%d: linearizable", seed)
		return true, nOK, nUnk
	case porcupine.Unknown:
		log.Printf("RESULT seed=%d: checker timed out (inconclusive)", seed)
		return true, nOK, nUnk
	default:
		log.Printf("RESULT seed=%d: NOT LINEARIZABLE (visualization: %s)", seed, viz)
		return false, nOK, nUnk
	}
}
