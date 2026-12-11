// Command raftkv-bench measures throughput and latency of a RaftKV
// cluster, and leader failover time.
//
// Against a running cluster:
//
//	raftkv-bench --servers a,b,c --clients 64 --duration 20s
//
// Or let it start a local cluster of real processes first:
//
//	raftkv-bench --spawn 5 --server-bin ./bin/raftkv-server
//	raftkv-bench --spawn 3 --server-args "--max-inflight=1 --max-batch=1"
//	raftkv-bench --spawn 3 --mode failover --runs 20
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Madhavan20906/RaftKV/client"
	"github.com/Madhavan20906/RaftKV/internal/launcher"
)

type result struct {
	Label      string  `json:"label,omitempty"`
	Mode       string  `json:"mode"`
	Nodes      int     `json:"nodes,omitempty"`
	ServerArgs string  `json:"server_args,omitempty"`
	Clients    int     `json:"clients,omitempty"`
	ValueSize  int     `json:"value_size,omitempty"`
	ReadRatio  float64 `json:"read_ratio"`
	Seconds    float64 `json:"seconds,omitempty"`
	Ops        int64   `json:"ops,omitempty"`
	Errors     int64   `json:"errors"`
	OpsPerSec  float64 `json:"ops_per_sec,omitempty"`
	P50ms      float64 `json:"p50_ms"`
	P99ms      float64 `json:"p99_ms"`
	P999ms     float64 `json:"p999_ms,omitempty"`
	MaxMs      float64 `json:"max_ms"`
	Runs       int     `json:"runs,omitempty"`
	MinMs      float64 `json:"min_ms,omitempty"`
	// Failover mode: time from kill to a new leader being reported.
	ElectP50ms float64 `json:"elect_p50_ms,omitempty"`
	ElectP99ms float64 `json:"elect_p99_ms,omitempty"`
	ElectMaxMs float64 `json:"elect_max_ms,omitempty"`
	Machine    string  `json:"machine"`
}

func main() {
	var (
		servers    = flag.String("servers", "", "comma-separated server addresses (ignored with --spawn)")
		spawn      = flag.Int("spawn", 0, "start a local cluster of this many nodes first")
		serverBin  = flag.String("server-bin", "./bin/raftkv-server", "raftkv-server binary for --spawn")
		serverArgs = flag.String("server-args", "", "extra flags for spawned servers")
		dataDir    = flag.String("data", "", "data dir for spawned servers (default: a temp dir)")
		basePort   = flag.Int("base-port", 17000, "spawned node i listens on base-port+i")
		mode       = flag.String("mode", "throughput", "throughput | failover")
		clients    = flag.Int("clients", 64, "concurrent clients")
		duration   = flag.Duration("duration", 20*time.Second, "measurement time")
		warmup     = flag.Duration("warmup", 3*time.Second, "time before measuring")
		valueSize  = flag.Int("value-size", 128, "value size in bytes")
		keys       = flag.Int("keys", 100000, "key space")
		readRatio  = flag.Float64("read-ratio", 0, "fraction of operations that are reads")
		runs       = flag.Int("runs", 20, "failover mode: number of leader kills")
		label      = flag.String("label", "", "name for this setup in the JSON output")
		jsonOut    = flag.String("json", "", "append the result as a JSON line to this file")
	)
	flag.Parse()
	log.SetFlags(log.Ltime)

	var addrs []string
	var cl *launcher.Cluster
	if *spawn > 0 {
		dir := *dataDir
		if dir == "" {
			d, err := os.MkdirTemp("", "raftkv-bench-*")
			if err != nil {
				log.Fatal(err)
			}
			dir = d
			defer os.RemoveAll(d)
		}
		bin, _ := filepath.Abs(*serverBin)
		cl = &launcher.Cluster{Bin: bin, Dir: dir, N: *spawn, BasePort: *basePort, ExtraArgs: strings.Fields(*serverArgs)}
		if err := cl.StartAll(); err != nil {
			log.Fatal(err)
		}
		defer cl.StopAll()
		addrs = cl.Addrs()
	} else {
		addrs = strings.Split(*servers, ",")
	}
	pool := client.NewPool()
	defer pool.Close()
	waitReady(addrs, pool)

	var res result
	switch *mode {
	case "throughput":
		res = throughput(addrs, pool, *clients, *warmup, *duration, *valueSize, *keys, *readRatio)
	case "failover":
		if cl == nil {
			log.Fatal("--mode failover needs --spawn (it kills processes)")
		}
		res = failover(cl, pool, *runs)
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
	res.Nodes = len(addrs)
	res.ServerArgs = *serverArgs
	res.Machine = machine()
	res.Label = *label
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if *jsonOut != "" {
		f, err := os.OpenFile(*jsonOut, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err == nil {
			line, _ := json.Marshal(res)
			f.Write(append(line, '\n'))
			f.Close()
		}
	}
}

func waitReady(addrs []string, pool *client.Pool) {
	c := client.New(pool, addrs)
	c.Deadline = 30 * time.Second
	if err := c.Put(context.Background(), "__bench_ready", "1"); err != nil {
		log.Fatalf("cluster not ready: %v", err)
	}
}

func throughput(addrs []string, pool *client.Pool, n int, warmup, dur time.Duration, vsize, keys int, readRatio float64) result {
	value := strings.Repeat("v", vsize)
	var measuring atomic.Bool
	var stop atomic.Bool
	var ops, errs atomic.Int64
	lats := make([][]time.Duration, n)
	var wg sync.WaitGroup
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			c := client.New(pool, addrs)
			c.Deadline = 10 * time.Second
			rng := rand.New(rand.NewSource(int64(w)))
			ctx := context.Background()
			for !stop.Load() {
				key := fmt.Sprintf("key-%d", rng.Intn(keys))
				start := time.Now()
				var err error
				if rng.Float64() < readRatio {
					_, _, err = c.Get(ctx, key)
				} else {
					err = c.Put(ctx, key, value)
				}
				d := time.Since(start)
				if !measuring.Load() {
					continue
				}
				if err != nil {
					errs.Add(1)
					continue
				}
				ops.Add(1)
				lats[w] = append(lats[w], d)
			}
		}(w)
	}
	log.Printf("warming up for %v with %d clients", warmup, n)
	time.Sleep(warmup)
	measuring.Store(true)
	start := time.Now()
	time.Sleep(dur)
	measuring.Store(false)
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	slices.Sort(all)
	r := result{Mode: "throughput", Clients: n, ValueSize: vsize, ReadRatio: readRatio,
		Seconds: elapsed.Seconds(), Ops: ops.Load(), Errors: errs.Load(),
		OpsPerSec: float64(ops.Load()) / elapsed.Seconds()}
	if len(all) > 0 {
		r.P50ms, r.P99ms, r.P999ms, r.MaxMs = pct(all, 0.50), pct(all, 0.99), pct(all, 0.999), ms(all[len(all)-1])
	}
	return r
}

// failover kills the leader with SIGKILL while a client writes in a loop,
// and measures the time from the kill to the first write that succeeds
// afterwards: what a client actually experiences.
func failover(cl *launcher.Cluster, pool *client.Pool, runs int) result {
	var times, elects []time.Duration
	var errs int64
	for i := 0; i < runs; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		lead, err := cl.WaitLeader(ctx, pool)
		cancel()
		if err != nil {
			log.Fatalf("no leader: %v", err)
		}
		c := client.New(pool, cl.Addrs())
		c.AttemptTimeout = 100 * time.Millisecond
		c.Deadline = 30 * time.Second
		if err := c.Put(context.Background(), "failover", fmt.Sprint(i)); err != nil {
			log.Fatalf("pre-kill write: %v", err)
		}
		killedAt := time.Now()
		cl.Kill(lead)
		electc := make(chan time.Duration, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := cl.WaitLeader(ctx, pool); err == nil {
				electc <- time.Since(killedAt)
			} else {
				electc <- 0
			}
		}()
		if err := c.Put(context.Background(), "failover", fmt.Sprintf("after-%d", i)); err != nil {
			errs++
		} else {
			d := time.Since(killedAt)
			times = append(times, d)
			log.Printf("run %d: killed leader n%d, first write succeeded after %v", i+1, lead, d.Round(time.Millisecond))
		}
		if e := <-electc; e > 0 {
			elects = append(elects, e)
			log.Printf("        new leader reported after %v", e.Round(time.Millisecond))
		}
		if err := cl.Start(lead); err != nil {
			log.Fatal(err)
		}
		time.Sleep(1500 * time.Millisecond) // let the restarted node catch up
	}
	slices.Sort(times)
	r := result{Mode: "failover", Runs: runs, Errors: errs}
	if len(times) > 0 {
		r.MinMs, r.P50ms, r.P99ms, r.MaxMs = ms(times[0]), pct(times, 0.5), pct(times, 0.99), ms(times[len(times)-1])
	}
	slices.Sort(elects)
	if len(elects) > 0 {
		r.ElectP50ms, r.ElectP99ms, r.ElectMaxMs = pct(elects, 0.5), pct(elects, 0.99), ms(elects[len(elects)-1])
	}
	return r
}

func pct(sorted []time.Duration, p float64) float64 {
	i := int(float64(len(sorted)-1) * p)
	return ms(sorted[i])
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func machine() string {
	host, _ := os.Hostname()
	cpu := "unknown cpu"
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "model name") {
				cpu = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
				break
			}
		}
	}
	_ = host
	return fmt.Sprintf("%s, %d vCPU, %s/%s", cpu, runtime.NumCPU(), runtime.GOOS, runtime.GOARCH)
}
