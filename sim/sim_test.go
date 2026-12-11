package sim

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
)

func seedCount(t *testing.T, def int) int {
	if v := os.Getenv("RAFTKV_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("bad RAFTKV_SEEDS: %v", err)
		}
		return n
	}
	if testing.Short() {
		return def / 5
	}
	return def
}

func firstSeed() int64 {
	if v := os.Getenv("RAFTKV_FIRST_SEED"); v != "" {
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	return 1
}

// runSeeds runs mk(seed) for many seeds in parallel and fails on the first
// bad result, printing the exact command to replay it.
func runSeeds(t *testing.T, name string, n int, mk func(seed int64) Options) {
	t.Helper()
	seeds := make(chan int64)
	var mu sync.Mutex
	var failures []Result
	var wg sync.WaitGroup
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				opts := mk(seed)
				if dir := os.Getenv("RAFTKV_VIZ_DIR"); dir != "" {
					opts.VizPath = filepath.Join(dir, fmt.Sprintf("%s-seed-%d.html", name, seed))
				}
				r := Run(opts)
				if !r.OK() {
					mu.Lock()
					failures = append(failures, r)
					mu.Unlock()
				}
			}
		}()
	}
	first := firstSeed()
	for i := 0; i < n; i++ {
		seeds <- first + int64(i)
	}
	close(seeds)
	wg.Wait()
	for _, r := range failures {
		t.Errorf("%s failed: %v\n  replay: RAFTKV_FIRST_SEED=%d RAFTKV_SEEDS=1 go test ./sim -run %s -v", name, r, r.Seed, t.Name())
	}
	t.Logf("%s: %d seeds, %d failures", name, n, len(failures))
}

// TestRandomized is the main safety test: 5 nodes, message loss,
// duplication, reordering, partitions, crashes and snapshots.
func TestRandomized(t *testing.T) {
	runSeeds(t, "randomized", seedCount(t, 100), DefaultOptions)
}

// TestRandomizedThreeNodes runs the same with 3 nodes and lease reads on.
func TestRandomizedThreeNodesLease(t *testing.T) {
	runSeeds(t, "three-lease", seedCount(t, 50), func(seed int64) Options {
		o := DefaultOptions(seed)
		o.Nodes = 3
		o.LeaseRead = true
		return o
	})
}

// TestRandomizedNoPipelining runs without pipelining or batching, which
// takes different code paths in the leader.
func TestRandomizedNoPipelining(t *testing.T) {
	runSeeds(t, "no-pipeline", seedCount(t, 30), func(seed int64) Options {
		o := DefaultOptions(seed)
		o.MaxInflight = 1
		o.MaxEntries = 1
		o.PreVote = false
		o.CheckQuorum = false
		return o
	})
}

// TestDeterminism checks that a seed fully determines a run.
func TestDeterminism(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		a, b := Run(DefaultOptions(seed)), Run(DefaultOptions(seed))
		if a.TraceHash != b.TraceHash || a.OpsOK != b.OpsOK || a.Messages != b.Messages {
			t.Fatalf("seed %d not deterministic: %v vs %v", seed, a, b)
		}
	}
}
