// Command raftkv-server runs one RaftKV node.
//
//	raftkv-server --id 1 --cluster 1=localhost:7001,2=localhost:7002,3=localhost:7003 \
//	  --listen :7001 --data ./data/n1 --metrics :9101
package main

import (
	"flag"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Madhavan20906/RaftKV/internal/cluster"
	"github.com/Madhavan20906/RaftKV/raft"
	"github.com/Madhavan20906/RaftKV/server"
)

func main() {
	var (
		id            = flag.Uint64("id", 0, "this node's ID (must appear in --cluster)")
		clusterFlag   = flag.String("cluster", "", "every node: id=host:port,... (client-facing addresses)")
		peerDial      = flag.String("peer-dial", "", "optional per-peer dial overrides for Raft traffic: id=host:port,...")
		listen        = flag.String("listen", "", "address to listen on (default: this node's --cluster address)")
		dataDir       = flag.String("data", "", "data directory")
		metricsAddr   = flag.String("metrics", "", "address for /metrics and /debug/pprof (empty: off)")
		tick          = flag.Duration("tick", 10*time.Millisecond, "Raft tick length")
		electionTicks = flag.Int("election-ticks", 30, "base election timeout in ticks (actual: random in [n, 2n))")
		hbTicks       = flag.Int("heartbeat-ticks", 5, "heartbeat interval in ticks")
		inflight      = flag.Int("max-inflight", 64, "AppendEntries in flight per follower (1 = no pipelining)")
		batch         = flag.Int("max-batch", 1024, "proposals per fsync and entries per AppendEntries (1 = no batching)")
		preVote       = flag.Bool("prevote", true, "run a pre-vote before elections")
		checkQuorum   = flag.Bool("check-quorum", true, "leader steps down without a quorum")
		lease         = flag.Bool("lease-read", false, "serve reads under a leader lease (assumes bounded clock drift)")
		snapEvery     = flag.Uint64("snapshot-every", 10000, "applied entries between snapshots")
		noDedup       = flag.Bool("unsafe-no-dedup", false, "UNSAFE: turn off exactly-once (to show the chaos test catches duplicate writes)")
		netDelay      = flag.Duration("bench-net-delay", 0, "benchmarks only: hold each incoming Raft message this long, to emulate latency between machines")
		noSync        = flag.Bool("unsafe-no-fsync", false, "UNSAFE: skip fsync (for measuring its cost only)")
	)
	flag.Parse()
	logger := log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
	members, err := cluster.ParseMap(*clusterFlag)
	if err != nil {
		logger.Fatalf("--cluster: %v", err)
	}
	dial, err := cluster.ParseMap(*peerDial)
	if err != nil {
		logger.Fatalf("--peer-dial: %v", err)
	}
	self := raft.NodeID(*id)
	if _, ok := members[self]; !ok {
		logger.Fatalf("--id %d is not in --cluster", *id)
	}
	if *listen == "" {
		*listen = members[self]
	}
	if *dataDir == "" {
		logger.Fatal("--data is required")
	}
	var failAfter int64
	if v := os.Getenv("RAFTKV_FAULT_DISK_FULL_AFTER_BYTES"); v != "" {
		failAfter, _ = parseInt(v)
		logger.Printf("FAULT INJECTION: disk full after %d bytes", failAfter)
	}
	logger.SetPrefix("[n" + uitoa(*id) + "] ")

	s, err := server.New(server.Config{
		ID: self, Cluster: members, PeerDial: dial, Listen: *listen, DataDir: *dataDir,
		TickInterval: *tick, ElectionTick: *electionTicks, HeartbeatTick: *hbTicks,
		MaxInflight: *inflight, MaxBatch: *batch, PreVote: *preVote, CheckQuorum: *checkQuorum,
		LeaseRead: *lease, SnapshotEvery: *snapEvery, NoSync: *noSync, FailAfterBytes: failAfter,
		UnsafeNoDedup: *noDedup,
		NetDelay:      *netDelay,
		Logger:        logger,
	})
	if err != nil {
		logger.Fatalf("start: %v", err)
	}
	logger.Printf("serving on %s (peers %v)", s.Addr(), members)
	if *metricsAddr != "" {
		http.Handle("/metrics", promhttp.Handler())
		go func() { logger.Println(http.ListenAndServe(*metricsAddr, nil)) }()
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	logger.Println("shutting down")
	s.Stop()
}
