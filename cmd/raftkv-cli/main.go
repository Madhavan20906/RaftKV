// Command raftkv-cli talks to a RaftKV cluster.
//
//	raftkv-cli --servers localhost:7001,localhost:7002,localhost:7003 put k v
//	raftkv-cli get k
//	raftkv-cli append k v
//	raftkv-cli cas k expected new
//	raftkv-cli status
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/Madhavan20906/RaftKV/client"
)

func usage() {
	fmt.Fprintf(os.Stderr, `usage: raftkv-cli [--servers a,b,c] <command> [args]

commands:
  get <key>
  put <key> <value>
  append <key> <value>
  cas <key> <expected> <new>
  status            show every server's view of the cluster
`)
	flag.PrintDefaults()
	os.Exit(2)
}

func main() {
	servers := flag.String("servers", envOr("RAFTKV_SERVERS", "localhost:7001,localhost:7002,localhost:7003"), "comma-separated server addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall deadline")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	addrs := strings.Split(*servers, ",")
	pool := client.NewPool()
	defer pool.Close()
	c := client.New(pool, addrs)
	c.Deadline = *timeout
	ctx := context.Background()

	need := func(n int) {
		if len(args) != n+1 {
			usage()
		}
	}
	switch args[0] {
	case "get":
		need(1)
		v, ok, err := c.Get(ctx, args[1])
		check(err)
		if !ok {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(v)
	case "put":
		need(2)
		check(c.Put(ctx, args[1], args[2]))
		fmt.Println("OK")
	case "append":
		need(2)
		check(c.Append(ctx, args[1], args[2]))
		fmt.Println("OK")
	case "cas":
		need(3)
		ok, v, err := c.CAS(ctx, args[1], args[2], args[3])
		check(err)
		if ok {
			fmt.Printf("swapped, value=%q\n", v)
		} else {
			fmt.Printf("not swapped, current=%q\n", v)
			os.Exit(1)
		}
	case "status":
		for _, a := range addrs {
			st, err := c.Status(ctx, a)
			if err != nil {
				fmt.Printf("%-22s unreachable: %v\n", a, err)
				continue
			}
			fmt.Printf("%-22s node=%d role=%-9s term=%d leader=%d commit=%d applied=%d last=%d snap=%d keys=%d\n",
				a, st.Header.NodeId, st.Role, st.Term, st.Header.LeaderId, st.Commit, st.Applied, st.LastIndex, st.SnapshotIndex, st.Keys)
			sort.Slice(st.Peers, func(i, j int) bool { return st.Peers[i].Id < st.Peers[j].Id })
			for _, p := range st.Peers {
				fmt.Printf("%22s   peer %d: match=%d next=%d state=%s inflight=%d\n", "", p.Id, p.Match, p.Next, p.State, p.Inflight)
			}
		}
	default:
		usage()
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
