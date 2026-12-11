// Package cluster holds small helpers shared by the command-line tools.
package cluster

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/Madhavan20906/RaftKV/raft"
)

// ParseMap parses "1=host:port,2=host:port" into a map.
func ParseMap(s string) (map[raft.NodeID]string, error) {
	out := map[raft.NodeID]string{}
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad entry %q, want id=addr", part)
		}
		id, err := strconv.ParseUint(kv[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad node id %q", kv[0])
		}
		out[raft.NodeID(id)] = kv[1]
	}
	return out, nil
}

// Addrs returns the addresses of a cluster map ordered by node ID.
func Addrs(m map[raft.NodeID]string) []string {
	ids := make([]int, 0, len(m))
	for id := range m {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, m[raft.NodeID(id)])
	}
	return out
}
