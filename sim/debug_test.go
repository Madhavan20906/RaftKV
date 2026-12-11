package sim

import (
	"os"
	"strconv"
	"testing"
)

// TestDebugSeed replays one seed and prints the trace summary. It only runs
// when RAFTKV_DEBUG_SEED is set:
//
//	RAFTKV_DEBUG_SEED=1234 go test ./sim -run TestDebugSeed -v
func TestDebugSeed(t *testing.T) {
	s := os.Getenv("RAFTKV_DEBUG_SEED")
	if s == "" {
		t.Skip("set RAFTKV_DEBUG_SEED to replay a seed")
	}
	seed, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	res := Run(DefaultOptions(seed))
	t.Log(res.String())
	if !res.OK() {
		t.Fail()
	}
}
