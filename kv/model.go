package kv

import (
	"fmt"
	"math"
	"os"
	"time"

	"github.com/anishathalye/porcupine"
)

// ModelInput is the porcupine input for one client operation.
type ModelInput struct {
	Op       Op
	Key      string
	Value    string
	Expected string
}

// ModelOutput is the observed result. Unknown is set for operations whose
// outcome the client never learned (it timed out or the test ended); such
// an operation may or may not have taken effect.
type ModelOutput struct {
	Value   string
	OK      bool
	Unknown bool
}

// Model is the sequential specification of the store that porcupine checks
// histories against. It is partitioned by key because operations on
// different keys commute, which keeps checking fast.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var order []string
		for _, op := range history {
			k := op.Input.(ModelInput).Key
			if _, ok := byKey[k]; !ok {
				order = append(order, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(order))
		for _, k := range order {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(string)
		in := input.(ModelInput)
		out := output.(ModelOutput)
		switch in.Op {
		case OpGet:
			return out.Unknown || out.Value == st, st
		case OpPut:
			return true, in.Value
		case OpAppend:
			return true, st + in.Value
		case OpCAS:
			if st == in.Expected {
				return out.Unknown || out.OK, in.Value
			}
			return out.Unknown || (!out.OK && out.Value == st), st
		}
		return false, st
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(ModelInput)
		out := output.(ModelOutput)
		res := fmt.Sprintf("%q", out.Value)
		if out.Unknown {
			res = "?"
		}
		switch in.Op {
		case OpGet:
			return fmt.Sprintf("get(%q) -> %s", in.Key, res)
		case OpPut:
			return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
		case OpAppend:
			return fmt.Sprintf("append(%q, %q)", in.Key, in.Value)
		case OpCAS:
			return fmt.Sprintf("cas(%q, %q -> %q) -> ok=%v %s", in.Key, in.Expected, in.Value, out.OK, res)
		}
		return "?"
	},
}

// UnknownReturn is the return timestamp used for operations whose result
// was never observed: they may linearize at any point after their call.
const UnknownReturn = math.MaxInt64 / 2

// CheckHistory runs porcupine on a history. If the history is not
// linearizable and vizPath is non-empty, an HTML visualization of the
// failing partition is written there.
func CheckHistory(history []porcupine.Operation, timeout time.Duration, vizPath string) porcupine.CheckResult {
	res, info := porcupine.CheckOperationsVerbose(Model, history, timeout)
	if res == porcupine.Illegal && vizPath != "" {
		if f, err := os.Create(vizPath); err == nil {
			_ = porcupine.Visualize(Model, info, f)
			f.Close()
		}
	}
	return res
}
