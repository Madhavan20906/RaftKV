package sim

import (
	"fmt"

	"github.com/anishathalye/porcupine"

	"github.com/Madhavan20906/RaftKV/kv"
	"github.com/Madhavan20906/RaftKV/raft"
)

const clientTimeout = 250 // ms before retrying another server

// client issues one operation at a time and retries it, with the same
// sequence number, until some server answers.
type client struct {
	idx      int
	clientID uint64
	seq      uint64
	guess    int // node index believed to be the leader

	busy     bool
	opID     int
	cmd      kv.Command
	deadline int64
	nextAt   int64
	// redirected is set when a server told us where to go next, so the
	// retry goes there instead of rotating.
	redirected bool
}

func (c *client) step(s *sim) {
	if c.busy {
		if s.now >= c.deadline {
			if !c.redirected {
				c.guess = (c.guess + 1) % len(s.nodes)
			}
			c.redirected = false
			c.send(s)
		}
		return
	}
	if s.draining || s.now < c.nextAt {
		return
	}
	c.seq++
	key := fmt.Sprintf("k%d", s.rng.Intn(s.opts.Keys))
	val := fmt.Sprintf("c%d.%d;", c.idx, c.seq)
	in := kv.ModelInput{Key: key}
	switch p := s.rng.Intn(100); {
	case p < 40:
		in.Op = kv.OpGet
	case p < 60:
		in.Op = kv.OpPut
		in.Value = val
	case p < 85:
		in.Op = kv.OpAppend
		in.Value = val
	default:
		in.Op = kv.OpCAS
		in.Value = val
		// Expect either the empty value or something plausible; most CAS
		// attempts fail, which exercises the failure path too.
		if s.rng.Intn(2) == 0 {
			in.Expected = ""
		} else {
			in.Expected = fmt.Sprintf("c%d.%d;", s.rng.Intn(s.opts.Clients), s.rng.Intn(int(c.seq)+1))
		}
	}
	c.cmd = kv.Command{Op: in.Op, ClientID: c.clientID, Seq: c.seq, Key: in.Key, Value: in.Value, Expected: in.Expected}
	c.opID = len(s.history)
	s.history = append(s.history, porcupine.Operation{ClientId: c.idx, Input: in, Call: s.now})
	s.pendingOps++
	c.busy = true
	c.send(s)
}

func (c *client) send(s *sim) {
	c.deadline = s.now + clientTimeout
	if s.rng.Float64() < s.opts.DropRate {
		return
	}
	s.push(&event{at: s.now + s.delay(), kind: evClientReq, to: c.guess,
		req: clientReq{client: c.idx, opID: c.opID, cmd: c.cmd}})
}

func (c *client) receive(s *sim, r clientResp) {
	if !c.busy || r.opID != c.opID {
		return // answer to an operation we already finished
	}
	if !r.ok {
		if r.hint != raft.None {
			c.guess = int(r.hint) - 1
		} else {
			c.guess = (c.guess + 1) % len(s.nodes)
		}
		// Retry soon, but not instantly, to avoid hot loops.
		c.redirected = true
		c.deadline = min(c.deadline, s.now+5)
		return
	}
	op := &s.history[c.opID]
	op.Return = s.now
	op.Output = kv.ModelOutput{Value: r.result.Value, OK: r.result.OK}
	c.busy = false
	s.pendingOps--
	c.nextAt = s.now + 1 + s.rng.Int63n(20)
}
