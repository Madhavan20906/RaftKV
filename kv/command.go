// Package kv is the replicated key-value state machine that runs on top of
// Raft. It is deterministic: given the same sequence of commands every
// replica ends in the same state and returns the same results.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is a key-value operation.
type Op uint8

const (
	OpGet Op = iota + 1
	OpPut
	OpAppend
	OpCAS
)

func (o Op) String() string {
	switch o {
	case OpGet:
		return "get"
	case OpPut:
		return "put"
	case OpAppend:
		return "append"
	case OpCAS:
		return "cas"
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

// Command is one client request as it travels through the log.
//
// ClientID and Seq give each request an identity. A client numbers its
// requests 1, 2, 3, ... and retries a request with the same Seq until it
// gets an answer, so the state machine can tell a retry from a new request
// and execute every write exactly once.
type Command struct {
	Op       Op
	ClientID uint64
	Seq      uint64
	Key      string
	Value    string
	Expected string // CAS only
}

// Result is what the state machine returns for a command.
type Result struct {
	Value string // Get: current value; CAS: value after the operation
	Found bool   // Get: key exists
	OK    bool   // CAS: swap happened
}

var errCorrupt = errors.New("kv: corrupt command")

// Encode serializes a command with a compact binary format.
func (c Command) Encode() []byte {
	b := make([]byte, 0, 32+len(c.Key)+len(c.Value)+len(c.Expected))
	b = append(b, byte(c.Op))
	b = binary.AppendUvarint(b, c.ClientID)
	b = binary.AppendUvarint(b, c.Seq)
	b = appendString(b, c.Key)
	b = appendString(b, c.Value)
	b = appendString(b, c.Expected)
	return b
}

// DecodeCommand parses the output of Encode.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	if len(b) < 1 {
		return c, errCorrupt
	}
	c.Op = Op(b[0])
	r := reader{b: b[1:]}
	c.ClientID = r.uvarint()
	c.Seq = r.uvarint()
	c.Key = r.str()
	c.Value = r.str()
	c.Expected = r.str()
	if r.err != nil {
		return c, r.err
	}
	return c, nil
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) str() string {
	n := r.uvarint()
	if r.err != nil {
		return ""
	}
	if uint64(len(r.b)) < n {
		r.err = errCorrupt
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func (r *reader) bool() bool { return r.uvarint() == 1 }

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}
