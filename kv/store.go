package kv

import (
	"encoding/binary"
	"fmt"
	"slices"
)

type session struct {
	seq    uint64
	result Result
}

// Store is the key-value state machine plus the client session table used
// for duplicate detection. Both are part of every snapshot: if the session
// table were not replicated, a new leader would re-execute a retried write
// that the old leader had already applied.
type Store struct {
	data     map[string]string
	sessions map[uint64]session
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply executes a committed command and returns its result. A command
// whose (ClientID, Seq) was already executed is not executed again; the
// cached result of the client's latest request is returned instead.
func (s *Store) Apply(c Command) Result {
	if c.ClientID != 0 {
		if sess, ok := s.sessions[c.ClientID]; ok && c.Seq <= sess.seq {
			return sess.result
		}
	}
	var res Result
	switch c.Op {
	case OpGet:
		res.Value, res.Found = s.data[c.Key]
	case OpPut:
		s.data[c.Key] = c.Value
	case OpAppend:
		s.data[c.Key] += c.Value
	case OpCAS:
		cur := s.data[c.Key]
		if cur == c.Expected {
			s.data[c.Key] = c.Value
			res.OK = true
			res.Value = c.Value
		} else {
			res.Value = cur
		}
	}
	if c.ClientID != 0 {
		s.sessions[c.ClientID] = session{seq: c.Seq, result: res}
	}
	return res
}

// Duplicate reports whether (clientID, seq) was already executed, and if
// so the cached result. Servers use it to answer retries without a log
// round trip.
func (s *Store) Duplicate(clientID, seq uint64) (Result, bool) {
	sess, ok := s.sessions[clientID]
	if !ok || seq > sess.seq {
		return Result{}, false
	}
	return sess.result, true
}

// Get reads a key directly. Callers must only use it after establishing
// that the read is linearizable (ReadIndex) or for diagnostics.
func (s *Store) Get(key string) (string, bool) {
	v, ok := s.data[key]
	return v, ok
}

// Len returns the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Keys returns all keys in sorted order.
func (s *Store) Keys() []string {
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// Snapshot serializes the store deterministically (sorted keys).
func (s *Store) Snapshot() []byte {
	b := []byte{1} // format version
	b = binary.AppendUvarint(b, uint64(len(s.data)))
	for _, k := range s.Keys() {
		b = appendString(b, k)
		b = appendString(b, s.data[k])
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		ss := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, ss.seq)
		b = appendString(b, ss.result.Value)
		b = appendBool(b, ss.result.Found)
		b = appendBool(b, ss.result.OK)
	}
	return b
}

// Restore replaces the store's contents with a snapshot.
func (s *Store) Restore(b []byte) error {
	ns := NewStore()
	if len(b) == 0 {
		*s = *ns
		return nil
	}
	if b[0] != 1 {
		return fmt.Errorf("kv: unknown snapshot version %d", b[0])
	}
	r := reader{b: b[1:]}
	n := r.uvarint()
	for i := uint64(0); i < n && r.err == nil; i++ {
		k := r.str()
		ns.data[k] = r.str()
	}
	m := r.uvarint()
	for i := uint64(0); i < m && r.err == nil; i++ {
		id := r.uvarint()
		var ss session
		ss.seq = r.uvarint()
		ss.result.Value = r.str()
		ss.result.Found = r.bool()
		ss.result.OK = r.bool()
		ns.sessions[id] = ss
	}
	if r.err != nil {
		return r.err
	}
	*s = *ns
	return nil
}
