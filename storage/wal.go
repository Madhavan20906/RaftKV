// Package storage keeps a Raft node's durable state on disk: a write-ahead
// log (WAL) of hard-state and entry records, and the newest snapshot.
//
// Durability rules the rest of the system relies on:
//
//   - Save with sync=true returns only after fsync. The node never sends a
//     vote or an acknowledgement for data that Save has not made durable.
//   - Snapshots are written to a temp file, fsynced, renamed into place,
//     and the directory is fsynced, so a crash leaves either the old or
//     the new snapshot, never half of one.
//   - Every WAL record carries a CRC. A torn record at the end of the file
//     (a crash during a write) is detected and cut off on restart.
//   - Any write or fsync error is fatal to the caller: after a failed
//     fsync the page cache state is unknown, so the only safe move is to
//     stop (fail-stop), never to retry and carry on.
package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/Madhavan20906/RaftKV/raft"
)

const (
	recHardState byte = 1
	recEntry     byte = 2
	headerLen         = 9 // len uint32 + crc uint32 + type byte
	maxRecord         = 1 << 30
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Options configures a Disk.
type Options struct {
	// NoSync skips fsync. Unsafe: acknowledged writes can be lost in a
	// crash. Only for measuring what fsync costs.
	NoSync bool
	// OnSync, if set, is called with the duration of every fsync.
	OnSync func(time.Duration)
	// FailAfterBytes > 0 makes writes fail with ENOSPC once that many
	// bytes have been written by this process. Used by chaos tests to
	// simulate a full disk.
	FailAfterBytes int64
}

// State is everything recovered from disk at startup.
type State struct {
	HardState raft.HardState
	Snapshot  *raft.Snapshot
	Entries   []raft.Entry
}

// Disk is the on-disk state of one node. It is not safe for concurrent use.
type Disk struct {
	dir  string
	opts Options

	gen  uint64
	f    *os.File
	w    *bufio.Writer
	hs   raft.HardState
	snap *raft.Snapshot
	ents []raft.Entry // mirror of entries after the snapshot, for rewrites

	written   int64
	staleTail bool // set during replay only
}

// Open opens (or creates) the storage in dir and returns what it holds.
func Open(dir string, opts Options) (*Disk, State, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, State{}, err
	}
	d := &Disk{dir: dir, opts: opts}
	snap, err := d.loadSnapshot()
	if err != nil {
		return nil, State{}, err
	}
	d.snap = snap
	if err := d.openWAL(); err != nil {
		return nil, State{}, err
	}
	st := State{HardState: d.hs, Snapshot: d.snap}
	st.Entries = append([]raft.Entry(nil), d.ents...)
	return d, st, nil
}

func (d *Disk) walPath(gen uint64) string {
	return filepath.Join(d.dir, fmt.Sprintf("wal-%016d.log", gen))
}

// openWAL finds the newest WAL generation, replays it and opens it for
// appending. Older generations and leftover temp files are removed.
func (d *Disk) openWAL() error {
	names, err := filepath.Glob(filepath.Join(d.dir, "wal-*.log"))
	if err != nil {
		return err
	}
	tmps, _ := filepath.Glob(filepath.Join(d.dir, "*.tmp"))
	for _, t := range tmps {
		os.Remove(t)
	}
	sort.Strings(names)
	if len(names) == 0 {
		d.gen = 1
		f, err := os.OpenFile(d.walPath(d.gen), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		d.f, d.w = f, bufio.NewWriterSize(f, 1<<20)
		return syncDir(d.dir)
	}
	newest := names[len(names)-1]
	for _, n := range names[:len(names)-1] {
		os.Remove(n)
	}
	if _, err := fmt.Sscanf(filepath.Base(newest), "wal-%d.log", &d.gen); err != nil {
		return fmt.Errorf("storage: bad wal name %q", newest)
	}
	f, err := os.OpenFile(newest, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	good, err := d.replay(f)
	if err != nil {
		f.Close()
		return err
	}
	if d.staleTail {
		d.staleTail = false
		d.f, d.w = f, bufio.NewWriterSize(f, 1<<20)
		return d.rewriteWAL()
	}
	// Cut off a torn tail so new records follow the last good one.
	if err := f.Truncate(good); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	d.f, d.w = f, bufio.NewWriterSize(f, 1<<20)
	return nil
}

// replay reads records until the end or the first damaged record and
// returns the offset just past the last good record.
func (d *Disk) replay(f *os.File) (int64, error) {
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	hdr := make([]byte, headerLen)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			return off, nil // clean end or torn header
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		typ := hdr[8]
		if n > maxRecord {
			return off, nil
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return off, nil // torn payload
		}
		c := crc32.Update(crc32.Checksum([]byte{typ}, crcTable), crcTable, payload)
		if c != sum {
			return off, nil // torn or corrupt record: stop here
		}
		if err := d.applyRecord(typ, payload); err != nil {
			return 0, err
		}
		off += int64(headerLen) + int64(n)
	}
}

func (d *Disk) applyRecord(typ byte, p []byte) error {
	switch typ {
	case recHardState:
		term, n1 := binary.Uvarint(p)
		vote, n2 := binary.Uvarint(p[max(n1, 0):])
		if n1 <= 0 || n2 <= 0 {
			return errors.New("storage: bad hard state record")
		}
		d.hs = raft.HardState{Term: term, Vote: raft.NodeID(vote)}
	case recEntry:
		var e raft.Entry
		var n int
		e.Term, n = binary.Uvarint(p)
		if n <= 0 {
			return errors.New("storage: bad entry record")
		}
		p = p[n:]
		e.Index, n = binary.Uvarint(p)
		if n <= 0 {
			return errors.New("storage: bad entry record")
		}
		if len(p[n:]) > 0 {
			e.Data = append([]byte(nil), p[n:]...)
		}
		d.addEntry(e)
	default:
		return fmt.Errorf("storage: unknown record type %d", typ)
	}
	return nil
}

// addEntry appends e to the mirror. A record for an index we already hold
// means the follower overwrote a conflicting suffix: drop from there.
func (d *Disk) addEntry(e raft.Entry) {
	if d.snap != nil && e.Index <= d.snap.Index {
		if e.Index == d.snap.Index && e.Term != d.snap.Term {
			// We crashed after saving a leader's snapshot but before
			// rewriting the WAL. The old entries disagree with the
			// snapshot, so none of the ones after it can be trusted.
			d.staleTail = true
		}
		return
	}
	if d.staleTail {
		return
	}
	first := uint64(1)
	if d.snap != nil {
		first = d.snap.Index + 1
	}
	if len(d.ents) > 0 {
		first = d.ents[0].Index
	}
	if e.Index < first {
		d.ents = d.ents[:0]
	} else if pos := e.Index - first; pos < uint64(len(d.ents)) {
		d.ents = d.ents[:pos]
	}
	d.ents = append(d.ents, e)
}

func (d *Disk) writeRecord(typ byte, payload []byte) error {
	var hdr [headerLen]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	c := crc32.Update(crc32.Checksum([]byte{typ}, crcTable), crcTable, payload)
	binary.LittleEndian.PutUint32(hdr[4:8], c)
	hdr[8] = typ
	if err := d.chargeBytes(int64(headerLen + len(payload))); err != nil {
		return err
	}
	if _, err := d.w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := d.w.Write(payload)
	return err
}

func (d *Disk) chargeBytes(n int64) error {
	d.written += n
	if d.opts.FailAfterBytes > 0 && d.written > d.opts.FailAfterBytes {
		return &os.PathError{Op: "write", Path: d.dir, Err: syscall.ENOSPC}
	}
	return nil
}

func encodeHardState(hs raft.HardState) []byte {
	b := binary.AppendUvarint(nil, hs.Term)
	return binary.AppendUvarint(b, uint64(hs.Vote))
}

func encodeEntry(e raft.Entry) []byte {
	b := make([]byte, 0, 20+len(e.Data))
	b = binary.AppendUvarint(b, e.Term)
	b = binary.AppendUvarint(b, e.Index)
	return append(b, e.Data...)
}

// Save appends a hard state (if non-nil) and entries to the WAL and, if
// sync is set, fsyncs before returning. Entries may overwrite a suffix.
func (d *Disk) Save(hs *raft.HardState, ents []raft.Entry, sync bool) error {
	for _, e := range ents {
		if err := d.writeRecord(recEntry, encodeEntry(e)); err != nil {
			return err
		}
		d.addEntry(e)
	}
	if hs != nil {
		if err := d.writeRecord(recHardState, encodeHardState(*hs)); err != nil {
			return err
		}
		d.hs = *hs
	}
	if err := d.w.Flush(); err != nil {
		return err
	}
	if sync {
		return d.sync()
	}
	return nil
}

func (d *Disk) sync() error {
	if d.opts.NoSync {
		return nil
	}
	start := time.Now()
	err := d.f.Sync()
	if d.opts.OnSync != nil {
		d.opts.OnSync(time.Since(start))
	}
	return err
}

// InstallSnapshot persists a snapshot received from the leader. It
// replaces the whole log, because the follower's log disagreed with it.
func (d *Disk) InstallSnapshot(s *raft.Snapshot) error {
	if err := d.saveSnapshotFile(s); err != nil {
		return err
	}
	d.snap = s
	d.ents = nil
	return d.rewriteWAL()
}

// Compact persists a snapshot the local state machine took and drops the
// WAL records it covers.
func (d *Disk) Compact(s *raft.Snapshot) error {
	if err := d.saveSnapshotFile(s); err != nil {
		return err
	}
	d.snap = s
	n := 0
	for n < len(d.ents) && d.ents[n].Index <= s.Index {
		n++
	}
	d.ents = append([]raft.Entry(nil), d.ents[n:]...)
	return d.rewriteWAL()
}

// rewriteWAL writes a new generation holding only the hard state and the
// entries after the snapshot, then atomically switches to it.
func (d *Disk) rewriteWAL() error {
	next := d.gen + 1
	tmp := d.walPath(next) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	old, oldW, oldGen := d.f, d.w, d.gen
	d.f, d.w = f, bufio.NewWriterSize(f, 1<<20)
	fail := func(err error) error {
		f.Close()
		os.Remove(tmp)
		d.f, d.w, d.gen = old, oldW, oldGen
		return err
	}
	if err := d.writeRecord(recHardState, encodeHardState(d.hs)); err != nil {
		return fail(err)
	}
	for _, e := range d.ents {
		if err := d.writeRecord(recEntry, encodeEntry(e)); err != nil {
			return fail(err)
		}
	}
	if err := d.w.Flush(); err != nil {
		return fail(err)
	}
	if err := d.sync(); err != nil {
		return fail(err)
	}
	if err := os.Rename(tmp, d.walPath(next)); err != nil {
		return fail(err)
	}
	if err := syncDir(d.dir); err != nil {
		return err
	}
	d.gen = next
	old.Close()
	os.Remove(d.walPath(oldGen))
	return nil
}

// ---------------------------------------------------------------------------
// Snapshots

func (d *Disk) snapPath(s *raft.Snapshot) string {
	return filepath.Join(d.dir, fmt.Sprintf("snap-%016d-%016d.snap", s.Term, s.Index))
}

func (d *Disk) saveSnapshotFile(s *raft.Snapshot) error {
	b := make([]byte, 20, 20+len(s.Data))
	binary.LittleEndian.PutUint64(b[0:8], s.Index)
	binary.LittleEndian.PutUint64(b[8:16], s.Term)
	binary.LittleEndian.PutUint32(b[16:20], crc32.Checksum(s.Data, crcTable))
	b = append(b, s.Data...)
	if err := d.chargeBytes(int64(len(b))); err != nil {
		return err
	}
	path := d.snapPath(s)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	f, err := os.Open(tmp)
	if err != nil {
		return err
	}
	if !d.opts.NoSync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if err := syncDir(d.dir); err != nil {
		return err
	}
	// Older snapshots are no longer needed.
	olds, _ := filepath.Glob(filepath.Join(d.dir, "snap-*.snap"))
	for _, o := range olds {
		if o != path {
			os.Remove(o)
		}
	}
	return nil
}

func (d *Disk) loadSnapshot() (*raft.Snapshot, error) {
	names, err := filepath.Glob(filepath.Join(d.dir, "snap-*.snap"))
	if err != nil {
		return nil, err
	}
	// Newest first: the name encodes term and index zero-padded.
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	for _, n := range names {
		b, err := os.ReadFile(n)
		if err != nil || len(b) < 20 {
			continue
		}
		s := &raft.Snapshot{
			Index: binary.LittleEndian.Uint64(b[0:8]),
			Term:  binary.LittleEndian.Uint64(b[8:16]),
			Data:  b[20:],
		}
		if crc32.Checksum(s.Data, crcTable) != binary.LittleEndian.Uint32(b[16:20]) {
			continue // damaged; fall back to an older one if any
		}
		if !strings.HasSuffix(n, ".snap") {
			continue
		}
		return s, nil
	}
	return nil, nil
}

// Close flushes and closes the WAL.
func (d *Disk) Close() error {
	if d.f == nil {
		return nil
	}
	d.w.Flush()
	err := d.f.Close()
	d.f = nil
	return err
}

// Dir returns the storage directory.
func (d *Disk) Dir() string { return d.dir }

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
