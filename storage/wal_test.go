package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/Madhavan20906/RaftKV/raft"
)

func ents(term uint64, from, to uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Term: term, Index: i, Data: []byte(fmt.Sprintf("e%d.%d", term, i))})
	}
	return out
}

func reopen(t *testing.T, dir string) (*Disk, State) {
	t.Helper()
	d, st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return d, st
}

func TestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	d, st := reopen(t, dir)
	if !st.HardState.IsEmpty() || st.Snapshot != nil || len(st.Entries) != 0 {
		t.Fatalf("fresh dir not empty: %+v", st)
	}
	hs := raft.HardState{Term: 3, Vote: 2}
	if err := d.Save(&hs, ents(3, 1, 10), true); err != nil {
		t.Fatal(err)
	}
	d.Close()
	_, st = reopen(t, dir)
	if st.HardState != hs || len(st.Entries) != 10 || string(st.Entries[9].Data) != "e3.10" {
		t.Fatalf("bad state after reopen: %+v", st)
	}
}

func TestOverwriteSuffix(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	d.Save(nil, ents(1, 1, 10), true)
	// A new leader overwrites indexes 6.. with term 2.
	d.Save(nil, ents(2, 6, 7), true)
	d.Close()
	_, st := reopen(t, dir)
	if len(st.Entries) != 7 || st.Entries[5].Term != 2 || st.Entries[6].Index != 7 {
		t.Fatalf("suffix not overwritten: %+v", st.Entries)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	d.Save(nil, ents(1, 1, 5), true)
	d.Close()
	// Simulate a crash in the middle of writing a record: append garbage.
	wal, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	f, _ := os.OpenFile(wal[0], os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{40, 0, 0, 0, 1, 2, 3, 4, 2, 9, 9})
	f.Close()

	d, st := reopen(t, dir)
	if len(st.Entries) != 5 {
		t.Fatalf("expected the 5 good entries, got %d", len(st.Entries))
	}
	// New writes must land after the good records, not after the garbage.
	d.Save(nil, ents(1, 6, 6), true)
	d.Close()
	_, st = reopen(t, dir)
	if len(st.Entries) != 6 {
		t.Fatalf("append after truncation lost: %d entries", len(st.Entries))
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	d.Save(nil, ents(1, 1, 5), true)
	d.Close()
	wal, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	b, _ := os.ReadFile(wal[0])
	b[len(b)-2] ^= 0xff // flip a byte in the last record's payload
	os.WriteFile(wal[0], b, 0o644)
	_, st := reopen(t, dir)
	if len(st.Entries) != 4 {
		t.Fatalf("CRC should reject the damaged last record, got %d entries", len(st.Entries))
	}
}

func TestCompactKeepsTail(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	hs := raft.HardState{Term: 1, Vote: 1}
	d.Save(&hs, ents(1, 1, 20), true)
	if err := d.Compact(&raft.Snapshot{Index: 15, Term: 1, Data: []byte("state@15")}); err != nil {
		t.Fatal(err)
	}
	d.Save(nil, ents(1, 21, 22), true)
	d.Close()
	_, st := reopen(t, dir)
	if st.Snapshot == nil || st.Snapshot.Index != 15 || string(st.Snapshot.Data) != "state@15" {
		t.Fatalf("bad snapshot: %+v", st.Snapshot)
	}
	if len(st.Entries) != 7 || st.Entries[0].Index != 16 || st.Entries[6].Index != 22 {
		t.Fatalf("bad tail: %+v", st.Entries)
	}
	if st.HardState != hs {
		t.Fatalf("hard state lost in rewrite: %+v", st.HardState)
	}
	if n, _ := filepath.Glob(filepath.Join(dir, "wal-*.log")); len(n) != 1 {
		t.Fatalf("old WAL generations not removed: %v", n)
	}
}

func TestInstallSnapshotDropsLog(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	d.Save(nil, ents(1, 1, 30), true)
	d.InstallSnapshot(&raft.Snapshot{Index: 10, Term: 2, Data: []byte("x")})
	d.Close()
	_, st := reopen(t, dir)
	if len(st.Entries) != 0 || st.Snapshot.Index != 10 {
		t.Fatalf("log not replaced: %d entries", len(st.Entries))
	}
}

// A crash after the leader's snapshot file is saved but before the WAL is
// rewritten leaves old, conflicting entries in the WAL. They must not be
// glued onto the snapshot.
func TestCrashBetweenSnapshotAndRewrite(t *testing.T) {
	dir := t.TempDir()
	d, _ := reopen(t, dir)
	d.Save(nil, ents(1, 1, 30), true)
	if err := d.saveSnapshotFile(&raft.Snapshot{Index: 10, Term: 2, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	d.Close() // crash: rewriteWAL never ran
	_, st := reopen(t, dir)
	if st.Snapshot == nil || st.Snapshot.Index != 10 || len(st.Entries) != 0 {
		t.Fatalf("stale entries survived: snap=%+v entries=%d", st.Snapshot, len(st.Entries))
	}
}

func TestDiskFullIsAnError(t *testing.T) {
	d, _, err := Open(t.TempDir(), Options{FailAfterBytes: 200})
	if err != nil {
		t.Fatal(err)
	}
	var saveErr error
	for i := uint64(1); i <= 100 && saveErr == nil; i++ {
		saveErr = d.Save(nil, ents(1, i, i), true)
	}
	if !errors.Is(saveErr, syscall.ENOSPC) {
		t.Fatalf("expected ENOSPC, got %v", saveErr)
	}
}

func BenchmarkSaveFsync(b *testing.B) {
	d, _, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	e := raft.Entry{Term: 1, Data: make([]byte, 128)}
	for i := 0; i < b.N; i++ {
		e.Index = uint64(i + 1)
		if err := d.Save(nil, []raft.Entry{e}, true); err != nil {
			b.Fatal(err)
		}
	}
}
