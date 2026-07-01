package storage

import (
	"testing"

	"HM7/internal/protocol"
)

func TestMemStoreTruncate(t *testing.T) {
	m := NewMemStore()
	_ = m.AppendLog(protocol.LogEntry{Term: 1, Command: "a"})
	_ = m.AppendLog(protocol.LogEntry{Term: 1, Command: "b"})
	_ = m.AppendLog(protocol.LogEntry{Term: 2, Command: "c"})
	if err := m.TruncateLog(1); err != nil {
		t.Fatal(err)
	}
	_, _, log, _ := m.Load()
	if len(log) != 1 || log[0].Command != "a" {
		t.Fatalf("expected single entry [a], got %+v", log)
	}
}

func TestFileStoreRoundTripAndRecovery(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStore(dir, "n1", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.SaveMeta(3, "n2"); err != nil {
		t.Fatal(err)
	}
	_ = fs.AppendLog(protocol.LogEntry{Term: 1, Command: "a"})
	_ = fs.AppendLog(protocol.LogEntry{Term: 2, Command: "b"})
	if err := fs.TruncateLog(1); err != nil {
		t.Fatal(err)
	}
	_ = fs.AppendLog(protocol.LogEntry{Term: 3, Command: "c"})
	_ = fs.Close()

	fs2, err := NewFileStore(dir, "n1", true)
	if err != nil {
		t.Fatal(err)
	}
	defer fs2.Close()
	term, votedFor, log, err := fs2.Load()
	if err != nil {
		t.Fatal(err)
	}
	if term != 3 || votedFor != "n2" {
		t.Fatalf("meta not recovered: term=%d votedFor=%q", term, votedFor)
	}
	if len(log) != 2 || log[0].Command != "a" || log[1].Command != "c" {
		t.Fatalf("log not recovered correctly: %+v", log)
	}
}
