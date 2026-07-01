package raft

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"HM7/internal/protocol"
	"HM7/internal/storage"
	"HM7/internal/transport"
)

func newNode(t *testing.T, store storage.DurableState) *Node {
	t.Helper()
	n, err := New(Config{
		ID:          "n1",
		Peers:       []string{"n2", "n3", "n4", "n5"},
		Senders:     map[string]*transport.Peer{},
		Store:       store,
		ElectionMin: 150 * time.Millisecond,
		ElectionMax: 300 * time.Millisecond,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestVoteUpToDateAndSingleVotePerTerm(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.handleRequestVote(protocol.RequestVote{Type: protocol.TypeRequestVote, Term: 1, CandidateID: "n2", LastLogIndex: 0, LastLogTerm: 0})
	if n.currentTerm != 1 || n.votedFor != "n2" {
		t.Fatalf("expected vote for n2 in term 1, got term=%d votedFor=%q", n.currentTerm, n.votedFor)
	}
	n.handleRequestVote(protocol.RequestVote{Type: protocol.TypeRequestVote, Term: 1, CandidateID: "n3", LastLogIndex: 0, LastLogTerm: 0})
	if n.votedFor != "n2" {
		t.Fatalf("expected votedFor to stay n2 (single vote per term), got %q", n.votedFor)
	}
}

func TestVoteDeniedWhenCandidateLogStale(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.currentTerm = 2
	n.logEntries = []protocol.LogEntry{{Term: 2, Command: "put a 1"}}
	n.handleRequestVote(protocol.RequestVote{Type: protocol.TypeRequestVote, Term: 3, CandidateID: "n2", LastLogIndex: 5, LastLogTerm: 1})
	if n.currentTerm != 3 {
		t.Fatalf("expected step up to term 3, got %d", n.currentTerm)
	}
	if n.votedFor != "" {
		t.Fatalf("expected vote denied for stale candidate log, got votedFor=%q", n.votedFor)
	}
}

func TestAppendEntriesTruncatesConflictingTail(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.currentTerm = 1
	n.logEntries = []protocol.LogEntry{{Term: 1, Command: "a"}, {Term: 1, Command: "b"}, {Term: 1, Command: "x"}}
	n.handleAppendEntries(protocol.AppendEntries{
		Type: protocol.TypeAppendEntries, Term: 1, LeaderID: "n2",
		PrefixLen: 2, PrefixTerm: 1, LeaderCommit: 0,
		Suffix: []protocol.LogEntry{{Term: 2, Command: "c"}},
	})
	if len(n.logEntries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(n.logEntries))
	}
	if n.logEntries[2].Term != 2 || n.logEntries[2].Command != "c" {
		t.Fatalf("expected conflicting tail replaced by {2,c}, got %+v", n.logEntries[2])
	}
}

func TestAppendEntriesRejectsWhenPrefixTooLong(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.currentTerm = 1
	n.logEntries = []protocol.LogEntry{{Term: 1, Command: "a"}}
	before := len(n.logEntries)
	n.handleAppendEntries(protocol.AppendEntries{
		Type: protocol.TypeAppendEntries, Term: 1, LeaderID: "n2",
		PrefixLen: 3, PrefixTerm: 1, LeaderCommit: 0,
		Suffix: []protocol.LogEntry{{Term: 1, Command: "z"}},
	})
	if len(n.logEntries) != before {
		t.Fatalf("expected log unchanged on logOk=false, got len %d", len(n.logEntries))
	}
}

func TestCommitTermCaveat(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.role = protocol.RoleLeader
	n.currentTerm = 2
	n.logEntries = []protocol.LogEntry{{Term: 1, Command: "old"}}
	n.ackedLength = map[string]int{"n1": 1, "n2": 1, "n3": 1}
	n.commitLogEntries()
	if n.commitIndex != 0 {
		t.Fatalf("old-term entry must not commit directly, commitIndex=%d", n.commitIndex)
	}
	n.logEntries = append(n.logEntries, protocol.LogEntry{Term: 2, Command: "new"})
	n.ackedLength = map[string]int{"n1": 2, "n2": 2, "n3": 2}
	n.commitLogEntries()
	if n.commitIndex != 2 {
		t.Fatalf("current-term entry should commit prefix transitively to 2, commitIndex=%d", n.commitIndex)
	}
}

func TestHigherTermStepsDownLeader(t *testing.T) {
	n := newNode(t, storage.NewMemStore())
	n.role = protocol.RoleLeader
	n.currentTerm = 2
	n.maybeStepDown(5)
	if n.role != protocol.RoleFollower || n.currentTerm != 5 || n.votedFor != "" {
		t.Fatalf("expected follower at term 5 with cleared vote, got role=%s term=%d votedFor=%q", n.role, n.currentTerm, n.votedFor)
	}
}
