package storage

import (
	"sync"

	"HM7/internal/protocol"
)

type MemStore struct {
	mu          sync.Mutex
	currentTerm int
	votedFor    string
	log         []protocol.LogEntry
}

func NewMemStore() *MemStore {
	return &MemStore{}
}

func (m *MemStore) SaveMeta(currentTerm int, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentTerm = currentTerm
	m.votedFor = votedFor
	return nil
}

func (m *MemStore) AppendLog(entry protocol.LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.log = append(m.log, entry)
	return nil
}

func (m *MemStore) TruncateLog(prefixLen int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if prefixLen < 0 {
		prefixLen = 0
	}
	if prefixLen > len(m.log) {
		prefixLen = len(m.log)
	}
	kept := make([]protocol.LogEntry, prefixLen)
	copy(kept, m.log[:prefixLen])
	m.log = kept
	return nil
}

func (m *MemStore) Load() (int, string, []protocol.LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]protocol.LogEntry, len(m.log))
	copy(out, m.log)
	return m.currentTerm, m.votedFor, out, nil
}

func (m *MemStore) Close() error {
	return nil
}
