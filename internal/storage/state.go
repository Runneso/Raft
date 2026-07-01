package storage

import "HM7/internal/protocol"

type DurableState interface {
	SaveMeta(currentTerm int, votedFor string) error
	AppendLog(entry protocol.LogEntry) error
	TruncateLog(prefixLen int) error
	Load() (currentTerm int, votedFor string, log []protocol.LogEntry, err error)
	Close() error
}
