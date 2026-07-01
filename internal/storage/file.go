package storage

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"HM7/internal/protocol"
)

type meta struct {
	CurrentTerm int    `json:"currentTerm"`
	VotedFor    string `json:"votedFor"`
}

type FileStore struct {
	mu       sync.Mutex
	metaPath string
	logPath  string
	logFile  *os.File
	fsync    bool
}

func NewFileStore(dataDir, nodeID string, fsync bool) (*FileStore, error) {
	dir := filepath.Join(dataDir, nodeID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	logPath := filepath.Join(dir, "log.jsonl")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := logFile.Seek(0, io.SeekEnd); err != nil {
		logFile.Close()
		return nil, err
	}
	return &FileStore{
		metaPath: filepath.Join(dir, "meta.json"),
		logPath:  logPath,
		logFile:  logFile,
		fsync:    fsync,
	}, nil
}

func (f *FileStore) SaveMeta(currentTerm int, votedFor string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, err := json.Marshal(meta{CurrentTerm: currentTerm, VotedFor: votedFor})
	if err != nil {
		return err
	}
	tmp := f.metaPath + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if f.fsync {
		if err := file.Sync(); err != nil {
			file.Close()
			return err
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, f.metaPath)
}

func (f *FileStore) AppendLog(entry protocol.LogEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	line, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	if _, err := f.logFile.Write(line); err != nil {
		return err
	}
	if _, err := f.logFile.Write([]byte{'\n'}); err != nil {
		return err
	}
	if f.fsync {
		return f.logFile.Sync()
	}
	return nil
}

func (f *FileStore) TruncateLog(prefixLen int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	offset := int64(0)
	if prefixLen > 0 {
		data, err := os.ReadFile(f.logPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		offset = int64(len(data))
		lines := 0
		for i := 0; i < len(data); i++ {
			if data[i] == '\n' {
				lines++
				if lines == prefixLen {
					offset = int64(i + 1)
					break
				}
			}
		}
	}
	if err := f.logFile.Truncate(offset); err != nil {
		return err
	}
	if _, err := f.logFile.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	if f.fsync {
		return f.logFile.Sync()
	}
	return nil
}

func (f *FileStore) Load() (int, string, []protocol.LogEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	currentTerm := 0
	votedFor := ""
	data, err := os.ReadFile(f.metaPath)
	if err == nil {
		var m meta
		if err := json.Unmarshal(data, &m); err != nil {
			return 0, "", nil, err
		}
		currentTerm = m.CurrentTerm
		votedFor = m.VotedFor
	} else if !os.IsNotExist(err) {
		return 0, "", nil, err
	}
	entries, err := f.readLogLocked()
	if err != nil {
		return 0, "", nil, err
	}
	return currentTerm, votedFor, entries, nil
}

func (f *FileStore) readLogLocked() ([]protocol.LogEntry, error) {
	file, err := os.Open(f.logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()
	var entries []protocol.LogEntry
	reader := bufio.NewReader(file)
	for {
		raw, readErr := reader.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(raw))
		if trimmed != "" {
			var e protocol.LogEntry
			if err := json.Unmarshal([]byte(trimmed), &e); err != nil {
				if readErr != nil {
					break
				}
				return nil, err
			}
			entries = append(entries, e)
		}
		if readErr != nil {
			break
		}
	}
	return entries, nil
}

func (f *FileStore) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.logFile.Close()
}
