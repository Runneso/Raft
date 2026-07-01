package raft

import (
	"strings"

	"HM7/internal/protocol"
)

func (n *Node) applyTo(commit int) {
	if commit > len(n.logEntries) {
		commit = len(n.logEntries)
	}
	for i := n.commitIndex; i < commit; i++ {
		n.applyEntry(n.logEntries[i])
	}
	if commit > n.commitIndex {
		n.commitIndex = commit
		n.lastApplied = commit
		n.firePending()
		n.log.Info("commit advanced", "commitIndex", n.commitIndex)
	}
}

func (n *Node) applyEntry(e protocol.LogEntry) {
	fields := strings.Fields(e.Command)
	if len(fields) >= 3 && fields[0] == "put" {
		n.kv[fields[1]] = strings.Join(fields[2:], " ")
	}
}
