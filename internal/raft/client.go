package raft

import "HM7/internal/protocol"

type pendingReply struct {
	requestID string
	reply     func(any) error
}

func (n *Node) handleClientPut(m protocol.ClientPut, reply func(any) error) {
	if n.role != protocol.RoleLeader {
		_ = reply(n.clientRedirect(m.RequestID))
		return
	}
	entry := protocol.LogEntry{Term: n.currentTerm, Command: "put " + m.Key + " " + m.Value}
	n.logEntries = append(n.logEntries, entry)
	if err := n.store.AppendLog(entry); err != nil {
		n.fatal("append log", err)
	}
	n.ackedLength[n.id] = len(n.logEntries)
	n.pendingReplies[len(n.logEntries)] = pendingReply{requestID: m.RequestID, reply: reply}
	n.log.Info("client put", "key", m.Key, "index", len(n.logEntries), "term", n.currentTerm)
	n.replicateAll()
}

func (n *Node) handleClientGet(m protocol.ClientGet, reply func(any) error) {
	if n.role != protocol.RoleLeader {
		_ = reply(n.clientRedirect(m.RequestID))
		return
	}
	n.log.Debug("client get", "key", m.Key)
	_ = reply(protocol.ClientResponse{RequestID: m.RequestID, Status: protocol.StatusOK, Value: n.kv[m.Key]})
}

func (n *Node) handleStatusQuery(reply func(any) error) {
	_ = reply(protocol.StatusResponse{
		NodeID:      n.id,
		Role:        n.role,
		CurrentTerm: n.currentTerm,
		CommitIndex: n.commitIndex,
		LogLength:   len(n.logEntries),
	})
}

func (n *Node) handleLeaderQuery(reply func(any) error) {
	_ = reply(protocol.LeaderResponse{
		NodeID:      n.id,
		Role:        n.role,
		CurrentTerm: n.currentTerm,
		LeaderHint:  n.currentLeader,
	})
}

func (n *Node) handleLogDump(reply func(any) error) {
	entries := append([]protocol.LogEntry(nil), n.logEntries...)
	_ = reply(protocol.LogDumpResponse{NodeID: n.id, Entries: entries})
}

func (n *Node) clientRedirect(requestID string) protocol.ClientResponse {
	if n.currentLeader == "" {
		return protocol.ClientResponse{RequestID: requestID, Status: protocol.StatusError, Error: protocol.ErrNoLeader}
	}
	return protocol.ClientResponse{RequestID: requestID, Status: protocol.StatusError, Error: protocol.ErrNotLeader, LeaderHint: n.currentLeader}
}

func (n *Node) firePending() {
	for idx, p := range n.pendingReplies {
		if idx <= n.commitIndex {
			_ = p.reply(protocol.ClientResponse{RequestID: p.requestID, Status: protocol.StatusOK})
			delete(n.pendingReplies, idx)
		}
	}
}

func (n *Node) failPending() {
	for idx, p := range n.pendingReplies {
		_ = p.reply(protocol.ClientResponse{RequestID: p.requestID, Status: protocol.StatusError, Error: protocol.ErrNotLeader, LeaderHint: n.currentLeader})
		delete(n.pendingReplies, idx)
	}
}
