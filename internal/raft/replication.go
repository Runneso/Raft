package raft

import "HM7/internal/protocol"

func (n *Node) replicateAll() {
	for _, peer := range n.peers {
		n.replicate(peer)
	}
}

func (n *Node) replicate(peer string) {
	prefixLen := n.sentLength[peer]
	if prefixLen > len(n.logEntries) {
		prefixLen = len(n.logEntries)
	}
	suffix := append([]protocol.LogEntry(nil), n.logEntries[prefixLen:]...)
	prefixTerm := 0
	if prefixLen > 0 {
		prefixTerm = n.logEntries[prefixLen-1].Term
	}
	n.sendCoalesced(peer, protocol.AppendEntries{
		Type:         protocol.TypeAppendEntries,
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrefixLen:    prefixLen,
		PrefixTerm:   prefixTerm,
		LeaderCommit: n.commitIndex,
		Suffix:       suffix,
	})
	if len(suffix) > 0 {
		n.log.Debug("replicate", "to", peer, "prefixLen", prefixLen, "entries", len(suffix), "leaderCommit", n.commitIndex)
	} else {
		n.log.Debug("send heartbeat", "to", peer, "prefixLen", prefixLen, "leaderCommit", n.commitIndex)
	}
}

func (n *Node) handleAppendEntries(m protocol.AppendEntries) {
	n.maybeStepDown(m.Term)

	if m.Term == n.currentTerm {
		if n.role == protocol.RoleLeader {
			n.failPending()
		}
		if n.currentLeader != m.LeaderID {
			n.log.Info("following leader", "leader", m.LeaderID, "term", n.currentTerm)
		}
		n.role = protocol.RoleFollower
		n.currentLeader = m.LeaderID
		n.resetElectionTimer()
	}

	logOk := len(n.logEntries) >= m.PrefixLen &&
		(m.PrefixLen == 0 || n.logEntries[m.PrefixLen-1].Term == m.PrefixTerm)

	ack := 0
	success := false
	if m.Term == n.currentTerm && logOk {
		n.appendEntriesLocal(m.PrefixLen, m.LeaderCommit, m.Suffix)
		ack = m.PrefixLen + len(m.Suffix)
		success = true
	}
	if len(m.Suffix) > 0 {
		n.log.Info("recv append_entries", "from", m.LeaderID, "term", m.Term, "prefixLen", m.PrefixLen, "entries", len(m.Suffix), "success", success)
	} else {
		n.log.Debug("recv heartbeat", "from", m.LeaderID, "term", m.Term, "success", success)
	}
	n.send(m.LeaderID, protocol.AppendEntriesResp{
		Type:    protocol.TypeAppendEntriesResp,
		NodeID:  n.id,
		Term:    n.currentTerm,
		Ack:     ack,
		Success: success,
	})
}

func (n *Node) appendEntriesLocal(prefixLen, leaderCommit int, suffix []protocol.LogEntry) {
	if len(suffix) > 0 && len(n.logEntries) > prefixLen {
		index := min(len(n.logEntries), prefixLen+len(suffix)) - 1
		if n.logEntries[index].Term != suffix[index-prefixLen].Term {
			n.logEntries = n.logEntries[:prefixLen]
			if err := n.store.TruncateLog(prefixLen); err != nil {
				n.fatal("truncate log", err)
			}
			n.log.Info("log truncated", "prefixLen", prefixLen)
		}
	}
	if prefixLen+len(suffix) > len(n.logEntries) {
		added := 0
		for i := len(n.logEntries) - prefixLen; i < len(suffix); i++ {
			n.logEntries = append(n.logEntries, suffix[i])
			if err := n.store.AppendLog(suffix[i]); err != nil {
				n.fatal("append log", err)
			}
			added++
		}
		n.log.Info("appended entries", "count", added, "logLength", len(n.logEntries))
	}
	if leaderCommit > n.commitIndex {
		n.applyTo(leaderCommit)
	}
}

func (n *Node) handleAppendEntriesResponse(m protocol.AppendEntriesResp) {
	if m.Term > n.currentTerm {
		n.maybeStepDown(m.Term)
		return
	}
	if n.role != protocol.RoleLeader || m.Term != n.currentTerm {
		return
	}
	if m.Success && m.Ack >= n.ackedLength[m.NodeID] {
		n.sentLength[m.NodeID] = m.Ack
		n.ackedLength[m.NodeID] = m.Ack
		n.log.Debug("recv append_resp", "from", m.NodeID, "ack", m.Ack, "success", true)
		n.commitLogEntries()
	} else if n.sentLength[m.NodeID] > 0 {
		n.sentLength[m.NodeID]--
		n.log.Debug("backtrack", "peer", m.NodeID, "sentLength", n.sentLength[m.NodeID])
		n.replicate(m.NodeID)
	}
}

func (n *Node) acks(length int) int {
	count := 0
	if n.ackedLength[n.id] >= length {
		count++
	}
	for _, peer := range n.peers {
		if n.ackedLength[peer] >= length {
			count++
		}
	}
	return count
}

func (n *Node) commitLogEntries() {
	minAcks := n.majority()
	maxReady := n.commitIndex
	for length := n.commitIndex + 1; length <= len(n.logEntries); length++ {
		if n.acks(length) >= minAcks {
			maxReady = length
		}
	}
	if maxReady > n.commitIndex && n.logEntries[maxReady-1].Term == n.currentTerm {
		n.applyTo(maxReady)
	}
}
