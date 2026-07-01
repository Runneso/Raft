package raft

import "HM7/internal/protocol"

func (n *Node) startElection() {
	n.currentTerm++
	n.votedFor = n.id
	n.role = protocol.RoleCandidate
	n.currentLeader = ""
	n.persistMeta()
	n.votesGranted = map[string]bool{n.id: true}
	n.resetElectionTimer()

	lastTerm := 0
	if len(n.logEntries) > 0 {
		lastTerm = n.logEntries[len(n.logEntries)-1].Term
	}
	rv := protocol.RequestVote{
		Type:         protocol.TypeRequestVote,
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: len(n.logEntries),
		LastLogTerm:  lastTerm,
	}
	for _, peer := range n.peers {
		n.send(peer, rv)
		n.log.Debug("send request_vote", "to", peer, "term", n.currentTerm, "lastLogIndex", rv.LastLogIndex)
	}
	n.log.Info("start election", "term", n.currentTerm, "lastLogIndex", rv.LastLogIndex)
}

func (n *Node) handleRequestVote(m protocol.RequestVote) {
	n.log.Debug("recv request_vote", "from", m.CandidateID, "term", m.Term, "lastLogIndex", m.LastLogIndex)
	n.maybeStepDown(m.Term)

	lastTerm := 0
	if len(n.logEntries) > 0 {
		lastTerm = n.logEntries[len(n.logEntries)-1].Term
	}
	logOk := m.LastLogTerm > lastTerm ||
		(m.LastLogTerm == lastTerm && m.LastLogIndex >= len(n.logEntries))

	granted := false
	if m.Term == n.currentTerm && logOk && (n.votedFor == "" || n.votedFor == m.CandidateID) {
		n.votedFor = m.CandidateID
		n.persistMeta()
		n.resetElectionTimer()
		granted = true
	}
	n.log.Info("vote", "to", m.CandidateID, "term", m.Term, "granted", granted)
	n.send(m.CandidateID, protocol.RequestVoteResp{
		Type:        protocol.TypeRequestVoteResp,
		NodeID:      n.id,
		Term:        n.currentTerm,
		VoteGranted: granted,
	})
}

func (n *Node) handleVoteResponse(m protocol.RequestVoteResp) {
	if m.Term > n.currentTerm {
		n.maybeStepDown(m.Term)
		return
	}
	if n.role != protocol.RoleCandidate || m.Term != n.currentTerm {
		return
	}
	if m.VoteGranted {
		n.votesGranted[m.NodeID] = true
		n.log.Info("recv vote", "from", m.NodeID, "term", n.currentTerm, "votes", len(n.votesGranted), "needed", n.majority())
		if len(n.votesGranted) >= n.majority() {
			n.becomeLeader()
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = protocol.RoleLeader
	n.currentLeader = n.id
	n.sentLength = map[string]int{}
	n.ackedLength = map[string]int{}
	for _, peer := range n.peers {
		n.sentLength[peer] = len(n.logEntries)
		n.ackedLength[peer] = 0
	}
	n.ackedLength[n.id] = len(n.logEntries)
	n.log.Info("became leader", "term", n.currentTerm, "logLength", len(n.logEntries))
	n.replicateAll()
}
