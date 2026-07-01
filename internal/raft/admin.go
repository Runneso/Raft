package raft

import (
	"time"

	"HM7/internal/protocol"
)

func (n *Node) handleSetPartition(m protocol.SetPartition, reply func(any) error) {
	blocked := map[string]bool{}
	for _, p := range m.BlockedPeers {
		blocked[p] = true
	}
	n.blockedPeers = blocked
	n.log.Info("partition set", "blocked", m.BlockedPeers)
	_ = reply(protocol.ClientResponse{RequestID: m.RequestID, Status: protocol.StatusOK})
}

func (n *Node) handleHeal(reply func(any) error) {
	n.blockedPeers = map[string]bool{}
	n.log.Info("partition healed")
	_ = reply(protocol.ClientResponse{Status: protocol.StatusOK})
}

func (n *Node) handleSetDelay(m protocol.SetDelay, reply func(any) error) {
	d := time.Duration(m.Ms) * time.Millisecond
	for _, p := range n.senders {
		p.SetDelay(d)
	}
	n.log.Info("delay set", "ms", m.Ms)
	_ = reply(protocol.ClientResponse{RequestID: m.RequestID, Status: protocol.StatusOK})
}

func (n *Node) handleSetElectionTimeout(m protocol.SetElectionTimeout, reply func(any) error) {
	n.electionMin = time.Duration(m.MinMs) * time.Millisecond
	n.electionMax = time.Duration(m.MaxMs) * time.Millisecond
	n.log.Info("election timeout set", "minMs", m.MinMs, "maxMs", m.MaxMs)
	_ = reply(protocol.ClientResponse{RequestID: m.RequestID, Status: protocol.StatusOK})
}
