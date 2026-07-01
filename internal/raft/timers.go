package raft

import "time"

func (n *Node) randomElectionTimeout() time.Duration {
	span := n.electionMax - n.electionMin
	d := n.electionMin
	if span > 0 {
		d += time.Duration(n.rng.Int63n(int64(span)))
	}
	return d
}

func (n *Node) resetElectionTimer() {
	if !n.electionTimer.Stop() {
		select {
		case <-n.electionTimer.C:
		default:
		}
	}
	n.electionTimer.Reset(n.randomElectionTimeout())
}
