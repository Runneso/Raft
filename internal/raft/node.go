package raft

import (
	"encoding/json"
	"log/slog"
	"math/rand"
	"os"
	"time"

	"HM7/internal/protocol"
	"HM7/internal/storage"
	"HM7/internal/transport"
)

type Config struct {
	ID          string
	Peers       []string
	Senders     map[string]*transport.Peer
	Store       storage.DurableState
	Incoming    <-chan transport.Inbound
	ElectionMin time.Duration
	ElectionMax time.Duration
	Logger      *slog.Logger
}

type Node struct {
	id      string
	peers   []string
	senders map[string]*transport.Peer
	store   storage.DurableState
	log     *slog.Logger

	currentTerm int
	votedFor    string
	logEntries  []protocol.LogEntry

	role          string
	commitIndex   int
	lastApplied   int
	currentLeader string
	kv            map[string]string

	sentLength  map[string]int
	ackedLength map[string]int

	votesGranted map[string]bool

	electionMin     time.Duration
	electionMax     time.Duration
	electionTimer   *time.Timer
	heartbeatTicker *time.Ticker

	blockedPeers map[string]bool

	incoming       <-chan transport.Inbound
	pendingReplies map[int]pendingReply
	rng            *rand.Rand
}

func New(cfg Config) (*Node, error) {
	currentTerm, votedFor, logEntries, err := cfg.Store.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{
		id:             cfg.ID,
		peers:          cfg.Peers,
		senders:        cfg.Senders,
		store:          cfg.Store,
		log:            cfg.Logger,
		currentTerm:    currentTerm,
		votedFor:       votedFor,
		logEntries:     logEntries,
		role:           protocol.RoleFollower,
		kv:             map[string]string{},
		sentLength:     map[string]int{},
		ackedLength:    map[string]int{},
		votesGranted:   map[string]bool{},
		electionMin:    cfg.ElectionMin,
		electionMax:    cfg.ElectionMax,
		blockedPeers:   map[string]bool{},
		incoming:       cfg.Incoming,
		pendingReplies: map[int]pendingReply{},
		rng:            rand.New(rand.NewSource(seedFor(cfg.ID))),
	}
	n.electionTimer = time.NewTimer(n.randomElectionTimeout())
	n.heartbeatTicker = time.NewTicker(50 * time.Millisecond)
	return n, nil
}

func (n *Node) Run() {
	n.resetElectionTimer()
	for {
		select {
		case in := <-n.incoming:
			n.handleInbound(in)
		case <-n.electionTimer.C:
			if n.role == protocol.RoleLeader {
				n.resetElectionTimer()
			} else {
				n.startElection()
			}
		case <-n.heartbeatTicker.C:
			if n.role == protocol.RoleLeader {
				n.replicateAll()
			}
		}
	}
}

func (n *Node) handleInbound(in transport.Inbound) {
	var env protocol.Envelope
	if err := json.Unmarshal(in.Data, &env); err != nil {
		return
	}
	switch env.Type {
	case protocol.TypeRequestVote:
		var m protocol.RequestVote
		if json.Unmarshal(in.Data, &m) == nil && !n.blockedPeers[m.CandidateID] {
			n.handleRequestVote(m)
		}
	case protocol.TypeRequestVoteResp:
		var m protocol.RequestVoteResp
		if json.Unmarshal(in.Data, &m) == nil && !n.blockedPeers[m.NodeID] {
			n.handleVoteResponse(m)
		}
	case protocol.TypeAppendEntries:
		var m protocol.AppendEntries
		if json.Unmarshal(in.Data, &m) == nil && !n.blockedPeers[m.LeaderID] {
			n.handleAppendEntries(m)
		}
	case protocol.TypeAppendEntriesResp:
		var m protocol.AppendEntriesResp
		if json.Unmarshal(in.Data, &m) == nil && !n.blockedPeers[m.NodeID] {
			n.handleAppendEntriesResponse(m)
		}
	case protocol.TypeClientPut:
		var m protocol.ClientPut
		if json.Unmarshal(in.Data, &m) == nil {
			n.handleClientPut(m, in.Reply)
		}
	case protocol.TypeClientGet:
		var m protocol.ClientGet
		if json.Unmarshal(in.Data, &m) == nil {
			n.handleClientGet(m, in.Reply)
		}
	case protocol.TypeStatusQuery:
		n.handleStatusQuery(in.Reply)
	case protocol.TypeLeaderQuery:
		n.handleLeaderQuery(in.Reply)
	case protocol.TypeLogDump:
		n.handleLogDump(in.Reply)
	case protocol.TypeKill:
		n.log.Info("received kill, exiting")
		os.Exit(0)
	case protocol.TypeSetPartition:
		var m protocol.SetPartition
		if json.Unmarshal(in.Data, &m) == nil {
			n.handleSetPartition(m, in.Reply)
		}
	case protocol.TypeHeal:
		n.handleHeal(in.Reply)
	case protocol.TypeSetDelay:
		var m protocol.SetDelay
		if json.Unmarshal(in.Data, &m) == nil {
			n.handleSetDelay(m, in.Reply)
		}
	case protocol.TypeSetElectionTimeout:
		var m protocol.SetElectionTimeout
		if json.Unmarshal(in.Data, &m) == nil {
			n.handleSetElectionTimeout(m, in.Reply)
		}
	}
}

func (n *Node) maybeStepDown(term int) {
	if term > n.currentTerm {
		wasLeader := n.role == protocol.RoleLeader
		n.currentTerm = term
		n.votedFor = ""
		n.role = protocol.RoleFollower
		n.currentLeader = ""
		n.persistMeta()
		n.log.Info("stepped down to follower", "term", n.currentTerm)
		if wasLeader {
			n.failPending()
		}
	}
}

func (n *Node) send(to string, msg any) {
	if n.blockedPeers[to] {
		return
	}
	p := n.senders[to]
	if p == nil {
		return
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	p.Send(b)
}

func (n *Node) sendCoalesced(to string, msg any) {
	if n.blockedPeers[to] {
		return
	}
	p := n.senders[to]
	if p == nil {
		return
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	p.SendCoalesced(b)
}

func (n *Node) persistMeta() {
	if err := n.store.SaveMeta(n.currentTerm, n.votedFor); err != nil {
		n.fatal("save meta", err)
	}
}

func (n *Node) fatal(msg string, err error) {
	n.log.Error(msg, "err", err)
	os.Exit(1)
}

func (n *Node) majority() int {
	return (len(n.peers)+1)/2 + 1
}

func seedFor(id string) int64 {
	var h int64 = 1469598103934665603
	for i := 0; i < len(id); i++ {
		h ^= int64(id[i])
		h *= 1099511628211
	}
	return time.Now().UnixNano() ^ h
}
