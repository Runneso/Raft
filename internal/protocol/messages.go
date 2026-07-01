package protocol

const (
	TypeRequestVote        = "REQUEST_VOTE"
	TypeRequestVoteResp    = "REQUEST_VOTE_RESP"
	TypeAppendEntries      = "APPEND_ENTRIES"
	TypeAppendEntriesResp  = "APPEND_ENTRIES_RESP"
	TypeClientPut          = "CLIENT_PUT"
	TypeClientGet          = "CLIENT_GET"
	TypeLeaderQuery        = "LEADER_QUERY"
	TypeStatusQuery        = "STATUS_QUERY"
	TypeLogDump            = "LOG_DUMP"
	TypeKill               = "KILL"
	TypeSetPartition       = "SET_PARTITION"
	TypeHeal               = "HEAL"
	TypeSetDelay           = "SET_DELAY"
	TypeSetElectionTimeout = "SET_ELECTION_TIMEOUT"
)

const (
	StatusOK    = "OK"
	StatusError = "ERROR"
)

const (
	ErrNotLeader   = "NOT_LEADER"
	ErrNoLeader    = "NO_LEADER"
	ErrTimeout     = "TIMEOUT"
	ErrBadRequest  = "BAD_REQUEST"
	ErrUnknownNode = "UNKNOWN_NODE"
)

const (
	RoleFollower  = "FOLLOWER"
	RoleCandidate = "CANDIDATE"
	RoleLeader    = "LEADER"
)

type LogEntry struct {
	Term    int    `json:"term"`
	Command string `json:"command"`
}

type Envelope struct {
	Type string `json:"type"`
}

type RequestVote struct {
	Type         string `json:"type"`
	Term         int    `json:"term"`
	CandidateID  string `json:"candidateId"`
	LastLogIndex int    `json:"lastLogIndex"`
	LastLogTerm  int    `json:"lastLogTerm"`
}

type RequestVoteResp struct {
	Type        string `json:"type"`
	NodeID      string `json:"nodeId"`
	Term        int    `json:"term"`
	VoteGranted bool   `json:"voteGranted"`
}

type AppendEntries struct {
	Type         string     `json:"type"`
	Term         int        `json:"term"`
	LeaderID     string     `json:"leaderId"`
	PrefixLen    int        `json:"prefixLen"`
	PrefixTerm   int        `json:"prefixTerm"`
	LeaderCommit int        `json:"leaderCommit"`
	Suffix       []LogEntry `json:"suffix"`
}

type AppendEntriesResp struct {
	Type    string `json:"type"`
	NodeID  string `json:"nodeId"`
	Term    int    `json:"term"`
	Ack     int    `json:"ack"`
	Success bool   `json:"success"`
}

type ClientPut struct {
	Type      string `json:"type"`
	RequestID string `json:"requestId"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

type ClientGet struct {
	Type      string `json:"type"`
	RequestID string `json:"requestId"`
	Key       string `json:"key"`
}

type SetPartition struct {
	Type         string   `json:"type"`
	RequestID    string   `json:"requestId"`
	BlockedPeers []string `json:"blockedPeers"`
}

type SetDelay struct {
	Type      string `json:"type"`
	RequestID string `json:"requestId"`
	Ms        int    `json:"ms"`
}

type SetElectionTimeout struct {
	Type      string `json:"type"`
	RequestID string `json:"requestId"`
	MinMs     int    `json:"minMs"`
	MaxMs     int    `json:"maxMs"`
}

type ClientResponse struct {
	RequestID  string `json:"requestId"`
	Status     string `json:"status"`
	Value      string `json:"value,omitempty"`
	Error      string `json:"error,omitempty"`
	LeaderHint string `json:"leaderHint,omitempty"`
}

type StatusResponse struct {
	NodeID      string `json:"nodeId"`
	Role        string `json:"role"`
	CurrentTerm int    `json:"currentTerm"`
	CommitIndex int    `json:"commitIndex"`
	LogLength   int    `json:"logLength"`
}

type LeaderResponse struct {
	NodeID      string `json:"nodeId"`
	Role        string `json:"role"`
	CurrentTerm int    `json:"currentTerm"`
	LeaderHint  string `json:"leaderHint"`
}

type LogDumpResponse struct {
	NodeID  string     `json:"nodeId"`
	Entries []LogEntry `json:"entries"`
}
