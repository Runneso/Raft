package cli

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"HM7/internal/cluster"
	"HM7/internal/protocol"
)

type State struct {
	Cfg         *cluster.Config
	ClusterPath string
	NodeBin     string
	Fsync       bool
	ElectionMin int
	ElectionMax int
}

func StripBOM(s string) string {
	if len(s) >= 3 && s[0] == 0xEF && s[1] == 0xBB && s[2] == 0xBF {
		return s[3:]
	}
	return s
}

func ExecuteLine(st *State, line string, out io.Writer) {
	fields := strings.Fields(StripBOM(line))
	if len(fields) == 0 {
		return
	}
	switch fields[0] {
	case "put":
		cmdPut(st, fields[1:], out)
	case "get":
		cmdGet(st, fields[1:], out)
	case "status":
		cmdStatus(st, out)
	case "leader":
		cmdLeader(st, out)
	case "logDump":
		cmdLogDump(st, fields[1:], out)
	case "killNode":
		cmdKill(st, fields[1:], out)
	case "startNode":
		cmdStart(st, fields[1:], out)
	case "partition":
		cmdPartition(st, fields[1:], out)
	case "healPartition":
		cmdHeal(st, out)
	case "setDelay":
		cmdSetDelay(st, fields[1:], out)
	case "setElectionTimeout":
		cmdSetElectionTimeout(st, fields[1:], out)
	case "bench":
		cmdBench(st, fields[1:], out)
	case "help":
		cmdHelp(out)
	default:
		fmt.Fprintln(out, "unknown command:", fields[0])
	}
}

func cmdPut(st *State, args []string, out io.Writer) {
	if len(args) < 2 {
		fmt.Fprintln(out, "usage: put <key> <value>")
		return
	}
	req := protocol.ClientPut{
		Type:      protocol.TypeClientPut,
		RequestID: uuid.NewString(),
		Key:       args[0],
		Value:     strings.Join(args[1:], " "),
	}
	resp := sendToLeader(st, req)
	if resp.Status == protocol.StatusOK {
		fmt.Fprintf(out, "OK (committed) %s=%s\n", args[0], strings.Join(args[1:], " "))
		return
	}
	fmt.Fprintf(out, "ERROR %s%s\n", resp.Error, hintSuffix(resp.LeaderHint))
}

func cmdGet(st *State, args []string, out io.Writer) {
	if len(args) < 1 {
		fmt.Fprintln(out, "usage: get <key>")
		return
	}
	req := protocol.ClientGet{
		Type:      protocol.TypeClientGet,
		RequestID: uuid.NewString(),
		Key:       args[0],
	}
	resp := sendToLeader(st, req)
	if resp.Status == protocol.StatusOK {
		fmt.Fprintf(out, "%s=%s\n", args[0], resp.Value)
		return
	}
	fmt.Fprintf(out, "ERROR %s%s\n", resp.Error, hintSuffix(resp.LeaderHint))
}

func cmdStatus(st *State, out io.Writer) {
	fmt.Fprintf(out, "%-5s %-10s %-12s %-12s %-10s\n", "node", "role", "currentTerm", "commitIndex", "logLength")
	for _, n := range st.Cfg.Nodes {
		var resp protocol.StatusResponse
		if err := sendJSONLine(n.Address(), protocol.Envelope{Type: protocol.TypeStatusQuery}, &resp); err != nil {
			fmt.Fprintf(out, "%-5s %-10s\n", n.ID, "unreachable")
			continue
		}
		fmt.Fprintf(out, "%-5s %-10s %-12d %-12d %-10d\n", resp.NodeID, resp.Role, resp.CurrentTerm, resp.CommitIndex, resp.LogLength)
	}
}

func cmdLeader(st *State, out io.Writer) {
	for _, n := range st.Cfg.Nodes {
		var resp protocol.LeaderResponse
		if err := sendJSONLine(n.Address(), protocol.Envelope{Type: protocol.TypeLeaderQuery}, &resp); err != nil {
			fmt.Fprintf(out, "%-5s unreachable\n", n.ID)
			continue
		}
		fmt.Fprintf(out, "%-5s role=%-10s term=%-3d leaderHint=%s\n", resp.NodeID, resp.Role, resp.CurrentTerm, resp.LeaderHint)
	}
}

func cmdLogDump(st *State, args []string, out io.Writer) {
	target := ""
	for i := 0; i < len(args); i++ {
		if args[i] == "--node" && i+1 < len(args) {
			target = args[i+1]
			i++
		}
	}
	nodes := st.Cfg.Nodes
	if target != "" {
		n, err := st.Cfg.ByID(target)
		if err != nil {
			fmt.Fprintln(out, err)
			return
		}
		nodes = []cluster.Node{n}
	}
	for _, n := range nodes {
		var resp protocol.LogDumpResponse
		if err := sendJSONLine(n.Address(), protocol.Envelope{Type: protocol.TypeLogDump}, &resp); err != nil {
			fmt.Fprintf(out, "%-5s unreachable\n", n.ID)
			continue
		}
		fmt.Fprintf(out, "== %s (%d entries) ==\n", resp.NodeID, len(resp.Entries))
		for i, e := range resp.Entries {
			fmt.Fprintf(out, "  [%d] term=%d %s\n", i, e.Term, e.Command)
		}
	}
}

func cmdKill(st *State, args []string, out io.Writer) {
	if len(args) < 1 {
		fmt.Fprintln(out, "usage: killNode <nodeId>")
		return
	}
	addr, err := st.Cfg.Address(args[0])
	if err != nil {
		fmt.Fprintln(out, err)
		return
	}
	if err := sendJSONLine(addr, protocol.Envelope{Type: protocol.TypeKill}, nil); err != nil {
		fmt.Fprintf(out, "killNode %s: %v (already down?)\n", args[0], err)
		return
	}
	fmt.Fprintf(out, "killed %s\n", args[0])
}

func cmdStart(st *State, args []string, out io.Writer) {
	if len(args) < 1 {
		fmt.Fprintln(out, "usage: startNode <nodeId>")
		return
	}
	n, err := st.Cfg.ByID(args[0])
	if err != nil {
		fmt.Fprintln(out, err)
		return
	}
	nodeArgs := []string{
		"--id=" + n.ID,
		"--port=" + strconv.Itoa(n.Port),
		"--data-dir=" + n.DataDir,
		"--cluster=" + st.ClusterPath,
		fmt.Sprintf("--fsync=%v", st.Fsync),
		"--election-min=" + strconv.Itoa(st.ElectionMin),
		"--election-max=" + strconv.Itoa(st.ElectionMax),
	}
	cmd := exec.Command(st.NodeBin, nodeArgs...)
	_ = os.MkdirAll(n.DataDir, 0o755)
	logPath := filepath.Join(n.DataDir, n.ID+".log")
	if f, ferr := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); ferr == nil {
		cmd.Stdout = f
		cmd.Stderr = f
		defer f.Close()
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(out, "failed to start %s: %v\n", n.ID, err)
		return
	}
	fmt.Fprintf(out, "started %s (pid %d), log %s\n", n.ID, cmd.Process.Pid, logPath)
}

func cmdPartition(st *State, args []string, out io.Writer) {
	if len(args) < 2 {
		fmt.Fprintln(out, "usage: partition <g1ids> <g2ids>  (comma-separated, e.g. partition n1,n2 n3,n4,n5)")
		return
	}
	g1 := strings.Split(args[0], ",")
	g2 := strings.Split(args[1], ",")
	for _, id := range g1 {
		sendPartition(st, id, g2, out)
	}
	for _, id := range g2 {
		sendPartition(st, id, g1, out)
	}
	fmt.Fprintf(out, "partition set: {%s} | {%s}\n", strings.Join(g1, ","), strings.Join(g2, ","))
}

func sendPartition(st *State, id string, blocked []string, out io.Writer) {
	addr, err := st.Cfg.Address(id)
	if err != nil {
		fmt.Fprintln(out, err)
		return
	}
	var resp protocol.ClientResponse
	_ = sendJSONLine(addr, protocol.SetPartition{Type: protocol.TypeSetPartition, RequestID: uuid.NewString(), BlockedPeers: blocked}, &resp)
}

func cmdHeal(st *State, out io.Writer) {
	for _, n := range st.Cfg.Nodes {
		var resp protocol.ClientResponse
		_ = sendJSONLine(n.Address(), protocol.Envelope{Type: protocol.TypeHeal}, &resp)
	}
	fmt.Fprintln(out, "partition healed")
}

func cmdSetDelay(st *State, args []string, out io.Writer) {
	if len(args) < 2 {
		fmt.Fprintln(out, "usage: setDelay <nodeId> <ms>")
		return
	}
	ms, err := strconv.Atoi(args[1])
	if err != nil {
		fmt.Fprintln(out, "bad ms:", args[1])
		return
	}
	addr, err := st.Cfg.Address(args[0])
	if err != nil {
		fmt.Fprintln(out, err)
		return
	}
	var resp protocol.ClientResponse
	if err := sendJSONLine(addr, protocol.SetDelay{Type: protocol.TypeSetDelay, RequestID: uuid.NewString(), Ms: ms}, &resp); err != nil {
		fmt.Fprintln(out, err)
		return
	}
	fmt.Fprintf(out, "delay %dms set on %s\n", ms, args[0])
}

func cmdSetElectionTimeout(st *State, args []string, out io.Writer) {
	if len(args) < 2 {
		fmt.Fprintln(out, "usage: setElectionTimeout <minMs> <maxMs>")
		return
	}
	minMs, err1 := strconv.Atoi(args[0])
	maxMs, err2 := strconv.Atoi(args[1])
	if err1 != nil || err2 != nil {
		fmt.Fprintln(out, "bad ms values")
		return
	}
	for _, n := range st.Cfg.Nodes {
		var resp protocol.ClientResponse
		_ = sendJSONLine(n.Address(), protocol.SetElectionTimeout{Type: protocol.TypeSetElectionTimeout, RequestID: uuid.NewString(), MinMs: minMs, MaxMs: maxMs}, &resp)
	}
	fmt.Fprintf(out, "election timeout set to [%d, %d] ms on all nodes\n", minMs, maxMs)
}

func cmdHelp(out io.Writer) {
	fmt.Fprintln(out, "commands:")
	fmt.Fprintln(out, "  put <k> <v> | get <k> | status | leader | logDump [--node <id>]")
	fmt.Fprintln(out, "  killNode <id> | startNode <id> | partition <g1> <g2> | healPartition")
	fmt.Fprintln(out, "  setDelay <id> <ms> | setElectionTimeout <minMs> <maxMs>")
	fmt.Fprintln(out, "  bench --puts <N> --threads <T> [--read-ratio <r>] | help | exit")
}


func sendToLeader(st *State, req any) protocol.ClientResponse {
	addr := resolveLeaderAddr(st)
	for attempt := 0; attempt < 10; attempt++ {
		if addr == "" {
			time.Sleep(200 * time.Millisecond)
			addr = resolveLeaderAddr(st)
			continue
		}
		var resp protocol.ClientResponse
		if err := sendJSONLine(addr, req, &resp); err != nil {
			time.Sleep(200 * time.Millisecond)
			addr = resolveLeaderAddr(st)
			continue
		}
		if resp.Status == protocol.StatusOK {
			return resp
		}
		if resp.Error == protocol.ErrNotLeader && resp.LeaderHint != "" {
			if a, err := st.Cfg.Address(resp.LeaderHint); err == nil {
				addr = a
				continue
			}
		}
		if resp.Error == protocol.ErrNoLeader || resp.Error == protocol.ErrNotLeader {
			time.Sleep(200 * time.Millisecond)
			addr = resolveLeaderAddr(st)
			continue
		}
		return resp
	}
	return protocol.ClientResponse{Status: protocol.StatusError, Error: protocol.ErrTimeout}
}

func resolveLeaderAddr(st *State) string {
	bestTerm := -1
	bestAddr := ""
	hint := ""
	hintTerm := -1
	for _, n := range st.Cfg.Nodes {
		var resp protocol.LeaderResponse
		if err := sendJSONLine(n.Address(), protocol.Envelope{Type: protocol.TypeLeaderQuery}, &resp); err != nil {
			continue
		}
		if resp.Role == protocol.RoleLeader && resp.CurrentTerm > bestTerm {
			bestTerm = resp.CurrentTerm
			bestAddr = n.Address()
		}
		if resp.LeaderHint != "" && resp.CurrentTerm > hintTerm {
			hint = resp.LeaderHint
			hintTerm = resp.CurrentTerm
		}
	}
	if bestAddr != "" {
		return bestAddr
	}
	if hint != "" {
		if a, err := st.Cfg.Address(hint); err == nil {
			return a
		}
	}
	return ""
}

func hintSuffix(hint string) string {
	if hint == "" {
		return ""
	}
	return " (leader=" + hint + ")"
}
