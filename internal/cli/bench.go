package cli

import (
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"HM7/internal/protocol"
)

func cmdBench(st *State, args []string, out io.Writer) {
	total := 1000
	threads := 10
	readRatio := 0.0
	for i := 0; i+1 < len(args); i++ {
		switch args[i] {
		case "--puts":
			total = atoiOr(args[i+1], total)
		case "--threads":
			threads = atoiOr(args[i+1], threads)
		case "--read-ratio":
			readRatio = atofOr(args[i+1], readRatio)
		}
	}
	if threads < 1 {
		threads = 1
	}
	leaderAddr := resolveLeaderAddr(st)
	if leaderAddr == "" {
		fmt.Fprintln(out, "no leader")
		return
	}

	perThread := total / threads
	lat := make([][]time.Duration, threads)
	var wg sync.WaitGroup
	start := time.Now()
	for t := 0; t < threads; t++ {
		wg.Add(1)
		go func(tid int) {
			defer wg.Done()
			addr := leaderAddr
			local := make([]time.Duration, 0, perThread)
			for i := 0; i < perThread; i++ {
				opStart := time.Now()
				var req any
				if rand.Float64() < readRatio {
					req = protocol.ClientGet{Type: protocol.TypeClientGet, RequestID: uuid.NewString(), Key: fmt.Sprintf("b%d", tid)}
				} else {
					req = protocol.ClientPut{Type: protocol.TypeClientPut, RequestID: uuid.NewString(), Key: fmt.Sprintf("b%d", tid), Value: strconv.Itoa(i)}
				}
				var resp protocol.ClientResponse
				if err := sendJSONLine(addr, req, &resp); err != nil {
					addr = resolveLeaderAddr(st)
					continue
				}
				if resp.Status != protocol.StatusOK {
					if resp.LeaderHint != "" {
						if a, e := st.Cfg.Address(resp.LeaderHint); e == nil {
							addr = a
						}
					} else {
						addr = resolveLeaderAddr(st)
					}
					continue
				}
				local = append(local, time.Since(opStart))
			}
			lat[tid] = local
		}(t)
	}
	wg.Wait()
	elapsed := time.Since(start)

	all := make([]time.Duration, 0, total)
	for _, l := range lat {
		all = append(all, l...)
	}
	if len(all) == 0 {
		fmt.Fprintln(out, "no successful ops")
		return
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	var sum time.Duration
	for _, d := range all {
		sum += d
	}
	throughput := float64(len(all)) / elapsed.Seconds()
	fmt.Fprintf(out, "ops=%d threads=%d readRatio=%.2f elapsed=%.2fs\n", len(all), threads, readRatio, elapsed.Seconds())
	fmt.Fprintf(out, "throughput=%.1f ops/sec\n", throughput)
	fmt.Fprintf(out, "avg=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms\n",
		msOf(sum/time.Duration(len(all))), msOf(pctOf(all, 50)), msOf(pctOf(all, 95)), msOf(pctOf(all, 99)))
}

func pctOf(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := (p * len(sorted)) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func msOf(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func atoiOr(s string, def int) int {
	if v, err := strconv.Atoi(s); err == nil {
		return v
	}
	return def
}

func atofOr(s string, def float64) float64 {
	if v, err := strconv.ParseFloat(s, 64); err == nil {
		return v
	}
	return def
}
