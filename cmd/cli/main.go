package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"

	"HM7/internal/cli"
	"HM7/internal/cluster"
)

func main() {
	clusterPath := flag.String("cluster", "peers.json", "path to peers.json")
	nodeBin := flag.String("node-bin", "node", "path to node binary used by startNode")
	fsync := flag.Bool("fsync", true, "fsync flag passed to nodes started via startNode")
	electionMin := flag.Int("election-min", 150, "election min ms passed to nodes started via startNode")
	electionMax := flag.Int("election-max", 300, "election max ms passed to nodes started via startNode")
	flag.Parse()

	cfg, err := cluster.Load(*clusterPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load cluster:", err)
		os.Exit(1)
	}

	st := &cli.State{
		Cfg:         cfg,
		ClusterPath: *clusterPath,
		NodeBin:     *nodeBin,
		Fsync:       *fsync,
		ElectionMin: *electionMin,
		ElectionMax: *electionMax,
	}

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Print("> ")
	for scanner.Scan() {
		line := cli.StripBOM(scanner.Text())
		if line == "exit" || line == "quit" {
			return
		}
		cli.ExecuteLine(st, line, os.Stdout)
		fmt.Print("> ")
	}
}
