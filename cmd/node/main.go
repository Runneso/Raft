package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"HM7/internal/cluster"
	"HM7/internal/raft"
	"HM7/internal/storage"
	"HM7/internal/transport"
	"HM7/pkg/logx"
)

func main() {
	id := flag.String("id", "n1", "node id")
	port := flag.Int("port", 9001, "listen port")
	dataDir := flag.String("data-dir", "data", "data directory")
	clusterPath := flag.String("cluster", "peers.json", "path to peers.json")
	fsyncMode := flag.String("fsync", "on", "fsync mode: on|off")
	electionMin := flag.Int("election-min", 150, "min election timeout ms")
	electionMax := flag.Int("election-max", 300, "max election timeout ms")
	verbose := flag.Bool("v", false, "verbose logging")
	flag.Parse()

	logx.Setup(*verbose)
	log := logx.Node(*id)

	fsync := *fsyncMode == "on" || *fsyncMode == "true"

	cfg, err := cluster.Load(*clusterPath)
	if err != nil {
		slog.Error("load cluster", "err", err)
		os.Exit(1)
	}

	store, err := storage.NewFileStore(*dataDir, *id, fsync)
	if err != nil {
		slog.Error("open storage", "err", err)
		os.Exit(1)
	}
	defer store.Close()

	peerIDs := []string{}
	senders := map[string]*transport.Peer{}
	for _, nd := range cfg.Nodes {
		if nd.ID == *id {
			continue
		}
		peerIDs = append(peerIDs, nd.ID)
		senders[nd.ID] = transport.NewPeer(nd.Address())
	}

	addr := fmt.Sprintf(":%d", *port)
	srv, err := transport.NewServer(addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	go srv.Serve()

	node, err := raft.New(raft.Config{
		ID:          *id,
		Peers:       peerIDs,
		Senders:     senders,
		Store:       store,
		Incoming:    srv.Requests(),
		ElectionMin: time.Duration(*electionMin) * time.Millisecond,
		ElectionMax: time.Duration(*electionMax) * time.Millisecond,
		Logger:      log,
	})
	if err != nil {
		slog.Error("create node", "err", err)
		os.Exit(1)
	}

	log.Info("node started", "addr", addr, "fsync", fsync, "peers", len(peerIDs))
	node.Run()
}
