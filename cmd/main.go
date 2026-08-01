package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/oreoluwa-bs/t5/coordinator"
	"github.com/oreoluwa-bs/t5/object"
	"github.com/oreoluwa-bs/t5/raftism"
)

func main() {
	addr := flag.String("addr", ":8001", "port")
	raftPeersStr := flag.String("raft-peers", ":9001,:9002", "list of raft peers")
	peersStr := flag.String("peers", ":8002,:8003", "list of peers")
	raftPort := flag.String("raft-port", ":9001", "raft transport port")
	flag.Parse()

	adr := *addr
	basePath := "./uploads/" + adr[1:]
	peersList := strings.Split(*peersStr, ",")
	raftPeersList := strings.Split(*raftPeersStr, ",")

	objFsm := raftism.New()
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID("127.0.0.1" + *raftPort)

	raftDir := filepath.Join("uploads", adr[1:], "raft")
	if err := os.MkdirAll(raftDir, 0755); err != nil {
		log.Fatal(err)
	}

	raftLogStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.bolt"))
	if err != nil {
		log.Fatal(err)
	}

	raftStableStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "stable.bolt"))
	if err != nil {
		log.Fatal(err)
	}

	raftSnapshotStore, err := raft.NewFileSnapshotStore(filepath.Join(raftDir, "snapshots"), 2, os.Stderr)
	if err != nil {
		log.Fatal(err)
	}

	raftTransport, err := raft.NewTCPTransport("127.0.0.1"+*raftPort, nil, 3, time.Second, os.Stderr)
	if err != nil {
		log.Fatal(err)
	}

	raftNode, err := raft.NewRaft(raftConfig, objFsm, raftLogStore, raftStableStore, raftSnapshotStore, raftTransport)
	if err != nil {
		log.Fatal(err)
	}

	raftConfiguration := raft.Configuration{
		Servers: []raft.Server{
			{ID: raftConfig.LocalID, Address: raft.ServerAddress("127.0.0.1" + *raftPort)},
		},
	}
	for _, v := range raftPeersList {
		raftConfiguration.Servers = append(raftConfiguration.Servers, raft.Server{
			ID:      raft.ServerID("127.0.0.1" + v),
			Address: raft.ServerAddress("127.0.0.1" + v),
		})

	}
	hasState, _ := raft.HasExistingState(raftLogStore, raftStableStore, raftSnapshotStore)
	if !hasState {
		raftNode.BootstrapCluster(raftConfiguration)
	}

	l := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{}))
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		l.Info("Hello")
		w.Write([]byte("hello"))
	})

	peerListServes := []string{}

	for _, v := range peersList {
		port, _ := strconv.Atoi(strings.TrimPrefix(v, ":"))
		httpPeer := fmt.Sprintf("http://127.0.0.1:%d", port)
		peerListServes = append(peerListServes, httpPeer)
	}

	objs := object.NewDiskStore(basePath)
	cord := coordinator.NewCordinator(*addr, objFsm, raftNode, objs, peerListServes)

	mux.Handle("/object/{key}", cord)
	mux.Handle("/internal/object/{objectID}", cord.Internal())

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			// Only sweep when the FSM is caught up with the log,
			// otherwise live objects could be deleted.
			if raftNode.AppliedIndex() != raftNode.CommitIndex() {
				continue
			}
			if err := cord.GC(); err != nil {
				l.Error("garbage collection failed", "error", err)
			}
		}
	}()

	s := http.Server{
		Addr:         *addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		err := s.ListenAndServe()
		if err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	sig := <-sigChan
	log.Println("Received terminate, graceful shutdown", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s.Shutdown(ctx)

}
