package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/abhinav/catamaran/internal/kvstore"
	"github.com/abhinav/catamaran/internal/metrics"
	"github.com/abhinav/catamaran/internal/raft"
	"github.com/abhinav/catamaran/internal/server"
	"github.com/abhinav/catamaran/internal/transport"
)

type kvStateMachine struct {
	kv *kvstore.KVStore
}

type kvSnapshot struct {
	LastIncludedIndex int                       `json:"last_included_index"`
	LastIncludedTerm  int64                     `json:"last_included_term"`
	Data              map[string]string         `json:"data"`
	Sessions          map[string]kvstore.ClientSession `json:"sessions"`
}

func (sm *kvStateMachine) TakeSnapshot(index int, term int64) ([]byte, error) {
	data, sessions := sm.kv.SnapshotWithSessions()
	snap := kvSnapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Data:              data,
		Sessions:          sessions,
	}
	return json.Marshal(snap)
}

func (sm *kvStateMachine) RestoreSnapshot(snapData []byte) error {
	var snap kvSnapshot
	if err := json.Unmarshal(snapData, &snap); err != nil {
		return err
	}
	sm.kv.RestoreWithSessions(snap.Data, snap.Sessions)
	return nil
}

func main() {
	var (
		id        int
		peers     string
		httpAddr  string
		dataDir   string
		metricsAddr string
	)
	flag.IntVar(&id, "id", 0, "node ID")
	flag.StringVar(&peers, "peers", "", "comma-separated peer HTTP addresses (includes self)")
	flag.StringVar(&httpAddr, "http", ":8080", "HTTP listen address")
	flag.StringVar(&dataDir, "data", "/tmp/catamaran", "data directory for persisted state")
	flag.StringVar(&metricsAddr, "metrics", ":9090", "metrics listen address")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	peerList := strings.Split(peers, ",")
	if len(peerList) == 0 || (len(peerList) == 1 && peerList[0] == "") {
		peerList = []string{httpAddr}
	}

	raft.SetLogger(logger)

	if err := os.MkdirAll(dataDir, 0755); err != nil {
		logger.Error("failed to create data directory", "error", err)
		os.Exit(1)
	}

	persister := raft.NewPersister(filepath.Join(dataDir, "raft_state.gob"))
	kv := kvstore.New()
	applyCh := make(chan raft.ApplyMsg, 256)

	go func() {
		for msg := range applyCh {
			if msg.CommandValid {
				cmd, err := kvstore.DecodeCommand(msg.Command)
				if err != nil {
					logger.Error("failed to decode command", "error", err)
					continue
				}
				kv.Apply(cmd)
			}
		}
	}()

	httpPeers := make([]raft.Peer, len(peerList))
	for i := range httpPeers {
		if i == id {
			httpPeers[i] = nil
			continue
		}
		httpPeers[i] = transport.NewHTTPPeer(peerList[i])
	}

	recorder := metrics.NewRecorder(id)
	metrics.StartMetricsEndpoint(metricsAddr)

	sm := &kvStateMachine{kv: kv}
	node := raft.NewRaftNode(id, httpPeers, peerList, persister, applyCh, sm, 1000, recorder)
	defer node.Stop()

	apiServer := server.New(node, kv, httpAddr, peerList)
	rpcHandler := transport.NewRPCHandler(node)

	mux := http.NewServeMux()
	apiServer.RegisterRoutes(mux)
	rpcHandler.RegisterRoutes(mux)

	srv := &http.Server{
		Addr:         httpAddr,
		Handler:      mux,
		ReadTimeout:  0,
		WriteTimeout: 0,
		IdleTimeout:  0,
	}

	go func() {
		logger.Info("http server starting", "addr", httpAddr, "id", id)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down", "signal", sig.String())

	srv.Close()
	fmt.Println("server stopped")
}
