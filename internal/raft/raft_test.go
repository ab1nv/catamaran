package raft_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/raft"
)

func TestPersisterSaveAndLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	p := raft.NewPersister(path)

	entries := []raft.LogEntry{
		{Term: 0, Index: 0},
		{Term: 1, Index: 1, Command: []byte("foo")},
		{Term: 1, Index: 2, Command: []byte("bar")},
	}

	err := p.Save(5, 1, entries)
	if err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	term, votedFor, loadedLog, err := p.Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if term != 5 {
		t.Errorf("expected term 5, got %d", term)
	}
	if votedFor != 1 {
		t.Errorf("expected votedFor 1, got %d", votedFor)
	}
	if len(loadedLog) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(loadedLog))
	}
	if loadedLog[1].Term != 1 || loadedLog[1].Index != 1 || string(loadedLog[1].Command) != "foo" {
		t.Errorf("log entry mismatch")
	}
}

func TestPersisterLoadNonExistent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nonexistent.gob")

	p := raft.NewPersister(path)
	term, votedFor, logEntries, err := p.Load()
	if err != nil {
		t.Fatalf("Load should not error for nonexistent file: %v", err)
	}
	if term != 0 {
		t.Errorf("expected term 0, got %d", term)
	}
	if votedFor != -1 {
		t.Errorf("expected votedFor -1, got %d", votedFor)
	}
	if logEntries != nil {
		t.Errorf("expected nil log, got %v", logEntries)
	}
}

func TestPersisterOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	p := raft.NewPersister(path)

	err := p.Save(1, 0, []raft.LogEntry{{Term: 0, Index: 0}})
	if err != nil {
		t.Fatalf("first save failed: %v", err)
	}

	err = p.Save(2, 1, []raft.LogEntry{
		{Term: 0, Index: 0},
		{Term: 2, Index: 1, Command: []byte("updated")},
	})
	if err != nil {
		t.Fatalf("second save failed: %v", err)
	}

	term, votedFor, logEntries, err := p.Load()
	if err != nil {
		t.Fatalf("load after overwrite failed: %v", err)
	}
	if term != 2 {
		t.Errorf("expected term 2, got %d", term)
	}
	if votedFor != 1 {
		t.Errorf("expected votedFor 1, got %d", votedFor)
	}
	if len(logEntries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(logEntries))
	}
}

func TestPersisterAtomicWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	p := raft.NewPersister(path)

	err := p.Save(1, 0, []raft.LogEntry{{Term: 0, Index: 0}})
	if err != nil {
		t.Fatalf("save failed: %v", err)
	}

	tmpPath := path + ".tmp"
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Errorf("tmp file %s should not exist after atomic rename", tmpPath)
	}

	if _, err := os.Stat(path); os.IsNotExist(err) {
		t.Errorf("state file %s should exist", path)
	}
}

func TestNewRaftNodeDefaultState(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	applyCh := make(chan raft.ApplyMsg, 10)

	node := raft.NewRaftNode(0, nil, nil, raft.NewPersister(path), applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()

	if node.State() != raft.Follower {
		t.Error("new node should start as follower")
	}

	if node.CurrentTerm() != 0 {
		t.Errorf("new node should start at term 0, got %d", node.CurrentTerm())
	}
}

func TestNewRaftNodeRestoresFromDisk(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	p := raft.NewPersister(path)
	err := p.Save(5, 2, []raft.LogEntry{
		{Term: 0, Index: 0},
		{Term: 5, Index: 1, Command: []byte("x")},
	})
	if err != nil {
		t.Fatalf("pre-save failed: %v", err)
	}

	applyCh := make(chan raft.ApplyMsg, 10)
	node := raft.NewRaftNode(1, nil, nil, raft.NewPersister(path), applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()

	if node.CurrentTerm() != 5 {
		t.Errorf("expected restored term 5, got %d", node.CurrentTerm())
	}
}

func TestInmemTransport(t *testing.T) {
	transport := raft.NewInmemTransport()

	applyCh1 := make(chan raft.ApplyMsg, 10)
	applyCh2 := make(chan raft.ApplyMsg, 10)

	n1 := raft.NewRaftNode(0, nil, nil, nil, applyCh1, nil, 0, raft.NopRecorder)
	n2 := raft.NewRaftNode(1, nil, nil, nil, applyCh2, nil, 0, raft.NopRecorder)
	defer n1.Stop()
	defer n2.Stop()

	transport.AddNode(0, n1)
	transport.AddNode(1, n2)

	ids := transport.NodeIDs()
	if len(ids) != 2 {
		t.Fatalf("expected 2 node IDs, got %d", len(ids))
	}

	peers := transport.GetPeers(1)
	if len(peers) != 2 {
		t.Fatalf("expected 2 peers, got %d", len(peers))
	}
	if peers[0] == nil || peers[1] == nil {
		t.Fatal("peers[0] and peers[1] should be non-nil")
	}

	transport.RemoveNode(0)
	ids = transport.NodeIDs()
	if len(ids) != 1 {
		t.Fatalf("expected 1 node ID after removal, got %d", len(ids))
	}
}

func TestInmemTransportIsolation(t *testing.T) {
	transport := raft.NewInmemTransport()

	applyCh0 := make(chan raft.ApplyMsg, 10)
	applyCh1 := make(chan raft.ApplyMsg, 10)

	n0 := raft.NewRaftNode(0, nil, nil, nil, applyCh0, nil, 0, raft.NopRecorder)
	n1 := raft.NewRaftNode(1, nil, nil, nil, applyCh1, nil, 0, raft.NopRecorder)
	defer n0.Stop()
	defer n1.Stop()

	transport.AddNode(0, n0)
	transport.AddNode(1, n1)

	transport.Isolate(0, 1)

	if !transport.IsDropped(0, 1) {
		t.Error("expected 0->1 to be dropped after Isolate")
	}

	peers := transport.GetPeers(0)
	reply, err := peers[1].RequestVote(nil, &raft.RequestVoteArgs{
		Term:         1,
		CandidateID:  0,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err == nil {
		t.Error("expected error when isolated")
	}
	_ = reply

	transport.Heal(0, 1)

	if transport.IsDropped(0, 1) {
		t.Error("expected 0->1 to not be dropped after Heal")
	}

	_, err = peers[1].RequestVote(nil, &raft.RequestVoteArgs{
		Term:         1,
		CandidateID:  0,
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil {
		t.Errorf("expected no error after heal, got: %v", err)
	}
}

func waitFor(t *testing.T, d time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timeout waiting for condition")
}
