package raft_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/kvstore"
	"github.com/abhinav/catamaran/internal/raft"
)

func TestPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	peers := make(raft.PeerSet, 1)
	applyCh := make(chan raft.ApplyMsg, 256)
	store := kvstore.New()

	go func() {
		for msg := range applyCh {
			if msg.CommandValid {
				cmd, _ := kvstore.DecodeCommand(msg.Command)
				store.Apply(cmd)
			}
		}
	}()

	node := raft.NewRaftNode(0, peers, nil, raft.NewPersister(path), applyCh, nil, 0, raft.NopRecorder)
	time.Sleep(500 * time.Millisecond)

	numKeys := 50
	for i := 0; i < numKeys; i++ {
		cmd := kvstore.Command{
			Op:    "PUT",
			Key:   fmt.Sprintf("k%d", i),
			Value: fmt.Sprintf("v%d", i),
		}
		data, _ := kvstore.EncodeCommand(cmd)
		idx, _, ok := node.Submit(data)
		if !ok {
			t.Fatalf("submit failed at key %d", i)
		}
		if !node.WaitForIndex(idx, 2*time.Second) {
			t.Fatalf("wait for apply failed at key %d", i)
		}
	}

	node.Stop()
	close(applyCh)

	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("persisted state file does not exist: %v", err)
	}
	t.Logf("persisted state file size: %d bytes", stat.Size())
	if stat.Size() < 100 {
		t.Errorf("persisted state file too small: %d bytes", stat.Size())
	}

	applyCh2 := make(chan raft.ApplyMsg, 256)
	store2 := kvstore.New()

	go func() {
		for msg := range applyCh2 {
			if msg.CommandValid {
				cmd, _ := kvstore.DecodeCommand(msg.Command)
				store2.Apply(cmd)
			}
		}
	}()

	node2 := raft.NewRaftNode(0, peers, nil, raft.NewPersister(path), applyCh2, nil, 0, raft.NopRecorder)
	defer func() {
		node2.Stop()
		close(applyCh2)
	}()

	time.Sleep(1 * time.Second)

	term := node2.CurrentTerm()
	if term < 1 {
		t.Errorf("restored term should be >= 1, got %d", term)
	}

	totalKeys := 0
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("k%d", i)
		_, ok := store2.Get(key)
		if ok {
			totalKeys++
		}
	}
	t.Logf("after restart: %d/%d keys recovered", totalKeys, numKeys)

	for i := 0; i < 5; i++ {
		cmd := kvstore.Command{
			Op:    "PUT",
			Key:   fmt.Sprintf("new%d", i),
			Value: fmt.Sprintf("v%d", i),
		}
		data, _ := kvstore.EncodeCommand(cmd)
		idx, _, ok := node2.Submit(data)
		if !ok {
			t.Fatalf("submit after restart failed")
		}
		node2.WaitForIndex(idx, 2*time.Second)
	}

	if store2.Len() < numKeys {
		t.Errorf("expected at least %d keys after restart, got %d", numKeys, store2.Len())
	}
}

func TestPersistedStateSurvivesCrash(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.gob")

	peers := make(raft.PeerSet, 1)
	applyCh := make(chan raft.ApplyMsg, 64)
	node := raft.NewRaftNode(0, peers, nil, raft.NewPersister(path), applyCh, nil, 0, raft.NopRecorder)
	time.Sleep(500 * time.Millisecond)

	cmd := kvstore.Command{Op: "PUT", Key: "hello", Value: "world"}
	data, _ := kvstore.EncodeCommand(cmd)
	idx, _, ok := node.Submit(data)
	if !ok {
		t.Fatal("submit failed")
	}
	node.WaitForIndex(idx, 3*time.Second)
	node.Stop()

	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("persisted state file does not exist: %v", err)
	}
	if stat.Size() == 0 {
		t.Error("persisted state file is empty")
	}

	applyCh2 := make(chan raft.ApplyMsg, 64)
	node2 := raft.NewRaftNode(0, peers, nil, raft.NewPersister(path), applyCh2, nil, 0, raft.NopRecorder)
	defer node2.Stop()

	term := node2.CurrentTerm()
	if term < 1 {
		t.Errorf("restored term should be >= 1, got %d", term)
	}
}
