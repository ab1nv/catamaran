package transport

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/raft"
)

func TestRPCHandlerRequestVote(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	peers := make(raft.PeerSet, 1)
	node := raft.NewRaftNode(0, peers, []string{":8080"}, nil, applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()
	time.Sleep(500 * time.Millisecond)

	handler := NewRPCHandler(node)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	args := &raft.RequestVoteArgs{
		Term:         node.CurrentTerm() + 1,
		CandidateID:  1,
		LastLogIndex: node.CommitIndex() + 1,
		LastLogTerm:  node.CurrentTerm(),
	}

	server := httptest.NewServer(mux)
	defer server.Close()

	peer := NewHTTPPeer(server.Listener.Addr().String())
	reply, err := peer.RequestVote(nil, args)
	if err != nil {
		t.Fatalf("RequestVote failed: %v", err)
	}
	if !reply.VoteGranted {
		t.Errorf("expected vote granted, reply=%+v", reply)
	}
	if reply.Term != args.Term {
		t.Errorf("expected term %d, got %d", args.Term, reply.Term)
	}
}

func TestRPCHandlerAppendEntries(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	peers := make(raft.PeerSet, 1)
	node := raft.NewRaftNode(0, peers, []string{":8080"}, nil, applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()
	time.Sleep(200 * time.Millisecond)

	handler := NewRPCHandler(node)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	args := &raft.AppendEntriesArgs{
		Term:         node.CurrentTerm(),
		LeaderID:     1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 0,
	}

	server := httptest.NewServer(mux)
	defer server.Close()

	peer := NewHTTPPeer(server.Listener.Addr().String())
	reply, err := peer.AppendEntries(nil, args)
	if err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}
	if !reply.Success {
		t.Error("expected AppendEntries to succeed")
	}
}

func TestRPCHandlerHigherTerm(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	peers := make(raft.PeerSet, 1)
	node := raft.NewRaftNode(0, peers, []string{":8080"}, nil, applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()
	time.Sleep(500 * time.Millisecond)

	handler := NewRPCHandler(node)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	args := &raft.RequestVoteArgs{
		Term:         5,
		CandidateID:  1,
		LastLogIndex: node.CommitIndex() + 1,
		LastLogTerm:  node.CurrentTerm(),
	}

	server := httptest.NewServer(mux)
	defer server.Close()

	peer := NewHTTPPeer(server.Listener.Addr().String())
	_, err := peer.RequestVote(nil, args)
	if err != nil {
		t.Fatalf("RequestVote failed: %v", err)
	}

	term := node.CurrentTerm()
	if term != 5 {
		t.Errorf("expected node term to be 5 after higher-term RPC, got %d", term)
	}
}

func TestRPCHandlerLowerTerm(t *testing.T) {
	applyCh := make(chan raft.ApplyMsg, 10)
	peers := make(raft.PeerSet, 1)
	node := raft.NewRaftNode(0, peers, []string{":8080"}, nil, applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()
	time.Sleep(500 * time.Millisecond)

	node.RequestVote(&raft.RequestVoteArgs{
		Term:         3,
		CandidateID:  1,
		LastLogIndex: node.CommitIndex() + 1,
		LastLogTerm:  node.CurrentTerm(),
	})

	handler := NewRPCHandler(node)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	args := &raft.RequestVoteArgs{
		Term:         1,
		CandidateID:  2,
		LastLogIndex: 0,
		LastLogTerm:  0,
	}

	server := httptest.NewServer(mux)
	defer server.Close()

	peer := NewHTTPPeer(server.Listener.Addr().String())
	reply, err := peer.RequestVote(nil, args)
	if err != nil {
		t.Fatalf("RequestVote failed: %v", err)
	}
	if reply.VoteGranted {
		t.Error("expected vote to be denied for lower term")
	}
}
