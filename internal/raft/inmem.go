package raft

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

type InmemTransport struct {
	mu      sync.RWMutex
	nodes   map[int]*raftNodeHandle
	dropMap map[[2]int]bool
}

type raftNodeHandle struct {
	node    *RaftNode
	handler RPCReceiver
}

type RPCReceiver interface {
	RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

func NewInmemTransport() *InmemTransport {
	return &InmemTransport{
		nodes:   make(map[int]*raftNodeHandle),
		dropMap: make(map[[2]int]bool),
	}
}

func (t *InmemTransport) AddNode(id int, node *RaftNode) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[id] = &raftNodeHandle{
		node:    node,
		handler: node,
	}
}

func (t *InmemTransport) AddNodeWithHandler(id int, handler RPCReceiver) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[id] = &raftNodeHandle{handler: handler}
}

func (t *InmemTransport) RemoveNode(id int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.nodes, id)
}

func (t *InmemTransport) GetPeers(selfID int) PeerSet {
	t.mu.RLock()
	defer t.mu.RUnlock()

	maxID := 0
	for id := range t.nodes {
		if id > maxID {
			maxID = id
		}
	}
	if selfID > maxID {
		maxID = selfID
	}

	peers := make(PeerSet, maxID+1)
	for i := range peers {
		if h, ok := t.nodes[i]; ok && i != selfID {
			peers[i] = &inmemPeer{id: i, transport: t, handler: h.handler}
		} else {
			peers[i] = &inmemPeerStub{id: i}
		}
	}
	peers[selfID] = &inmemPeerStub{id: selfID}
	return peers
}

func (t *InmemTransport) NodeIDs() []int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ids := make([]int, 0, len(t.nodes))
	for id := range t.nodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func (t *InmemTransport) Isolate(from, to int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dropMap[[2]int{from, to}] = true
	t.dropMap[[2]int{to, from}] = true
}

func (t *InmemTransport) Heal(from, to int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dropMap, [2]int{from, to})
	delete(t.dropMap, [2]int{to, from})
}

func (t *InmemTransport) IsDropped(from, to int) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.dropMap[[2]int{from, to}]
}

type inmemPeer struct {
	id        int
	transport *InmemTransport
	handler   RPCReceiver
}

func (p *inmemPeer) RequestVote(ctx context.Context, args *RequestVoteArgs) (*RequestVoteReply, error) {
	if p.transport.IsDropped(args.CandidateID, p.id) {
		return nil, fmt.Errorf("isolated")
	}
	if p.handler == nil {
		return nil, fmt.Errorf("nil handler")
	}
	return p.handler.RequestVote(args)
}

func (p *inmemPeer) AppendEntries(ctx context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if p.transport.IsDropped(args.LeaderID, p.id) {
		return nil, fmt.Errorf("isolated")
	}
	if p.handler == nil {
		return nil, fmt.Errorf("nil handler")
	}
	return p.handler.AppendEntries(args)
}

func (p *inmemPeer) InstallSnapshot(ctx context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	if p.transport.IsDropped(args.LeaderID, p.id) {
		return nil, fmt.Errorf("isolated")
	}
	if p.handler == nil {
		return nil, fmt.Errorf("nil handler")
	}
	return p.handler.InstallSnapshot(args)
}

type inmemPeerStub struct {
	id int
}

func (p *inmemPeerStub) RequestVote(ctx context.Context, args *RequestVoteArgs) (*RequestVoteReply, error) {
	return &RequestVoteReply{Term: args.Term, VoteGranted: true}, nil
}

func (p *inmemPeerStub) AppendEntries(ctx context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return &AppendEntriesReply{Term: args.Term, Success: true}, nil
}

func (p *inmemPeerStub) InstallSnapshot(ctx context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return &InstallSnapshotReply{Term: args.Term}, nil
}
