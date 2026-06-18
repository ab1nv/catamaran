package raft

import (
	"context"
	"encoding/gob"
	"time"
)

func init() {
	gob.Register(LogEntry{})
	gob.Register(RequestVoteArgs{})
	gob.Register(RequestVoteReply{})
	gob.Register(AppendEntriesArgs{})
	gob.Register(AppendEntriesReply{})
	gob.Register(InstallSnapshotArgs{})
	gob.Register(InstallSnapshotReply{})
}

type NodeState int

const (
	Follower  NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

type LogEntry struct {
	Term       int64
	Index      int
	Command    []byte
	AppendedAt time.Time
}

type ApplyMsg struct {
	CommandValid  bool
	Command       []byte
	CommandIndex  int
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int64
}

type RequestVoteArgs struct {
	Term         int64
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int64
}

type RequestVoteReply struct {
	Term        int64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int64
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int64
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int64
	Success       bool
	ConflictIndex int
	ConflictTerm  int64
}

type InstallSnapshotArgs struct {
	Term              int64
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int64
}

type Peer interface {
	RequestVote(ctx context.Context, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

type PeerSet []Peer
