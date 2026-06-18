package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type RaftNode struct {
	mu sync.Mutex

	id        int
	peers     PeerSet
	peerAddrs []string

	currentTerm int64
	votedFor    int
	log         []LogEntry

	commitIndex int
	lastApplied int
	state       NodeState
	leaderID    int

	nextIndex  []int
	matchIndex []int

	persister          *Persister
	applyCh            chan ApplyMsg
	applySignal        chan struct{}
	resetElectionTimer chan struct{}
	stopCh             chan struct{}
	stopped            int32

	snapshot         *Snapshot
	sm               StateMachine
	snapshotInterval int
	recorder         MetricsRecorder
}

type Snapshot struct {
	LastIncludedIndex int
	LastIncludedTerm  int64
}

type StateMachine interface {
	TakeSnapshot(index int, term int64) ([]byte, error)
	RestoreSnapshot(data []byte) error
}

type MetricsRecorder interface {
	RecordTerm(term int64)
	RecordState(state int)
	RecordElection()
	RecordCommitLatency(d time.Duration)
	RecordLogLength(length int)
	RecordReplicationLag(peer int, lag int)
	RecordRPC(method string, success bool)
}

type nopRecorder struct{}

func (nopRecorder) RecordTerm(int64)                     {}
func (nopRecorder) RecordState(int)                      {}
func (nopRecorder) RecordElection()                      {}
func (nopRecorder) RecordCommitLatency(time.Duration)    {}
func (nopRecorder) RecordLogLength(int)                  {}
func (nopRecorder) RecordReplicationLag(int, int)         {}
func (nopRecorder) RecordRPC(string, bool)               {}

var NopRecorder MetricsRecorder = nopRecorder{}

func NewRaftNode(id int, peers PeerSet, peerAddrs []string, persister *Persister, applyCh chan ApplyMsg, sm StateMachine, snapshotInterval int, recorder MetricsRecorder) *RaftNode {
	log := make([]LogEntry, 1)
	log[0] = LogEntry{Term: 0, Index: 0}

	r := &RaftNode{
		id:                 id,
		peers:              peers,
		peerAddrs:          peerAddrs,
		currentTerm:        0,
		votedFor:           -1,
		log:                log,
		commitIndex:        0,
		lastApplied:        0,
		state:              Follower,
		leaderID:           -1,
		nextIndex:          make([]int, len(peers)),
		matchIndex:         make([]int, len(peers)),
		persister:          persister,
		applyCh:            applyCh,
		applySignal:        make(chan struct{}, 1),
		resetElectionTimer: make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
		sm:                 sm,
		snapshotInterval:   snapshotInterval,
		recorder:           recorder,
	}

	if persister != nil {
		term, votedFor, logEntries, err := persister.Load()
		if err != nil {
			logError("failed to load persisted state, starting fresh",
				"id", id, "error", err)
		} else {
			r.currentTerm = term
			r.votedFor = votedFor
			if logEntries != nil {
				r.log = logEntries
			}
			if len(r.log) == 0 {
				r.log = append(r.log, LogEntry{Term: 0, Index: 0})
			}
		}
	}

	go r.runElectionTimer()
	go r.runApplyLoop()

	r.mu.Lock()
	term := r.currentTerm
	r.mu.Unlock()
	logInfo("raft node started", "id", id, "term", term)
	return r
}

func (r *RaftNode) Stop() {
	if !atomic.CompareAndSwapInt32(&r.stopped, 0, 1) {
		return
	}
	r.mu.Lock()
	r.state = Follower
	r.mu.Unlock()
	close(r.stopCh)
}

func (r *RaftNode) SetPeers(peers PeerSet) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.peers = peers
	r.nextIndex = make([]int, len(peers))
	r.matchIndex = make([]int, len(peers))

	select {
	case r.resetElectionTimer <- struct{}{}:
	default:
	}
}

func (r *RaftNode) State() NodeState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state
}

func (r *RaftNode) LeaderID() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaderID
}

func (r *RaftNode) CurrentTerm() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.currentTerm
}

func (r *RaftNode) CommitIndex() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.commitIndex
}

func (r *RaftNode) LastApplied() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastApplied
}

func (r *RaftNode) Submit(command []byte) (int, int64, bool) {
	r.mu.Lock()

	if r.state != Leader {
		r.mu.Unlock()
		return -1, 0, false
	}

	entry := LogEntry{
		Term:    r.currentTerm,
		Index:   r.log[len(r.log)-1].Index + 1,
		Command: command,
	}
	r.log = append(r.log, entry)
	r.persist()

	r.matchIndex[r.id] = entry.Index
	r.tryAdvanceCommitIndex()

	idx := entry.Index
	term := entry.Term

	peers := make(PeerSet, len(r.peers))
	copy(peers, r.peers)
	r.mu.Unlock()

	for i := range peers {
		if i == r.id || peers[i] == nil {
			continue
		}
		go r.replicateToPeer(i)
	}

	return idx, term, true
}

func (r *RaftNode) WaitForIndex(idx int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		applied := r.lastApplied
		r.mu.Unlock()
		if applied >= idx {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func (r *RaftNode) ReadIndex(ctx context.Context) (int, error) {
	r.mu.Lock()
	if r.state != Leader {
		r.mu.Unlock()
		return 0, errors.New("not leader")
	}
	readIdx := r.commitIndex
	r.mu.Unlock()

	confirmCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if !r.confirmLeadership(confirmCtx) {
		return 0, errors.New("could not confirm leadership")
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		applied := r.lastApplied
		r.mu.Unlock()
		if applied >= readIdx {
			return readIdx, nil
		}
		time.Sleep(1 * time.Millisecond)
	}
	return 0, errors.New("read timed out waiting for state machine")
}

func (r *RaftNode) confirmLeadership(ctx context.Context) bool {
	r.mu.Lock()
	if r.state != Leader {
		r.mu.Unlock()
		return false
	}
	term := r.currentTerm
	lastLogIdx, lastLogTerm := r.lastLogInfo()
	commit := r.commitIndex
	peers := make(PeerSet, len(r.peers))
	copy(peers, r.peers)
	r.mu.Unlock()

	var acks int64 = 1
	n := 0
	for i := range peers {
		if peers[i] != nil && i != r.id {
			n++
		}
	}

	var wg sync.WaitGroup
	for i := range peers {
		if i == r.id || peers[i] == nil {
			continue
		}
		peer := peers[i]
		wg.Add(1)
		go func(p Peer) {
			defer wg.Done()
			args := &AppendEntriesArgs{
				Term:         term,
				LeaderID:     r.id,
				PrevLogIndex: lastLogIdx,
				PrevLogTerm:  lastLogTerm,
				LeaderCommit: commit,
			}
			reply, err := p.AppendEntries(ctx, args)
			if err == nil && reply.Success {
				atomic.AddInt64(&acks, 1)
			}
		}(peer)
	}
	wg.Wait()
	return int(atomic.LoadInt64(&acks)) > (n+1)/2
}

func (r *RaftNode) GetLeaderHTTPAddr() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != Leader {
		return ""
	}
	return r.peerAddrs[r.id]
}

func (r *RaftNode) lastLogInfo() (int, int64) {
	last := r.log[len(r.log)-1]
	return last.Index, last.Term
}

func (r *RaftNode) persist() {
	if r.persister == nil {
		return
	}
	if err := r.persister.Save(r.currentTerm, r.votedFor, r.log); err != nil {
		logError("failed to persist state", "id", r.id, "error", err)
	}
}

func (r *RaftNode) becomeFollower(term int64) {
	r.state = Follower
	r.currentTerm = term
	r.votedFor = -1
	r.persist()

	select {
	case r.resetElectionTimer <- struct{}{}:
	default:
	}

	r.recorder.RecordTerm(term)
	r.recorder.RecordState(int(Follower))
	logInfo("became follower", "id", r.id, "term", term)
}

func (r *RaftNode) becomeLeader() {
	r.state = Leader
	r.leaderID = r.id

	r.log = append(r.log, LogEntry{
		Term:       r.currentTerm,
		Index:      r.log[len(r.log)-1].Index + 1,
		Command:    nil,
		AppendedAt: time.Now(),
	})
	r.persist()

	lastIdx := r.log[len(r.log)-1].Index
	for i := range r.peers {
		r.nextIndex[i] = lastIdx + 1
		r.matchIndex[i] = 0
	}
	r.matchIndex[r.id] = lastIdx

	r.tryAdvanceCommitIndex()

	r.recorder.RecordState(int(Leader))
	r.recorder.RecordTerm(r.currentTerm)

	go r.runHeartbeatLoop()

	logInfo("became leader", "id", r.id, "term", r.currentTerm)
}

func (r *RaftNode) becomeCandidate() {
	r.state = Candidate
	r.currentTerm++
	r.votedFor = r.id
	r.persist()

	r.recorder.RecordElection()
	r.recorder.RecordTerm(r.currentTerm)
	r.recorder.RecordState(int(Candidate))
	logInfo("became candidate", "id", r.id, "term", r.currentTerm)
}

func (r *RaftNode) signalApply() {
	select {
	case r.applySignal <- struct{}{}:
	default:
	}
}

func (r *RaftNode) runApplyLoop() {
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.applySignal:
			r.mu.Lock()
			for r.lastApplied < r.commitIndex {
				r.lastApplied++
				pos := r.lastApplied - r.log[0].Index
				if pos <= 0 || pos >= len(r.log) {
					continue
				}
				entry := r.log[pos]
				r.mu.Unlock()
				r.applyCh <- ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: entry.Index,
				}
				if !entry.AppendedAt.IsZero() {
					r.recorder.RecordCommitLatency(time.Since(entry.AppendedAt))
				}
				r.mu.Lock()
				if r.snapshotInterval > 0 && r.lastApplied > 0 && r.lastApplied%r.snapshotInterval == 0 {
					go r.takeSnapshot(r.lastApplied)
				}
			}
			r.mu.Unlock()
		}
	}
}

func (r *RaftNode) runElectionTimer() {
	timer := time.NewTimer(randomTimeout())
	defer timer.Stop()

	for {
		select {
		case <-r.stopCh:
			return

		case <-r.resetElectionTimer:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(randomTimeout())

		case <-timer.C:
			go r.startElection()
			timer.Reset(randomTimeout())
		}
	}
}

func (r *RaftNode) runHeartbeatLoop() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			if r.state != Leader {
				r.mu.Unlock()
				return
			}

			r.recorder.RecordLogLength(len(r.log))
			for i := range r.matchIndex {
				if i == r.id {
					continue
				}
				lag := r.log[len(r.log)-1].Index - r.matchIndex[i]
				r.recorder.RecordReplicationLag(i, lag)
			}

			peers := make(PeerSet, len(r.peers))
			copy(peers, r.peers)
			r.mu.Unlock()

			for i := range peers {
				if i == r.id || peers[i] == nil {
					continue
				}
				go r.replicateToPeer(i)
			}
		}
	}
}

func (r *RaftNode) startElection() {
	r.mu.Lock()
	if r.state == Leader || len(r.peers) == 0 {
		r.mu.Unlock()
		return
	}
	r.becomeCandidate()
	term := r.currentTerm
	lastLogIndex, lastLogTerm := r.lastLogInfo()

	if len(r.peers) == 1 {
		r.becomeLeader()
		r.mu.Unlock()
		return
	}

	peers := make(PeerSet, len(r.peers))
	copy(peers, r.peers)
	r.mu.Unlock()

	var votes int64 = 1
	var once sync.Once

	for i := range peers {
		if i == r.id || peers[i] == nil {
			continue
		}
		peerIdx := i
		go func() {
			reply, err := peers[peerIdx].RequestVote(nil, &RequestVoteArgs{
				Term:         term,
				CandidateID:  r.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			})
			if err != nil {
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			if reply.Term > r.currentTerm {
				r.becomeFollower(reply.Term)
				return
			}

			if !reply.VoteGranted || r.state != Candidate || r.currentTerm != term {
				return
			}

			if atomic.AddInt64(&votes, 1) > int64(len(r.peers)/2) {
				once.Do(r.becomeLeader)
			}
		}()
	}
}

func (r *RaftNode) replicateToPeer(peerIdx int) {
	r.mu.Lock()
	if r.state != Leader {
		r.mu.Unlock()
		return
	}

	ni := r.nextIndex[peerIdx]
	if ni <= r.log[0].Index {
		r.mu.Unlock()
		go r.sendInstallSnapshot(peerIdx)
		return
	}
	prevLogIndex := ni - 1
	prevLogTerm := int64(0)
	if prevLogIndex >= 1 && prevLogIndex < len(r.log) {
		prevLogTerm = r.log[prevLogIndex].Term
	}

	entries := make([]LogEntry, 0, len(r.log)-ni)
	for i := ni; i < len(r.log); i++ {
		entries = append(entries, r.log[i])
	}

	term := r.currentTerm
	leaderCommit := r.commitIndex
	peer := r.peers[peerIdx]
	r.mu.Unlock()

	reply, err := peer.AppendEntries(nil, &AppendEntriesArgs{
		Term:         term,
		LeaderID:     r.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	})
	if err != nil {
		r.recorder.RecordRPC("append_entries", false)
		return
	}
	r.recorder.RecordRPC("append_entries", reply.Success)

	r.mu.Lock()
	defer r.mu.Unlock()

	if reply.Term > r.currentTerm {
		r.becomeFollower(reply.Term)
		return
	}

	if r.state != Leader || r.currentTerm != term {
		return
	}

	if reply.Success {
		newMatch := prevLogIndex + len(entries)
		if newMatch > r.matchIndex[peerIdx] {
			r.matchIndex[peerIdx] = newMatch
			r.nextIndex[peerIdx] = newMatch + 1
		}
		r.tryAdvanceCommitIndex()
	} else {
		if reply.ConflictTerm == -1 {
			r.nextIndex[peerIdx] = reply.ConflictIndex
		} else {
			found := -1
			for i := len(r.log) - 1; i >= 1; i-- {
				if r.log[i].Term == reply.ConflictTerm {
					found = i
					break
				}
			}
			if found != -1 {
				r.nextIndex[peerIdx] = found + 1
			} else {
				r.nextIndex[peerIdx] = reply.ConflictIndex
			}
		}
		if r.nextIndex[peerIdx] < 1 {
			r.nextIndex[peerIdx] = 1
		}
		go r.replicateToPeer(peerIdx)
	}
}

func (r *RaftNode) tryAdvanceCommitIndex() {
	for n := len(r.log) - 1; n > 0; n-- {
		entryIndex := r.log[n].Index
		if entryIndex <= r.commitIndex {
			continue
		}
		if r.log[n].Term != r.currentTerm {
			continue
		}
		count := 1
		for i := range r.peers {
			if i != r.id && r.matchIndex[i] >= entryIndex {
				count++
			}
		}
		if count > len(r.peers)/2 {
			r.commitIndex = entryIndex
			r.signalApply()
			break
		}
	}
}

func (r *RaftNode) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	reply := &RequestVoteReply{Term: r.currentTerm, VoteGranted: false}

	if args.Term < r.currentTerm {
		return reply, nil
	}

	if args.Term > r.currentTerm {
		r.becomeFollower(args.Term)
	}

	myLastIdx, myLastTerm := r.lastLogInfo()
	candidateUpToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

	if (r.votedFor == -1 || r.votedFor == args.CandidateID) && candidateUpToDate {
		r.votedFor = args.CandidateID
		r.persist()
		reply.VoteGranted = true
		select {
		case r.resetElectionTimer <- struct{}{}:
		default:
		}
	}

	reply.Term = r.currentTerm
	r.recorder.RecordRPC("request_vote", reply.VoteGranted)
	return reply, nil
}

func (r *RaftNode) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	reply := &AppendEntriesReply{
		Term:          r.currentTerm,
		Success:       false,
		ConflictIndex: -1,
		ConflictTerm:  -1,
	}

	if args.Term < r.currentTerm {
		return reply, nil
	}

	if args.Term > r.currentTerm {
		r.becomeFollower(args.Term)
	}

	r.leaderID = args.LeaderID

	select {
	case r.resetElectionTimer <- struct{}{}:
	default:
	}

	prevIdx := args.PrevLogIndex
	if prevIdx > 0 {
		if prevIdx < r.log[0].Index {
			reply.ConflictIndex = r.log[len(r.log)-1].Index
			reply.ConflictTerm = -1
			return reply, nil
		}

		slicePos := prevIdx - r.log[0].Index
		if slicePos >= len(r.log) {
			reply.ConflictIndex = r.log[len(r.log)-1].Index + 1
			reply.ConflictTerm = -1
			return reply, nil
		}
		if r.log[slicePos].Term != args.PrevLogTerm {
			reply.ConflictTerm = r.log[slicePos].Term
			for i := slicePos; i >= 1 && r.log[i].Term == reply.ConflictTerm; i-- {
				reply.ConflictIndex = r.log[i].Index
			}
			if reply.ConflictIndex == -1 {
				reply.ConflictIndex = r.log[0].Index
			}
			return reply, nil
		}
	}

	insertIdx := prevIdx + 1
	for _, e := range args.Entries {
		if insertIdx < len(r.log) {
			if r.log[insertIdx].Term != e.Term {
				r.log = r.log[:insertIdx]
			} else {
				insertIdx++
				continue
			}
		}
		r.log = append(r.log, LogEntry{
			Term:    e.Term,
			Index:   insertIdx,
			Command: e.Command,
		})
		insertIdx++
	}
	r.persist()

	if args.LeaderCommit > r.commitIndex {
		r.commitIndex = min(args.LeaderCommit, r.log[len(r.log)-1].Index)
		r.signalApply()
	}

	reply.Success = true
	reply.Term = r.currentTerm
	r.recorder.RecordRPC("append_entries", true)
	return reply, nil
}

func (r *RaftNode) InstallSnapshot(args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if args.Term < r.currentTerm {
		return &InstallSnapshotReply{Term: r.currentTerm}, nil
	}

	if args.Term > r.currentTerm {
		r.becomeFollower(args.Term)
	}

	select {
	case r.resetElectionTimer <- struct{}{}:
	default:
	}

	r.applyCh <- ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotIndex: int(args.LastIncludedIndex),
		SnapshotTerm:  args.LastIncludedTerm,
	}

	return &InstallSnapshotReply{Term: r.currentTerm}, nil
}

func (r *RaftNode) takeSnapshot(snapshotIndex int) {
	r.mu.Lock()
	if snapshotIndex > len(r.log)-1 {
		r.mu.Unlock()
		return
	}
	snapshotTerm := r.log[snapshotIndex].Term
	r.mu.Unlock()

	if r.sm == nil {
		return
	}

	snapData, err := r.sm.TakeSnapshot(snapshotIndex, snapshotTerm)
	if err != nil {
		logError("failed to take snapshot", "id", r.id, "index", snapshotIndex, "error", err)
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	newLog := make([]LogEntry, 1, len(r.log)-snapshotIndex)
	newLog[0] = LogEntry{Term: snapshotTerm, Index: snapshotIndex}
	newLog = append(newLog, r.log[snapshotIndex+1:]...)
	r.log = newLog

	r.snapshot = &Snapshot{
		LastIncludedIndex: snapshotIndex,
		LastIncludedTerm:  snapshotTerm,
	}
	r.persist()

	logInfo("snapshot taken", "id", r.id, "index", snapshotIndex, "term", snapshotTerm)
	_ = snapData
}

func (r *RaftNode) sliceIdx(absoluteIdx int) int {
	return absoluteIdx - r.log[0].Index
}

func (r *RaftNode) sendInstallSnapshot(peerIdx int) {
	r.mu.Lock()
	if r.state != Leader {
		r.mu.Unlock()
		return
	}

	if r.sm == nil {
		r.mu.Unlock()
		return
	}

	lastIdx := r.log[0].Index
	lastTerm := r.log[0].Term
	term := r.currentTerm
	peer := r.peers[peerIdx]
	r.mu.Unlock()

	if peer == nil {
		return
	}

	snapData, err := r.sm.TakeSnapshot(lastIdx, lastTerm)
	if err != nil {
		logError("failed to get snapshot for peer", "id", r.id, "peer", peerIdx, "error", err)
		return
	}

	reply, err := peer.InstallSnapshot(nil, &InstallSnapshotArgs{
		Term:              term,
		LeaderID:          r.id,
		LastIncludedIndex: lastIdx,
		LastIncludedTerm:  lastTerm,
		Data:              snapData,
	})
	if err != nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if reply.Term > r.currentTerm {
		r.becomeFollower(reply.Term)
		return
	}

	if r.state != Leader || r.currentTerm != term {
		return
	}

	r.nextIndex[peerIdx] = lastIdx + 1
	r.matchIndex[peerIdx] = lastIdx
}

func randomTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}
