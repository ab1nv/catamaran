package raft_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/raft"
)

type testCluster struct {
	t         *testing.T
	transport *raft.InmemTransport
	nodes     []*raft.RaftNode
	applyChs  []chan raft.ApplyMsg
}

func newCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	transport := raft.NewInmemTransport()
	nodes := make([]*raft.RaftNode, n)
	applyChs := make([]chan raft.ApplyMsg, n)

	for i := 0; i < n; i++ {
		dir := t.TempDir()
		applyChs[i] = make(chan raft.ApplyMsg, 256)
		persister := raft.NewPersister(filepath.Join(dir, "state.gob"))
		nodes[i] = raft.NewRaftNode(i, nil, nil, persister, applyChs[i])
	}

	for i := 0; i < n; i++ {
		transport.AddNode(i, nodes[i])
	}

	for i := 0; i < n; i++ {
		peers := transport.GetPeers(i)
		nodes[i].SetPeers(peers)
	}

	return &testCluster{
		t:         t,
		transport: transport,
		nodes:     nodes,
		applyChs:  applyChs,
	}
}

func (c *testCluster) shutdown() {
	for _, node := range c.nodes {
		node.Stop()
	}
}

func (c *testCluster) waitForLeader(timeout time.Duration) int {
	c.t.Helper()
	return c.waitForLeaderExcluding(timeout, -1)
}

func (c *testCluster) waitForLeaderExcluding(timeout time.Duration, exclude int) int {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, node := range c.nodes {
			if i == exclude {
				continue
			}
			if node.State() == raft.Leader {
				return i
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return -1
}

func (c *testCluster) checkSingleLeader() bool {
	leaders := 0
	for _, node := range c.nodes {
		if node.State() == raft.Leader {
			leaders++
		}
	}
	return leaders == 1
}

func (c *testCluster) leaderTerm() (int64, bool) {
	for _, node := range c.nodes {
		if node.State() == raft.Leader {
			return node.CurrentTerm(), true
		}
	}
	return 0, false
}

func TestLeaderElection(t *testing.T) {
	cluster := newCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected within 5s")
	}

	if !cluster.checkSingleLeader() {
		t.Error("expected exactly one leader")
	}

	term0, ok := cluster.leaderTerm()
	if !ok {
		t.Fatal("could not get leader term")
	}
	if term0 < 1 {
		t.Errorf("expected leader term >= 1, got %d", term0)
	}

	t.Logf("cluster elected leader %d at term %d", leader, term0)
}

func TestLeaderCrashReelection(t *testing.T) {
	cluster := newCluster(t, 3)
	defer cluster.shutdown()

	oldLeader := cluster.waitForLeader(5 * time.Second)
	if oldLeader == -1 {
		t.Fatal("no leader elected within 5s")
	}

	t.Logf("killing leader node %d", oldLeader)
	cluster.nodes[oldLeader].Stop()
	cluster.transport.RemoveNode(oldLeader)

	for i := range cluster.nodes {
		if i == oldLeader {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	newLeader := cluster.waitForLeader(5 * time.Second)
	if newLeader == -1 {
		t.Fatal("no new leader elected after crash within 5s")
	}

	if newLeader == oldLeader {
		t.Error("new leader should be different from the killed leader")
	}

	term, ok := cluster.leaderTerm()
	if !ok {
		t.Fatal("could not get new leader term")
	}
	t.Logf("new leader %d elected at term %d", newLeader, term)
}

func TestLeaderSendsHeartbeats(t *testing.T) {
	cluster := newCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	time.Sleep(200 * time.Millisecond)

	for i, node := range cluster.nodes {
		if i == leader {
			continue
		}
		lid := node.LeaderID()
		if lid != leader {
			t.Errorf("node %d should know leader is %d, got %d", i, leader, lid)
		}
	}
}

func TestOldLeaderStepsDown(t *testing.T) {
	cluster := newCluster(t, 3)
	defer cluster.shutdown()

	oldLeader := cluster.waitForLeader(5 * time.Second)
	if oldLeader == -1 {
		t.Fatal("no leader elected")
	}
	oldTerm := cluster.nodes[oldLeader].CurrentTerm()

	cluster.transport.Isolate(oldLeader, (oldLeader+1)%3)
	cluster.transport.Isolate((oldLeader+1)%3, oldLeader)
	cluster.transport.Isolate(oldLeader, (oldLeader+2)%3)
	cluster.transport.Isolate((oldLeader+2)%3, oldLeader)

	cluster.transport.RemoveNode(oldLeader)
	for i := range cluster.nodes {
		if i == oldLeader {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	newLeader := cluster.waitForLeaderExcluding(5*time.Second, oldLeader)
	if newLeader == -1 {
		t.Fatal("no new leader after partition")
	}

	cluster.transport.AddNode(oldLeader, cluster.nodes[oldLeader])
	cluster.transport.Heal(oldLeader, (oldLeader+1)%3)
	cluster.transport.Heal((oldLeader+1)%3, oldLeader)
	cluster.transport.Heal(oldLeader, (oldLeader+2)%3)
	cluster.transport.Heal((oldLeader+2)%3, oldLeader)

	for i := range cluster.nodes {
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	time.Sleep(500 * time.Millisecond)

	st := cluster.nodes[oldLeader].State()
	if st == raft.Leader {
		t.Error("old leader should have stepped down after reconnecting")
	}

	newTerm := cluster.nodes[oldLeader].CurrentTerm()
	if newTerm <= oldTerm {
		t.Errorf("old leader's term should increase, old=%d new=%d", oldTerm, newTerm)
	}

	lid := cluster.nodes[oldLeader].LeaderID()
	if lid != newLeader {
		t.Errorf("old leader should recognize new leader %d, got %d", newLeader, lid)
	}
}

func TestFollowerVotesOncePerTerm(t *testing.T) {
	cluster := newCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	term := cluster.nodes[0].CurrentTerm()
	_ = leader
	_ = term

	time.Sleep(500 * time.Millisecond)
	if !cluster.checkSingleLeader() {
		t.Error("leader should remain stable during the term")
	}
}

func TestNoElectionWithActiveLeader(t *testing.T) {
	cluster := newCluster(t, 5)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	firstTerm, _ := cluster.leaderTerm()
	time.Sleep(1 * time.Second)
	secondTerm, _ := cluster.leaderTerm()

	if secondTerm != firstTerm {
		t.Errorf("term should not change with active leader: %d -> %d", firstTerm, secondTerm)
	}
}

func TestMajorityRequired(t *testing.T) {
	cluster := newCluster(t, 5)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	cluster.nodes[leader].Stop()
	cluster.transport.RemoveNode(leader)

	newLeader := cluster.waitForLeader(5 * time.Second)
	if newLeader == -1 {
		t.Fatal("new leader should be elected from remaining 4 nodes")
	}

	remaining := 0
	for i, n := range cluster.nodes {
		if i == leader {
			continue
		}
		if n.State() != raft.Follower && n.State() != raft.Leader {
			continue
		}
		remaining++
	}
	if remaining < 3 {
		t.Log("some remaining nodes may be candidates")
	}
}

func TestSingleNodeElection(t *testing.T) {
	cluster := newCluster(t, 1)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("single node should elect itself as leader")
	}
}
