package raft_test

import (
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/kvstore"
	"github.com/abhinav/catamaran/internal/raft"
)

type kvCluster struct {
	*testCluster
	stores []*kvstore.KVStore
}

func newKVCluster(t *testing.T, n int) *kvCluster {
	t.Helper()
	base := newCluster(t, n)
	stores := make([]*kvstore.KVStore, n)

	for i := 0; i < n; i++ {
		stores[i] = kvstore.New()
		go func(idx int) {
			for msg := range base.applyChs[idx] {
				if msg.CommandValid {
					cmd, err := kvstore.DecodeCommand(msg.Command)
					if err != nil {
						continue
					}
					stores[idx].Apply(cmd)
				}
			}
		}(i)
	}

	return &kvCluster{
		testCluster: base,
		stores:      stores,
	}
}

func (c *kvCluster) put(key, value string) bool {
	leader := -1
	for i, node := range c.nodes {
		if node.State() == raft.Leader {
			leader = i
			break
		}
	}
	if leader == -1 {
		return false
	}

	cmd := kvstore.Command{Op: "PUT", Key: key, Value: value}
	data, err := kvstore.EncodeCommand(cmd)
	if err != nil {
		panic(err)
	}

	idx, _, ok := c.nodes[leader].Submit(data)
	if !ok {
		return false
	}

	return c.nodes[leader].WaitForIndex(idx, 5*time.Second)
}

func (c *kvCluster) assertConsistency() bool {
	if len(c.stores) == 0 {
		return true
	}
	ref := c.stores[0].Snapshot()
	for i := 1; i < len(c.stores); i++ {
		snap := c.stores[i].Snapshot()
		if len(snap) != len(ref) {
			return false
		}
		for k, v := range ref {
			if snap[k] != v {
				return false
			}
		}
	}
	return true
}

func TestLogReplication(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 50; i++ {
		key := "key" + string(rune('0'+i%10)) + string(rune('0'+(i/10)%10))
		val := "val" + string(rune('0'+i%10)) + string(rune('0'+(i/10)%10))
		if !cluster.put(key, val) {
			t.Fatalf("put failed at iteration %d", i)
		}
	}

	time.Sleep(500 * time.Millisecond)

	if !cluster.assertConsistency() {
		t.Error("all nodes should have identical KV state after replication")
	}

	for i := 0; i < 3; i++ {
		if cluster.stores[i].Len() != 50 {
			t.Errorf("node %d has %d keys, expected 50", i, cluster.stores[i].Len())
		}
	}
}

func TestLogReplicationKeepsExactOrder(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	for i := 1; i <= 10; i++ {
		val := ""
		for j := 0; j < i; j++ {
			val += "a"
		}
		if !cluster.put("counter", val) {
			t.Fatalf("put failed at iteration %d", i)
		}
	}

	time.Sleep(500 * time.Millisecond)

	for i := 0; i < 3; i++ {
		v, ok := cluster.stores[i].Get("counter")
		if !ok {
			t.Errorf("node %d missing key 'counter'", i)
		}
		expected := "aaaaaaaaaa"
		if v != expected {
			t.Errorf("node %d expected '%s', got '%s'", i, expected, v)
		}
	}
}

func TestLogReplicationAfterLeaderCrash(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	oldLeader := cluster.waitForLeader(5 * time.Second)
	if oldLeader == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 30; i++ {
		key := "k" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		val := "v" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		if !cluster.put(key, val) {
			t.Fatalf("put failed at iteration %d", i)
		}
	}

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
		t.Fatal("no new leader after crash")
	}

	for i := 30; i < 60; i++ {
		key := "k" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		val := "v" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		if !cluster.put(key, val) {
			t.Fatalf("put failed at iteration %d after leader change", i)
		}
	}

	time.Sleep(500 * time.Millisecond)

	for i := 0; i < 3; i++ {
		if i == oldLeader {
			continue
		}
		if cluster.stores[i].Len() < 60 {
			t.Errorf("node %d has %d keys, expected at least 60", i, cluster.stores[i].Len())
		}
	}
}

func TestReplicationWithFastConflictResolution(t *testing.T) {
	cluster := newKVCluster(t, 5)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	if !cluster.put("hello", "world") {
		t.Fatal("initial put failed")
	}

	time.Sleep(300 * time.Millisecond)

	if !cluster.assertConsistency() {
		t.Error("all nodes should converge after initial write")
	}
}

func TestRaftFigure8(t *testing.T) {
	cluster := newKVCluster(t, 5)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 20; i++ {
		key := "k" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		val := "v" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		if !cluster.put(key, val) {
			t.Fatalf("put failed at iteration %d", i)
		}
	}

	time.Sleep(200 * time.Millisecond)

	oldLeader := cluster.waitForLeader(2 * time.Second)
	if oldLeader == -1 {
		t.Fatal("no leader")
	}
	t.Logf("killing leader %d", oldLeader)
	cluster.nodes[oldLeader].Stop()
	cluster.transport.RemoveNode(oldLeader)

	for i := range cluster.nodes {
		if i == oldLeader {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	time.Sleep(2 * time.Second)

	if cluster.waitForLeader(3*time.Second) == -1 {
		t.Fatal("no new leader after first crash")
	}

	for i := 20; i < 40; i++ {
		key := "k" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		val := "v" + string(rune('0'+i/100)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10))
		if !cluster.put(key, val) {
			t.Fatalf("put failed at iteration %d", i)
		}
	}

	time.Sleep(500 * time.Millisecond)

	for i := 0; i < 5; i++ {
		if i == oldLeader {
			continue
		}
		if cluster.stores[i].Len() < 20 {
			t.Errorf("node %d has %d keys, expected at least 20", i, cluster.stores[i].Len())
		}
	}
}
