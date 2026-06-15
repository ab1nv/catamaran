package raft_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/raft"
)

func TestMinorityPartition(t *testing.T) {
	cluster := newKVCluster(t, 5)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k%d", i)
		if !cluster.put(key, "val") {
			t.Fatalf("initial put failed at %d", i)
		}
	}

	minority1 := -1
	minority2 := -1
	for i := 0; i < 5 && (minority1 == -1 || minority2 == -1); i++ {
		if i != leader {
			if minority1 == -1 {
				minority1 = i
			} else {
				minority2 = i
			}
		}
	}

	for _, m := range []int{minority1, minority2} {
		for i := 0; i < 5; i++ {
			if i != m {
				cluster.transport.Isolate(m, i)
				cluster.transport.Isolate(i, m)
			}
		}
	}

	for _, m := range []int{minority1, minority2} {
		cluster.transport.RemoveNode(m)
	}
	for i := 0; i < 5; i++ {
		if i == minority1 || i == minority2 {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	time.Sleep(1 * time.Second)

	leader = cluster.waitForLeader(3 * time.Second)
	if leader == -1 || leader == minority1 || leader == minority2 {
		t.Fatal("leader should be in the majority partition")
	}

	for i := 10; i < 30; i++ {
		key := fmt.Sprintf("k%d", i)
		if !cluster.put(key, "val") {
			t.Fatalf("majority put failed at %d", i)
		}
	}

	time.Sleep(500 * time.Millisecond)

	for _, ni := range []int{minority1, minority2} {
		if cluster.stores[ni].Len() >= 30 {
			t.Errorf("minority node %d has %d keys, expected < 30", ni, cluster.stores[ni].Len())
		}
	}

	for i := 0; i < 5; i++ {
		if i == minority1 || i == minority2 {
			continue
		}
		if cluster.stores[i].Len() < 30 {
			t.Errorf("majority node %d has %d keys, expected at least 30", i, cluster.stores[i].Len())
		}
	}
}

func TestPartitionHeal(t *testing.T) {
	cluster := newKVCluster(t, 5)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k%d", i)
		if !cluster.put(key, "val") {
			t.Fatalf("initial put failed at %d", i)
		}
	}

	minority1 := -1
	minority2 := -1
	for i := 0; i < 5 && (minority1 == -1 || minority2 == -1); i++ {
		if i != leader {
			if minority1 == -1 {
				minority1 = i
			} else {
				minority2 = i
			}
		}
	}

	for _, m := range []int{minority1, minority2} {
		for i := 0; i < 5; i++ {
			if i != m {
				cluster.transport.Isolate(m, i)
				cluster.transport.Isolate(i, m)
			}
		}
	}

	for _, m := range []int{minority1, minority2} {
		cluster.transport.RemoveNode(m)
	}
	for i := 0; i < 5; i++ {
		if i == minority1 || i == minority2 {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	leader = cluster.waitForLeader(3 * time.Second)
	if leader == -1 || leader == minority1 || leader == minority2 {
		t.Fatal("leader should be in majority after partition")
	}

	for i := 10; i < 30; i++ {
		key := fmt.Sprintf("k%d", i)
		if !cluster.put(key, "val") {
			t.Fatalf("majority put failed at %d", i)
		}
	}

	for _, m := range []int{minority1, minority2} {
		for i := 0; i < 5; i++ {
			cluster.transport.Heal(m, i)
			cluster.transport.Heal(i, m)
		}
		cluster.transport.AddNode(m, cluster.nodes[m])
	}

	for i := 0; i < 5; i++ {
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	time.Sleep(3 * time.Second)

	if !cluster.assertConsistency() {
		t.Error("all nodes should have identical KV state after partition heal")
	}

	for i := 0; i < 5; i++ {
		if cluster.stores[i].Len() < 30 {
			t.Errorf("node %d has %d keys, expected at least 30 after heal",
				i, cluster.stores[i].Len())
		}
	}
}

func TestConcurrentWrites(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	var wg sync.WaitGroup
	numGoroutines := 10
	writesPerGoroutine := 50
	var successCount int64

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < writesPerGoroutine; i++ {
				key := fmt.Sprintf("k%d-%d", gid, i)
				if cluster.put(key, fmt.Sprintf("v%d-%d", gid, i)) {
					atomic.AddInt64(&successCount, 1)
				}
			}
		}(g)
	}
	wg.Wait()

	total := int64(numGoroutines * writesPerGoroutine)
	t.Logf("concurrent writes: %d/%d succeeded", successCount, total)

	if successCount < total*95/100 {
		t.Errorf("too many failed writes: %d/%d", successCount, total)
	}

	time.Sleep(1 * time.Second)

	if !cluster.assertConsistency() {
		t.Error("all nodes should have identical KV state after concurrent writes")
	}

	for i := 0; i < 3; i++ {
		if cluster.stores[i].Len() < int(successCount) {
			t.Errorf("node %d has %d keys, expected at least %d",
				i, cluster.stores[i].Len(), successCount)
		}
	}
}

func TestStaleLeader(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	oldLeader := cluster.waitForLeader(5 * time.Second)
	if oldLeader == -1 {
		t.Fatal("no leader elected")
	}

	if !cluster.put("before", "partition") {
		t.Fatal("pre-partition put failed")
	}

	f1 := (oldLeader + 1) % 3
	f2 := (oldLeader + 2) % 3

	for _, f := range []int{f1, f2} {
		cluster.transport.Isolate(oldLeader, f)
		cluster.transport.Isolate(f, oldLeader)
	}
	cluster.nodes[oldLeader].Stop()
	cluster.transport.RemoveNode(oldLeader)

	for i := 0; i < 3; i++ {
		if i == oldLeader {
			continue
		}
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	newLeader := cluster.waitForLeader(5 * time.Second)
	if newLeader == -1 || newLeader == oldLeader {
		t.Fatal("no new leader after partition")
	}

	if !cluster.put("after", "new_leader") {
		t.Fatal("post-partition put failed")
	}

	cluster.transport.AddNode(oldLeader, cluster.nodes[oldLeader])
	for _, f := range []int{f1, f2} {
		cluster.transport.Heal(oldLeader, f)
		cluster.transport.Heal(f, oldLeader)
	}

	for i := 0; i < 3; i++ {
		cluster.nodes[i].SetPeers(cluster.transport.GetPeers(i))
	}

	time.Sleep(2 * time.Second)

	st := cluster.nodes[oldLeader].State()
	if st == raft.Leader {
		t.Error("old leader should have stepped down after reconnection")
	}
}
