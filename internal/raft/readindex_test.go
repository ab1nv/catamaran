package raft_test

import (
	"context"
	"testing"
	"time"
)

func TestReadIndexWithActiveLeader(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	if !cluster.put("hello", "world") {
		t.Fatal("put failed")
	}

	ctx := context.Background()
	idx, err := cluster.nodes[leader].ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex failed: %v", err)
	}
	if idx <= 0 {
		t.Errorf("expected positive read index, got %d", idx)
	}

	v, ok := cluster.stores[leader].Get("hello")
	if !ok || v != "world" {
		t.Errorf("expected hello=world, got %q ok=%v", v, ok)
	}
}

func TestReadIndexAfterWrite(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	for i := 0; i < 10; i++ {
		key := "k" + string(rune('0'+i))
		if !cluster.put(key, "v") {
			t.Fatalf("put failed at %d", i)
		}
	}

	leader := cluster.waitForLeader(2 * time.Second)
	if leader == -1 {
		t.Fatal("no leader")
	}

	ctx := context.Background()
	_, err := cluster.nodes[leader].ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex failed: %v", err)
	}

	for i := 0; i < 10; i++ {
		key := "k" + string(rune('0'+i))
		v, ok := cluster.stores[leader].Get(key)
		if !ok || v != "v" {
			t.Errorf("missing key %s after ReadIndex", key)
		}
	}
}

func TestReadIndexFollowerRedirect(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitForLeader(5 * time.Second)
	if leader == -1 {
		t.Fatal("no leader elected")
	}

	if !cluster.put("x", "y") {
		t.Fatal("put failed")
	}

	follower := -1
	for i := 0; i < 3; i++ {
		if i != leader {
			follower = i
			break
		}
	}
	if follower == -1 {
		t.Fatal("no follower found")
	}

	ctx := context.Background()
	_, err := cluster.nodes[follower].ReadIndex(ctx)
	if err == nil {
		t.Error("ReadIndex should fail on follower")
	}
}

func TestStaleLocalRead(t *testing.T) {
	cluster := newKVCluster(t, 3)
	defer cluster.shutdown()

	if cluster.waitForLeader(5*time.Second) == -1 {
		t.Fatal("no leader elected")
	}

	if !cluster.put("key", "val") {
		t.Fatal("put failed")
	}

	time.Sleep(200 * time.Millisecond)

	for i := 0; i < 3; i++ {
		v, ok := cluster.stores[i].Get("key")
		if !ok || v != "val" {
			t.Errorf("node %d: stale read should see 'val', got %q", i, v)
		}
	}
}
