package kvstore

import (
	"sync"
	"testing"
)

func TestNewKVStore(t *testing.T) {
	kv := New()
	if kv == nil {
		t.Fatal("NewKVStore returned nil")
	}
	if kv.Len() != 0 {
		t.Errorf("new store should be empty, got %d entries", kv.Len())
	}
}

func TestPutAndGet(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "hello", Value: "world"})

	v, ok := kv.Get("hello")
	if !ok {
		t.Error("expected key 'hello' to exist")
	}
	if v != "world" {
		t.Errorf("expected value 'world', got '%s'", v)
	}

	if kv.Len() != 1 {
		t.Errorf("expected 1 entry, got %d", kv.Len())
	}
}

func TestGetNonExistent(t *testing.T) {
	kv := New()
	v, ok := kv.Get("nonexistent")
	if ok {
		t.Errorf("expected key not found, got value '%s'", v)
	}
}

func TestDelete(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "foo", Value: "bar"})
	kv.Apply(Command{Op: "DELETE", Key: "foo"})

	if kv.Len() != 0 {
		t.Errorf("expected 0 entries after delete, got %d", kv.Len())
	}

	_, ok := kv.Get("foo")
	if ok {
		t.Error("expected key 'foo' to not exist after delete")
	}
}

func TestOverwriteValue(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "counter", Value: "1"})
	kv.Apply(Command{Op: "PUT", Key: "counter", Value: "2"})

	v, ok := kv.Get("counter")
	if !ok {
		t.Error("expected key to exist")
	}
	if v != "2" {
		t.Errorf("expected value '2', got '%s'", v)
	}
}

func TestConcurrentAccess(t *testing.T) {
	kv := New()
	var wg sync.WaitGroup
	n := 100

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a' + i%26))
			kv.Apply(Command{Op: "PUT", Key: key, Value: key})
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a' + i%26))
			kv.Get(key)
		}(i)
	}
	wg.Wait()
}

func TestSnapshot(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "a", Value: "1"})
	kv.Apply(Command{Op: "PUT", Key: "b", Value: "2"})

	snap := kv.Snapshot()
	if len(snap) != 2 {
		t.Errorf("expected 2 entries in snapshot, got %d", len(snap))
	}
	if snap["a"] != "1" || snap["b"] != "2" {
		t.Errorf("snapshot data mismatch")
	}
}

func TestRestore(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "old", Value: "data"})

	kv.Restore(map[string]string{"new": "restored", "another": "value"})

	if kv.Len() != 2 {
		t.Errorf("expected 2 entries after restore, got %d", kv.Len())
	}

	v, ok := kv.Get("new")
	if !ok || v != "restored" {
		t.Errorf("restore data mismatch, got '%s', ok=%v", v, ok)
	}

	_, ok = kv.Get("old")
	if ok {
		t.Error("old key should not exist after restore")
	}
}

func TestSnapshotIsIndependent(t *testing.T) {
	kv := New()
	kv.Apply(Command{Op: "PUT", Key: "key", Value: "val"})

	snap := kv.Snapshot()
	snap["key"] = "modified"

	v, _ := kv.Get("key")
	if v != "val" {
		t.Errorf("modifying snapshot should not affect store, got '%s'", v)
	}
}
