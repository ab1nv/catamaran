package kvstore

import (
	"testing"
)

func TestExactlyOnceDuplicateRequest(t *testing.T) {
	kv := New()

	r1 := kv.Apply(Command{
		Op:       "PUT",
		Key:      "balance",
		Value:    "100",
		ClientID: "client-1",
		SeqNum:   1,
	})
	if r1 != "ok" {
		t.Errorf("first apply should succeed, got %q", r1)
	}

	r2 := kv.Apply(Command{
		Op:       "PUT",
		Key:      "balance",
		Value:    "200",
		ClientID: "client-1",
		SeqNum:   1,
	})
	if r2 != "ok" {
		t.Errorf("duplicate should return cached result 'ok', got %q", r2)
	}

	v, ok := kv.Get("balance")
	if !ok || v != "100" {
		t.Errorf("balance should still be 100, got %q", v)
	}
}

func TestExactlyOnceNewSeqNum(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "k", Value: "a", ClientID: "c1", SeqNum: 1})
	kv.Apply(Command{Op: "PUT", Key: "k", Value: "b", ClientID: "c1", SeqNum: 2})

	v, ok := kv.Get("k")
	if !ok || v != "b" {
		t.Errorf("should apply higher seq num, got %q", v)
	}
}

func TestExactlyOnceDifferentClients(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "k", Value: "a", ClientID: "c1", SeqNum: 1})
	kv.Apply(Command{Op: "PUT", Key: "k", Value: "b", ClientID: "c2", SeqNum: 1})

	v, ok := kv.Get("k")
	if !ok || v != "b" {
		t.Errorf("different clients should both apply, got %q", v)
	}
}

func TestExactlyOnceNoClientID(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "k", Value: "a"})
	kv.Apply(Command{Op: "PUT", Key: "k", Value: "b"})

	v, ok := kv.Get("k")
	if !ok || v != "b" {
		t.Errorf("without client ID, all applies go through, got %q", v)
	}
}

func TestExactlyOnceDeleteDedup(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "k", Value: "val", ClientID: "c1", SeqNum: 1})
	r := kv.Apply(Command{Op: "DELETE", Key: "k", ClientID: "c1", SeqNum: 2})
	if r != "ok" {
		t.Errorf("delete should succeed, got %q", r)
	}

	r = kv.Apply(Command{Op: "DELETE", Key: "k", ClientID: "c1", SeqNum: 2})
	if r != "ok" {
		t.Errorf("duplicate delete should return cached, got %q", r)
	}

	_, ok := kv.Get("k")
	if ok {
		t.Error("key should be deleted")
	}
}

func TestSessionsIncludedInSnapshot(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "x", Value: "1", ClientID: "c1", SeqNum: 1})
	kv.Apply(Command{Op: "PUT", Key: "y", Value: "2", ClientID: "c2", SeqNum: 3})

	data, sessions := kv.SnapshotWithSessions()
	if len(data) != 2 {
		t.Errorf("expected 2 data entries, got %d", len(data))
	}
	if len(sessions) != 2 {
		t.Errorf("expected 2 sessions, got %d", len(sessions))
	}
	if sessions["c1"].MaxSeqNum != 1 {
		t.Errorf("c1 max seq expected 1, got %d", sessions["c1"].MaxSeqNum)
	}
	if sessions["c2"].MaxSeqNum != 3 {
		t.Errorf("c2 max seq expected 3, got %d", sessions["c2"].MaxSeqNum)
	}
}

func TestRestoreWithSessions(t *testing.T) {
	kv := New()

	kv.Apply(Command{Op: "PUT", Key: "x", Value: "1", ClientID: "c1", SeqNum: 1})

	data, sessions := kv.SnapshotWithSessions()

	kv2 := New()
	kv2.RestoreWithSessions(data, sessions)

	v, ok := kv2.Get("x")
	if !ok || v != "1" {
		t.Errorf("restore failed, got %q", v)
	}

	r := kv2.Apply(Command{Op: "PUT", Key: "x", Value: "2", ClientID: "c1", SeqNum: 1})
	if r != "ok" {
		t.Error("duplicate after restore should be deduplicated")
	}

	v, ok = kv2.Get("x")
	if v != "1" {
		t.Errorf("duplicate should not overwrite after restore, got %q", v)
	}
}

func TestRegisterSession(t *testing.T) {
	kv := New()
	kv.RegisterSession("my-client")

	r := kv.Apply(Command{Op: "PUT", Key: "k", Value: "v", ClientID: "my-client", SeqNum: 1})
	if r != "ok" {
		t.Errorf("apply should succeed, got %q", r)
	}
}
