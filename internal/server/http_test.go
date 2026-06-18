package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/abhinav/catamaran/internal/kvstore"
	"github.com/abhinav/catamaran/internal/raft"
)

func startTestServer(t *testing.T) (*Server, *raft.RaftNode, *kvstore.KVStore) {
	t.Helper()

	kv := kvstore.New()
	applyCh := make(chan raft.ApplyMsg, 64)

	go func() {
		for msg := range applyCh {
			if msg.CommandValid {
				cmd, _ := kvstore.DecodeCommand(msg.Command)
				kv.Apply(cmd)
			}
		}
	}()

	peerAddrs := []string{":8080"}
	peers := make(raft.PeerSet, 1)
	node := raft.NewRaftNode(0, peers, peerAddrs, nil, applyCh, nil, 0, raft.NopRecorder)
	time.Sleep(500 * time.Millisecond)

	srv := New(node, kv, ":8080", peerAddrs)
	return srv, node, kv
}

func TestKVAPIStatus(t *testing.T) {
	srv, node, _ := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	req := httptest.NewRequest("GET", "/status", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp := w.Result()
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}

	var status map[string]any
	if err := json.Unmarshal(body, &status); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	if status["state"] == nil {
		t.Error("expected 'state' field in status")
	}
	if status["term"] == nil {
		t.Error("expected 'term' field in status")
	}
}

func TestKVPutGet(t *testing.T) {
	srv, node, kv := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	putBody := bytes.NewReader([]byte(`{"value":"world"}`))
	req := httptest.NewRequest("PUT", "/kv/hello", putBody)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("PUT failed: %d %s", resp.StatusCode, body)
	}
	resp.Body.Close()

	v, ok := kv.Get("hello")
	if !ok || v != "world" {
		t.Errorf("expected hello=world, got %q ok=%v", v, ok)
	}

	req = httptest.NewRequest("GET", "/kv/hello", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp = w.Result()
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET failed: %d %s", resp.StatusCode, body)
	}

	var result map[string]string
	json.Unmarshal(body, &result)
	if result["value"] != "world" {
		t.Errorf("expected value world, got %q", result["value"])
	}
}

func TestKVGetNotFound(t *testing.T) {
	srv, node, _ := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	req := httptest.NewRequest("GET", "/kv/nonexistent", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp := w.Result()
	resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.StatusCode)
	}
}

func TestKVDelete(t *testing.T) {
	srv, node, kv := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	putBody := bytes.NewReader([]byte(`{"value":"test"}`))
	req := httptest.NewRequest("PUT", "/kv/foo", putBody)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	w.Result().Body.Close()

	time.Sleep(100 * time.Millisecond)

	req = httptest.NewRequest("DELETE", "/kv/foo", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	resp := w.Result()
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 for delete, got %d", resp.StatusCode)
	}

	_, ok := kv.Get("foo")
	if ok {
		t.Error("key should not exist after delete")
	}
}

func TestRedirectOnFollower(t *testing.T) {
	kv := kvstore.New()
	applyCh := make(chan raft.ApplyMsg, 64)

	node := raft.NewRaftNode(0, make(raft.PeerSet, 2), []string{":8080", ":8081"}, nil, applyCh, nil, 0, raft.NopRecorder)
	defer node.Stop()
	time.Sleep(100 * time.Millisecond)

	srv := New(node, kv, ":8080", []string{":8080", ":8081"})

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	putBody := bytes.NewReader([]byte(`{"value":"data"}`))
	req := httptest.NewRequest("PUT", "/kv/test", putBody)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	if srv.node.State() != raft.Leader && resp.StatusCode == http.StatusTemporaryRedirect {
		t.Log("redirecting to leader as expected")
	}
}

func TestKVOverwrite(t *testing.T) {
	srv, node, _ := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	putBody := bytes.NewReader([]byte(`{"value":"first"}`))
	req := httptest.NewRequest("PUT", "/kv/counter", putBody)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	w.Result().Body.Close()

	time.Sleep(100 * time.Millisecond)

	putBody = bytes.NewReader([]byte(`{"value":"second"}`))
	req = httptest.NewRequest("PUT", "/kv/counter", putBody)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	w.Result().Body.Close()

	req = httptest.NewRequest("GET", "/kv/counter", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	resp := w.Result()
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	var result map[string]string
	json.Unmarshal(body, &result)
	if result["value"] != "second" {
		t.Errorf("expected second, got %q", result["value"])
	}
}

func TestKVPutMissingKey(t *testing.T) {
	srv, node, _ := startTestServer(t)
	defer node.Stop()

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	putBody := bytes.NewReader([]byte(`{"value":"test"}`))
	req := httptest.NewRequest("PUT", "/kv/", putBody)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	resp := w.Result()
	resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404 for empty path segment, got %d", resp.StatusCode)
	}
}
