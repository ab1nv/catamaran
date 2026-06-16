package kvstore

import (
	"encoding/json"
	"sync"
)

type Command struct {
	Op       string `json:"op"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"client_id,omitempty"`
	SeqNum   uint64 `json:"seq_num,omitempty"`
}

type ClientSession struct {
	MaxSeqNum  uint64 `json:"max_seq_num"`
	LastResult string `json:"last_result"`
}

type KVStore struct {
	mu       sync.RWMutex
	data     map[string]string
	sessions map[string]ClientSession
}

func New() *KVStore {
	return &KVStore{
		data:     make(map[string]string),
		sessions: make(map[string]ClientSession),
	}
}

func (kv *KVStore) Apply(cmd Command) string {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if cmd.ClientID != "" && cmd.SeqNum > 0 {
		if sess, ok := kv.sessions[cmd.ClientID]; ok && cmd.SeqNum <= sess.MaxSeqNum {
			return sess.LastResult
		}
	}

	var result string
	switch cmd.Op {
	case "PUT":
		kv.data[cmd.Key] = cmd.Value
		result = "ok"
	case "DELETE":
		delete(kv.data, cmd.Key)
		result = "ok"
	}

	if cmd.ClientID != "" && cmd.SeqNum > 0 {
		kv.sessions[cmd.ClientID] = ClientSession{
			MaxSeqNum:  cmd.SeqNum,
			LastResult: result,
		}
	}

	return result
}

func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

func (kv *KVStore) Len() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return len(kv.data)
}

func (kv *KVStore) Snapshot() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	snap := make(map[string]string, len(kv.data))
	for k, v := range kv.data {
		snap[k] = v
	}
	return snap
}

func (kv *KVStore) SnapshotWithSessions() (map[string]string, map[string]ClientSession) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	data := make(map[string]string, len(kv.data))
	for k, v := range kv.data {
		data[k] = v
	}
	sessions := make(map[string]ClientSession, len(kv.sessions))
	for k, v := range kv.sessions {
		sessions[k] = v
	}
	return data, sessions
}

func (kv *KVStore) Restore(data map[string]string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data = make(map[string]string, len(data))
	for k, v := range data {
		kv.data[k] = v
	}
}

func (kv *KVStore) RestoreWithSessions(data map[string]string, sessions map[string]ClientSession) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data = make(map[string]string, len(data))
	for k, v := range data {
		kv.data[k] = v
	}
	kv.sessions = make(map[string]ClientSession, len(sessions))
	for k, v := range sessions {
		kv.sessions[k] = v
	}
}

func (kv *KVStore) RegisterSession(clientID string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if _, ok := kv.sessions[clientID]; !ok {
		kv.sessions[clientID] = ClientSession{}
	}
}

func (kv *KVStore) SessionResult() string {
	v, _ := json.Marshal("") // placeholder
	return string(v)
}
