package kvstore

import (
	"sync"
)

type Command struct {
	Op    string
	Key   string
	Value string
}

type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *KVStore {
	return &KVStore{
		data: make(map[string]string),
	}
}

func (kv *KVStore) Apply(cmd Command) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch cmd.Op {
	case "PUT":
		kv.data[cmd.Key] = cmd.Value
	case "DELETE":
		delete(kv.data, cmd.Key)
	}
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

func (kv *KVStore) Restore(data map[string]string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data = make(map[string]string, len(data))
	for k, v := range data {
		kv.data[k] = v
	}
}
