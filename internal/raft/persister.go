package raft

import (
	"encoding/gob"
	"os"
	"sync"
)

type Persister struct {
	mu       sync.Mutex
	filePath string
}

type persistedState struct {
	CurrentTerm int64
	VotedFor    int
	Log         []LogEntry
}

func NewPersister(filePath string) *Persister {
	return &Persister{filePath: filePath}
}

func (p *Persister) Save(term int64, votedFor int, log []LogEntry) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	tmp := p.filePath + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}

	enc := gob.NewEncoder(f)
	if err := enc.Encode(persistedState{
		CurrentTerm: term,
		VotedFor:    votedFor,
		Log:         log,
	}); err != nil {
		f.Close()
		return err
	}

	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}

	if err := f.Close(); err != nil {
		return err
	}

	return os.Rename(tmp, p.filePath)
}

func (p *Persister) Load() (int64, int, []LogEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	f, err := os.Open(p.filePath)
	if os.IsNotExist(err) {
		return 0, -1, nil, nil
	}
	if err != nil {
		return 0, 0, nil, err
	}
	defer f.Close()

	var state persistedState
	dec := gob.NewDecoder(f)
	if err := dec.Decode(&state); err != nil {
		return 0, 0, nil, err
	}

	return state.CurrentTerm, state.VotedFor, state.Log, nil
}
