package transport

import (
	"encoding/gob"
	"io"
	"net/http"

	"github.com/abhinav/catamaran/internal/raft"
)

type RPCHandler struct {
	node *raft.RaftNode
}

func NewRPCHandler(node *raft.RaftNode) *RPCHandler {
	return &RPCHandler{node: node}
}

func (h *RPCHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /rpc/request_vote", h.handleRequestVote)
	mux.HandleFunc("POST /rpc/append_entries", h.handleAppendEntries)
	mux.HandleFunc("POST /rpc/install_snapshot", h.handleInstallSnapshot)
}

func (h *RPCHandler) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var args raft.RequestVoteArgs
	if err := gob.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	reply, err := h.node.RequestVote(&args)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	if err := gob.NewEncoder(w).Encode(reply); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (h *RPCHandler) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args raft.AppendEntriesArgs
	if err := gob.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	reply, err := h.node.AppendEntries(&args)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	if err := gob.NewEncoder(w).Encode(reply); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (h *RPCHandler) handleInstallSnapshot(w http.ResponseWriter, r *http.Request) {
	var args raft.InstallSnapshotArgs
	if err := gob.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	reply, err := h.node.InstallSnapshot(&args)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	if err := gob.NewEncoder(w).Encode(reply); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (h *RPCHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	mux.ServeHTTP(w, r)
}

func writeGobResponse(w http.ResponseWriter, v any) error {
	if w == nil {
		return io.ErrClosedPipe
	}
	if err := gob.NewEncoder(w).Encode(v); err != nil {
		return err
	}
	return nil
}
