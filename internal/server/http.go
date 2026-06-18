package server

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/abhinav/catamaran/internal/kvstore"
	"github.com/abhinav/catamaran/internal/raft"
)

type Server struct {
	node      *raft.RaftNode
	kv        *kvstore.KVStore
	httpAddr  string
	peerAddrs []string
	logger    *slog.Logger
}

func New(node *raft.RaftNode, kv *kvstore.KVStore, httpAddr string, peerAddrs []string) *Server {
	return &Server{
		node:      node,
		kv:        kv,
		httpAddr:  httpAddr,
		peerAddrs: peerAddrs,
		logger:    slog.Default(),
	}
}

func (s *Server) SetLogger(l *slog.Logger) {
	s.logger = l
}

func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("POST /session", s.handleRegisterSession)
}

func (s *Server) RedirectToLeader(w http.ResponseWriter, r *http.Request) {
	leaderID := s.node.LeaderID()
	if leaderID == -1 || leaderID >= len(s.peerAddrs) {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "no leader known",
		})
		return
	}
	leaderAddr := s.peerAddrs[leaderID]
	if leaderAddr == "" {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "no leader address",
		})
		return
	}
	http.Redirect(w, r, "http://"+leaderAddr+r.URL.Path, http.StatusTemporaryRedirect)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing key"})
		return
	}

	if r.URL.Query().Get("stale") == "true" {
		v, ok := s.kv.Get(key)
		if !ok {
			s.writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found", "key": key})
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"key": key, "value": v})
		return
	}

	if s.node.State() != raft.Leader {
		s.RedirectToLeader(w, r)
		return
	}

	_, err := s.node.ReadIndex(r.Context())
	if err != nil {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}

	v, ok := s.kv.Get(key)
	if !ok {
		s.writeJSON(w, http.StatusNotFound, map[string]string{"error": "key not found", "key": key})
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]string{"key": key, "value": v})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	if s.node.State() != raft.Leader {
		s.RedirectToLeader(w, r)
		return
	}

	key := r.PathValue("key")
	if key == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing key"})
		return
	}

	var body struct {
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}

	clientID := r.Header.Get("X-Client-ID")
	seqNumStr := r.Header.Get("X-Seq-Num")
	var seqNum uint64
	if seqNumStr != "" {
		var err error
		seqNum, err = strconv.ParseUint(seqNumStr, 10, 64)
		if err != nil {
			s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid X-Seq-Num"})
			return
		}
	}

	cmd := kvstore.Command{
		Op:       "PUT",
		Key:      key,
		Value:    body.Value,
		ClientID: clientID,
		SeqNum:   seqNum,
	}
	data, err := kvstore.EncodeCommand(cmd)
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "encode failed"})
		return
	}

	idx, _, ok := s.node.Submit(data)
	if !ok {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "not leader",
		})
		return
	}

	if !s.node.WaitForIndex(idx, 3*time.Second) {
		s.writeJSON(w, http.StatusRequestTimeout, map[string]string{
			"error": "apply timeout",
		})
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"key":   key,
		"value": body.Value,
		"index": idx,
	})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if s.node.State() != raft.Leader {
		s.RedirectToLeader(w, r)
		return
	}

	key := r.PathValue("key")
	if key == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing key"})
		return
	}

	cmd := kvstore.Command{Op: "DELETE", Key: key}
	data, err := kvstore.EncodeCommand(cmd)
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "encode failed"})
		return
	}

	idx, _, ok := s.node.Submit(data)
	if !ok {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "not leader",
		})
		return
	}

	if !s.node.WaitForIndex(idx, 3*time.Second) {
		s.writeJSON(w, http.StatusRequestTimeout, map[string]string{
			"error": "apply timeout",
		})
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"key":   key,
		"index": idx,
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	state := "follower"
	switch s.node.State() {
	case raft.Leader:
		state = "leader"
	case raft.Candidate:
		state = "candidate"
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"state":  state,
		"term":   s.node.CurrentTerm(),
		"leader": s.node.LeaderID(),
	})
}

func (s *Server) handleRegisterSession(w http.ResponseWriter, r *http.Request) {
	clientID := r.Header.Get("X-Client-ID")
	if clientID == "" {
		clientID = generateUUID()
	}
	s.kv.RegisterSession(clientID)
	s.writeJSON(w, http.StatusOK, map[string]string{
		"client_id": clientID,
	})
}

func generateUUID() string {
	b := make([]byte, 16)
	for i := range b {
		b[i] = byte(time.Now().UnixNano()>>(i*4)) ^ byte(i*37)
	}
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		s.logger.Error("write JSON failed", "error", err)
	}
}
