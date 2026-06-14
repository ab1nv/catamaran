package transport

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/abhinav/catamaran/internal/raft"
)

type HTTPPeer struct {
	addr       string
	httpClient *http.Client
}

func NewHTTPPeer(addr string) *HTTPPeer {
	return &HTTPPeer{
		addr: addr,
		httpClient: &http.Client{
			Timeout: 2 * time.Second,
		},
	}
}

func (p *HTTPPeer) RequestVote(ctx context.Context, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(*args); err != nil {
		return nil, err
	}

	resp, err := p.httpClient.Post(
		"http://"+p.addr+"/rpc/request_vote",
		"application/octet-stream",
		&buf,
	)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("request_vote failed: %s: %s", resp.Status, string(body))
	}

	var reply raft.RequestVoteReply
	if err := gob.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (p *HTTPPeer) AppendEntries(ctx context.Context, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(*args); err != nil {
		return nil, err
	}

	resp, err := p.httpClient.Post(
		"http://"+p.addr+"/rpc/append_entries",
		"application/octet-stream",
		&buf,
	)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("append_entries failed: %s: %s", resp.Status, string(body))
	}

	var reply raft.AppendEntriesReply
	if err := gob.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (p *HTTPPeer) InstallSnapshot(ctx context.Context, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(*args); err != nil {
		return nil, err
	}

	resp, err := p.httpClient.Post(
		"http://"+p.addr+"/rpc/install_snapshot",
		"application/octet-stream",
		&buf,
	)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("install_snapshot failed: %s", resp.Status)
	}

	var reply raft.InstallSnapshotReply
	if err := gob.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}
