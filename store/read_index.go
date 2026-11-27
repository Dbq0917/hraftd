package store

import (
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/raft"
)

// ReadConsistency selects how much work a read performs before returning data.
type ReadConsistency string

const (
	// ReadConsistencyNone reads the local state machine without any freshness
	// check. It is the fastest option, but it may return stale data.
	ReadConsistencyNone ReadConsistency = "none"
	// ReadConsistencyWeak waits for the locally known commit index to be
	// applied, but does not contact the leader.
	ReadConsistencyWeak ReadConsistency = "weak"
	// ReadConsistencyLinearizable obtains a read index from the leader, waits
	// for the local FSM to reach it, then reads locally. It does not append a
	// Raft log entry.
	ReadConsistencyLinearizable ReadConsistency = "linearizable"
	// ReadConsistencyStrong is an alias for ReadConsistencyLinearizable. Strong
	// reads in some systems append a log entry; hraftd deliberately does not.
	ReadConsistencyStrong ReadConsistency = "strong"
	// ReadConsistencyDefault is the default read level.
	ReadConsistencyDefault = ReadConsistencyLinearizable
)

// ErrReadIndexTimeout is returned when a read cannot confirm or reach a
// sufficiently fresh index before its deadline.
var ErrReadIndexTimeout = errors.New("timed out waiting for a fresh read index")

const (
	readIndexRPCID          = "hraftd-read-index-v1"
	readIndexPollInterval   = 2 * time.Millisecond
	readIndexRetryInterval  = 10 * time.Millisecond
	readIndexAttemptTimeout = 2 * time.Second
)

// GetWithConsistency returns the value for key at the requested consistency
// level.
func (s *Store) GetWithConsistency(key string, consistency ReadConsistency) (string, error) {
	switch normalizeReadConsistency(consistency) {
	case ReadConsistencyNone:
		return s.GetLocal(key)
	case ReadConsistencyWeak:
		deadline := s.readDeadline()
		if s.raft != nil {
			if err := s.waitForApplied(s.raft.CommitIndex(), deadline); err != nil {
				return "", err
			}
		}
		return s.GetLocal(key)
	case ReadConsistencyLinearizable:
		deadline := s.readDeadline()
		target, err := s.readIndexUntil(deadline)
		if err != nil {
			return "", err
		}
		if err := s.waitForApplied(target, deadline); err != nil {
			return "", err
		}
		return s.GetLocal(key)
	default:
		return "", fmt.Errorf("unknown read consistency %q", consistency)
	}
}

// GetWithReadConsistency is an alias for GetWithConsistency.
func (s *Store) GetWithReadConsistency(key string, consistency ReadConsistency) (string, error) {
	return s.GetWithConsistency(key, consistency)
}

// ReadIndex returns a commit index that is safe to read at, confirming
// leadership with a quorum heartbeat when necessary.
func (s *Store) ReadIndex() (uint64, error) {
	return s.readIndexUntil(s.readDeadline())
}

func normalizeReadConsistency(consistency ReadConsistency) ReadConsistency {
	switch consistency {
	case "", "default", "auto":
		return ReadConsistencyDefault
	case "stale", "local":
		return ReadConsistencyNone
	case ReadConsistencyStrong:
		return ReadConsistencyLinearizable
	default:
		return consistency
	}
}

// ParseReadConsistency validates a read consistency value.
func ParseReadConsistency(value string) (ReadConsistency, error) {
	consistency := normalizeReadConsistency(ReadConsistency(value))
	switch consistency {
	case ReadConsistencyNone, ReadConsistencyWeak, ReadConsistencyLinearizable:
		return consistency, nil
	default:
		return "", fmt.Errorf("unknown read consistency %q", value)
	}
}

func (s *Store) readDeadline() time.Time {
	timeout := s.ReadTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return time.Now().Add(timeout)
}

func (s *Store) readIndexUntil(deadline time.Time) (uint64, error) {
	var lastErr error

	for {
		if s.raft == nil {
			return 0, errors.New("store is not open")
		}

		if s.raft.State() == raft.Leader {
			index, err := s.localReadIndex()
			if err == nil {
				return index, nil
			}
			lastErr = err
		} else {
			leaderAddr, _ := s.raft.LeaderWithID()
			if leaderAddr == "" {
				lastErr = errors.New("no known leader")
			} else if string(leaderAddr) == s.localAddr {
				// A stale leader hint may point back to this node. Verify
				// locally rather than sending an RPC to ourselves.
				index, err := s.localReadIndex()
				if err == nil {
					return index, nil
				}
				lastErr = err
			} else {
				timeout := time.Until(deadline)
				if timeout <= 0 {
					timeout = time.Millisecond
				}
				if timeout > readIndexAttemptTimeout {
					timeout = readIndexAttemptTimeout
				}
				index, err := s.remoteReadIndex(leaderAddr, timeout)
				if err == nil {
					return index, nil
				}
				lastErr = err
			}
		}

		if time.Now().After(deadline) {
			if lastErr == nil {
				lastErr = errors.New("no leader available")
			}
			return 0, fmt.Errorf("%w: %v", ErrReadIndexTimeout, lastErr)
		}
		time.Sleep(readIndexRetryInterval)
	}
}

func (s *Store) localReadIndex() (uint64, error) {
	if s.raft == nil {
		return 0, errors.New("store is not open")
	}
	if s.raft.State() != raft.Leader {
		return 0, raft.ErrNotLeader
	}
	if err := s.raft.VerifyLeader().Error(); err != nil {
		return 0, err
	}
	return s.raft.CommitIndex(), nil
}

func (s *Store) remoteReadIndex(addr raft.ServerAddress, timeout time.Duration) (uint64, error) {
	if s.transport == nil {
		return 0, errors.New("raft transport is not available")
	}

	type result struct {
		index uint64
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		req := &raft.AppendEntriesRequest{
			RPCHeader: raft.RPCHeader{ID: []byte(readIndexRPCID)},
		}
		var resp raft.AppendEntriesResponse
		if err := s.transport.AppendEntries("", addr, req, &resp); err != nil {
			resultCh <- result{err: err}
			return
		}
		if !resp.Success {
			resultCh <- result{err: errors.New("leader rejected read-index request")}
			return
		}
		resultCh <- result{index: resp.LastLog}
	}()

	select {
	case res := <-resultCh:
		return res.index, res.err
	case <-time.After(timeout):
		return 0, errors.New("read-index request timed out")
	}
}

func (s *Store) waitForApplied(target uint64, deadline time.Time) error {
	if target == 0 {
		return nil
	}

	for {
		if s.raft != nil && s.raft.AppliedIndex() >= target {
			commandIndex, err := s.lastCommandAtOrBefore(target)
			if err != nil {
				return err
			}
			if s.appliedIndex.Load() >= commandIndex {
				return nil
			}
		}

		if time.Now().After(deadline) {
			var applied uint64
			if s.raft != nil {
				applied = s.raft.AppliedIndex()
			}
			return fmt.Errorf("%w: target index %d, applied index %d",
				ErrReadIndexTimeout, target, applied)
		}
		time.Sleep(readIndexPollInterval)
	}
}

// lastCommandAtOrBefore maps a commit index to the newest command index at or
// below it. Raft indexes also contain no-op and configuration entries, which
// are never passed to the FSM, so waiting for the raw index would hang.
func (s *Store) lastCommandAtOrBefore(target uint64) (uint64, error) {
	if s.logStore == nil {
		return target, nil
	}

	snapshotIndex := s.snapshotIndex.Load()
	for index := target; index > 0; index-- {
		if index <= snapshotIndex {
			return snapshotIndex, nil
		}

		var entry raft.Log
		if err := s.logStore.GetLog(index, &entry); err != nil {
			if err == raft.ErrLogNotFound {
				return snapshotIndex, nil
			}
			return 0, err
		}
		if entry.Type == raft.LogCommand {
			return index, nil
		}
	}
	return 0, nil
}

// readIndexTransport intercepts the private read-index RPC before Raft sees
// it. All normal Raft traffic is passed through unchanged.
type readIndexTransport struct {
	raft.Transport
	local *Store
	raw   <-chan raft.RPC
	out   chan raft.RPC
}

func newReadIndexTransport(transport raft.Transport, local *Store) *readIndexTransport {
	t := &readIndexTransport{
		Transport: transport,
		local:     local,
		raw:       transport.Consumer(),
		out:       make(chan raft.RPC),
	}
	go t.consume()
	return t
}

func (t *readIndexTransport) Consumer() <-chan raft.RPC {
	return t.out
}

func (t *readIndexTransport) consume() {
	for rpc := range t.raw {
		req, ok := rpc.Command.(*raft.AppendEntriesRequest)
		if ok && string(req.RPCHeader.ID) == readIndexRPCID {
			go t.handleReadIndex(rpc)
			continue
		}
		t.out <- rpc
	}
}

func (t *readIndexTransport) handleReadIndex(rpc raft.RPC) {
	index, err := t.local.localReadIndex()
	rpc.Respond(&raft.AppendEntriesResponse{
		Success: err == nil,
		LastLog: index,
	}, err)
}

func (t *readIndexTransport) RequestPreVote(id raft.ServerID, target raft.ServerAddress,
	args *raft.RequestPreVoteRequest, resp *raft.RequestPreVoteResponse) error {
	prevoter, ok := t.Transport.(raft.WithPreVote)
	if !ok {
		return raft.ErrUnsupportedProtocol
	}
	return prevoter.RequestPreVote(id, target, args, resp)
}

func (t *readIndexTransport) Close() error {
	closer, ok := t.Transport.(raft.WithClose)
	if !ok {
		return nil
	}
	return closer.Close()
}
