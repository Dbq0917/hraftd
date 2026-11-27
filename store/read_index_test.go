package store

import (
	"bytes"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func Test_LinearizableReadFromFollower(t *testing.T) {
	leader := openTestStore(t, true, "leader")
	follower := openTestStore(t, false, "follower")

	waitForLeader(t, leader)
	if err := leader.Join("follower", follower.localAddr); err != nil {
		t.Fatalf("failed to join follower: %s", err)
	}
	waitForLeaderContact(t, follower)

	if err := leader.Set("key", "value"); err != nil {
		t.Fatalf("failed to set key: %s", err)
	}

	value, err := follower.Get("key")
	if err != nil {
		t.Fatalf("failed to read key from follower: %s", err)
	}
	if value != "value" {
		t.Fatalf("follower returned stale value: %q", value)
	}

	leaderIndex := leader.raft.LastIndex()
	followerIndex := follower.raft.LastIndex()
	for i := 0; i < 10; i++ {
		if _, err := follower.Get("key"); err != nil {
			t.Fatalf("failed to read key from follower: %s", err)
		}
	}
	if got := leader.raft.LastIndex(); got != leaderIndex {
		t.Fatalf("read appended a leader log entry: %d -> %d", leaderIndex, got)
	}
	if got := follower.raft.LastIndex(); got != followerIndex {
		t.Fatalf("read appended a follower log entry: %d -> %d", followerIndex, got)
	}

	localValue, err := follower.GetWithConsistency("key", ReadConsistencyNone)
	if err != nil {
		t.Fatalf("failed to read local key: %s", err)
	}
	if localValue != "value" {
		t.Fatalf("local read returned wrong value: %q", localValue)
	}
}

func Test_ReadConsistencyParsing(t *testing.T) {
	tests := map[string]ReadConsistency{
		"":             ReadConsistencyLinearizable,
		"default":      ReadConsistencyLinearizable,
		"none":         ReadConsistencyNone,
		"stale":        ReadConsistencyNone,
		"weak":         ReadConsistencyWeak,
		"linearizable": ReadConsistencyLinearizable,
		"strong":       ReadConsistencyLinearizable,
	}
	for input, want := range tests {
		got, err := ParseReadConsistency(input)
		if err != nil {
			t.Fatalf("failed to parse %q: %s", input, err)
		}
		if got != want {
			t.Fatalf("parse %q: got %q, want %q", input, got, want)
		}
	}

	if _, err := ParseReadConsistency("bogus"); err == nil {
		t.Fatal("expected an error for an unknown consistency level")
	}
}

func Test_SnapshotPreservesAppliedIndex(t *testing.T) {
	s := New(true)
	f := (*fsm)(s)
	f.applySet("key", "value")
	f.appliedIndex.Store(17)

	snapshot, err := f.Snapshot()
	if err != nil {
		t.Fatalf("failed to create snapshot: %s", err)
	}

	var buf bytes.Buffer
	sink := &bufferSnapshotSink{Buffer: &buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("failed to persist snapshot: %s", err)
	}

	restored := New(true)
	if err := (*fsm)(restored).Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))); err != nil {
		t.Fatalf("failed to restore snapshot: %s", err)
	}
	if got, _ := restored.GetLocal("key"); got != "value" {
		t.Fatalf("restored value is %q, want %q", got, "value")
	}
	if got := restored.appliedIndex.Load(); got != 17 {
		t.Fatalf("restored applied index is %d, want 17", got)
	}
}

type bufferSnapshotSink struct {
	*bytes.Buffer
}

func (s *bufferSnapshotSink) ID() string {
	return "test"
}

func (s *bufferSnapshotSink) Close() error {
	return nil
}

func (s *bufferSnapshotSink) Cancel() error {
	return nil
}

func openTestStore(t *testing.T, single bool, id string) *Store {
	t.Helper()

	s := New(true)
	s.RaftBind = freeTCPAddr(t)
	s.RaftDir = t.TempDir()
	if err := s.Open(single, id); err != nil {
		t.Fatalf("failed to open store %s: %s", id, err)
	}
	t.Cleanup(func() {
		if s.raft != nil {
			s.raft.Shutdown().Error()
		}
		os.RemoveAll(s.RaftDir)
	})
	return s
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to allocate port: %s", err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitForLeader(t *testing.T, s *Store) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for s.raft.State() != raft.Leader {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForLeaderContact(t *testing.T, s *Store) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for {
		leaderAddr, _ := s.raft.LeaderWithID()
		if leaderAddr != "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for follower to contact leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
