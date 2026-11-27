package store

import (
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// Test_StoreOpen tests that the store can be opened.
func Test_StoreOpen(t *testing.T) {
	s := New(false)
	tmpDir, _ := os.MkdirTemp("", "store_test")
	defer os.RemoveAll(tmpDir)

	if s == nil {
		t.Fatalf("failed to create store")
	}

	s.RaftBind = "127.0.0.1:0"
	s.RaftDir = tmpDir

	if err := s.Open(false, "node0"); err != nil {
		t.Fatalf("failed to open store: %s", err)
	}
}

// Test_StoreOpenSingleNode tests that a command can be applied to the log
func Test_StoreOpenSingleNode(t *testing.T) {
	s := New(false)
	tmpDir, _ := os.MkdirTemp("", "store_test")
	defer os.RemoveAll(tmpDir)

	if s == nil {
		t.Fatalf("failed to create store")
	}

	s.RaftBind = "127.0.0.1:0"
	s.RaftDir = tmpDir

	if err := s.Open(true, "node0"); err != nil {
		t.Fatalf("failed to open store: %s", err)
	}

	// Simple way to ensure there is a leader.
	time.Sleep(3 * time.Second)

	if err := s.Set("foo", "bar"); err != nil {
		t.Fatalf("failed to set key: %s", err.Error())
	}

	// Wait for committed log entry to be applied.
	time.Sleep(500 * time.Millisecond)
	value, err := s.Get("foo")
	if err != nil {
		t.Fatalf("failed to get key: %s", err.Error())
	}
	if value != "bar" {
		t.Fatalf("key has wrong value: %s", value)
	}

	if err := s.Delete("foo"); err != nil {
		t.Fatalf("failed to delete key: %s", err.Error())
	}

	// Wait for committed log entry to be applied.
	time.Sleep(500 * time.Millisecond)
	value, err = s.Get("foo")
	if err != nil {
		t.Fatalf("failed to get key: %s", err.Error())
	}
	if value != "" {
		t.Fatalf("key has wrong value: %s", value)
	}
}

// Test_StoreInMemOpenSingleNode tests that a command can be applied to the log
// stored in RAM.
func Test_StoreInMemOpenSingleNode(t *testing.T) {
	s := New(true)
	tmpDir, _ := os.MkdirTemp("", "store_test")
	defer os.RemoveAll(tmpDir)

	if s == nil {
		t.Fatalf("failed to create store")
	}

	s.RaftBind = "127.0.0.1:0"
	s.RaftDir = tmpDir

	if err := s.Open(true, "node0"); err != nil {
		t.Fatalf("failed to open store: %s", err)
	}

	// Simple way to ensure there is a leader.
	time.Sleep(3 * time.Second)

	if err := s.Set("foo", "bar"); err != nil {
		t.Fatalf("failed to set key: %s", err.Error())
	}

	// Wait for committed log entry to be applied.
	time.Sleep(500 * time.Millisecond)
	value, err := s.Get("foo")
	if err != nil {
		t.Fatalf("failed to get key: %s", err.Error())
	}
	if value != "bar" {
		t.Fatalf("key has wrong value: %s", value)
	}

	if err := s.Delete("foo"); err != nil {
		t.Fatalf("failed to delete key: %s", err.Error())
	}

	// Wait for committed log entry to be applied.
	time.Sleep(500 * time.Millisecond)
	value, err = s.Get("foo")
	if err != nil {
		t.Fatalf("failed to get key: %s", err.Error())
	}
	if value != "" {
		t.Fatalf("key has wrong value: %s", value)
	}
}

func Test_StoreStatus(t *testing.T) {
	s := New(false)
	tmpDir, _ := os.MkdirTemp("", "store_test")
	defer os.RemoveAll(tmpDir)

	if s == nil {
		t.Fatalf("failed to create store")
	}

	s.RaftBind = "127.0.0.1:0"
	s.RaftDir = tmpDir

	if err := s.Open(true, "node0"); err != nil {
		t.Fatalf("failed to open store: %s", err)
	}

	// assuming 3 seconds enough for raft to initialized
	time.Sleep(3 * time.Second)

	status, err := s.Status()
	if err != nil {
		t.Errorf("failed to get store status: %s", err)
	}

	if status.Me.ID != "node0" {
		t.Errorf("status `me.id` has invalid value")
	}
	if status.Me.Address != s.RaftBind {
		t.Errorf("status `me.address` has invalid value")
	}

	for _, follower := range status.Followers {
		if (follower.ID == status.Leader.ID) || (follower.Address == status.Leader.Address) {
			t.Fatalf("a node cannot be leader and follow at the same time")
		}
	}

	isMeInFollowersOrLeader := false
	for _, node := range append(status.Followers, status.Leader) {
		if node.ID == status.Me.ID && node.Address == status.Me.Address {
			isMeInFollowersOrLeader = true
			break
		}
	}
	if !isMeInFollowersOrLeader {
		t.Errorf("me must be exist exclusively as a leader or as a follower")
	}
}

// Test_RestoreDoesNotBlockAccessDuringDecode verifies that a slow snapshot
// decode does not hold the lock needed by reads or by new commands.
func Test_RestoreDoesNotBlockAccessDuringDecode(t *testing.T) {
	s := New(true)
	f := (*fsm)(s)
	f.applySet("before", "old")

	rc := &gatedReadCloser{
		data:    []byte(`{"restored":"value"}`),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	restoreDone := make(chan error, 1)
	go func() {
		restoreDone <- f.Restore(rc)
	}()

	select {
	case <-rc.started:
	case <-time.After(time.Second):
		close(rc.release)
		t.Fatal("restore did not start decoding")
	}

	accessDone := make(chan struct{})
	go func() {
		defer close(accessDone)
		s.Get("before")
		f.applySet("during", "value")
	}()

	select {
	case <-accessDone:
	case <-time.After(time.Second):
		close(rc.release)
		t.Fatal("read or write blocked while restore was decoding")
	}

	close(rc.release)
	if err := <-restoreDone; err != nil {
		t.Fatalf("failed to restore store: %s", err)
	}

	if value, _ := s.Get("restored"); value != "value" {
		t.Fatalf("restored key has wrong value: %q", value)
	}
	if value, _ := s.Get("before"); value != "" {
		t.Fatalf("pre-restore key was not replaced: %q", value)
	}
}

// Test_RestoreConcurrentAccess exercises table replacement against concurrent
// reads and applies, making races visible to the race detector.
func Test_RestoreConcurrentAccess(t *testing.T) {
	s := New(true)
	f := (*fsm)(s)
	f.applySet("key", "initial")

	var wg sync.WaitGroup
	stop := make(chan struct{})
	start := make(chan struct{})

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for {
			select {
			case <-stop:
				return
			default:
				s.Get("key")
			}
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for {
			select {
			case <-stop:
				return
			default:
				f.applySet("key", "updated")
			}
		}
	}()

	close(start)
	for i := 0; i < 200; i++ {
		if err := f.Restore(io.NopCloser(strings.NewReader(`{"key":"restored"}`))); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("failed to restore store: %s", err)
		}
	}
	close(stop)
	wg.Wait()
}

type gatedReadCloser struct {
	data    []byte
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *gatedReadCloser) Read(p []byte) (int, error) {
	r.once.Do(func() {
		close(r.started)
	})
	<-r.release
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func (r *gatedReadCloser) Close() error {
	return nil
}
