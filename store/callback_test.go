package store

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestCallbacksSerialFIFO(t *testing.T) {
	events := make(chan string, 8)
	started := make(chan struct{})
	release := make(chan struct{})
	var active, maxActive atomic.Int32
	var first sync.Once

	s := mustStore(t, Options{
		MaxBytes: 1024,
		Policy:   PolicyLRU,
		OnEvicted: func(key string, _ Value) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			events <- key
			first.Do(func() {
				close(started)
				<-release
			})
			active.Add(-1)
		},
	})
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(k, newVal(1), 0); err != nil {
			t.Fatal(err)
		}
	}
	s.Delete("a")
	waitSignal(t, started, "first callback to start")
	s.Delete("b")
	s.Delete("c")

	// While the first callback is blocked, serial delivery must hold back b/c.
	select {
	case k := <-events:
		if k != "a" {
			t.Fatalf("first event = %q, want a", k)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event a")
	}
	select {
	case k := <-events:
		t.Fatalf("second callback %q ran while first still blocked (not serial)", k)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	got := []string{<-events, <-events}
	if got[0] != "b" || got[1] != "c" {
		// events channel already carried a; ordering after block must be FIFO.
		t.Fatalf("remaining callback order = %v, want [b c]", got)
	}
	if m := maxActive.Load(); m != 1 {
		t.Fatalf("max concurrent callbacks = %d, want 1", m)
	}
}

func TestCallbackReentrantOps(t *testing.T) {
	var s Store
	done := make(chan struct{})
	once := sync.Once{}
	s = mustStore(t, Options{
		MaxBytes: 1024,
		Policy:   PolicyLRU,
		OnEvicted: func(key string, _ Value) {
			if key != "a" {
				return
			}
			_, _ = s.Get("missing")
			if err := s.Set("b", newVal(1), 0); err != nil {
				t.Errorf("reentrant Set(b): %v", err)
			}
			s.Delete("b")
			if err := s.Set("c", newVal(1), 0); err != nil {
				t.Errorf("reentrant Set(c): %v", err)
			}
			s.Clear()
			once.Do(func() { close(done) })
		},
	})
	if err := s.Set("a", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	if !s.Delete("a") {
		t.Fatal("Delete(a) = false, want true")
	}
	waitSignal(t, done, "reentrant callback")

	closeDone := make(chan struct{})
	go func() {
		s.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close deadlocked after reentrant callbacks")
	}
}

func TestCallbackCallsClose(t *testing.T) {
	var s Store
	done := make(chan struct{})
	s = mustStore(t, Options{
		MaxBytes: 1024,
		Policy:   PolicyLRU2,
		OnEvicted: func(key string, _ Value) {
			if key == "a" {
				s.Close()
				close(done)
			}
		},
	})
	if err := s.Set("a", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	s.Delete("a")
	waitSignal(t, done, "callback-initiated Close")

	if err := s.Set("x", newVal(1), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after callback Close = %v, want ErrClosed", err)
	}
	// External Close must not deadlock even while the callback may still be unwinding.
	closeDone := make(chan struct{})
	go func() {
		s.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("external Close deadlocked after callback-initiated Close")
	}
}

func TestCloseWaitsForQueuedCallbacks(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var delivered atomic.Int32
	var first sync.Once

	s := mustStore(t, Options{
		MaxBytes: 1024,
		Policy:   PolicyLRU,
		OnEvicted: func(key string, _ Value) {
			first.Do(func() {
				close(started)
				<-release
			})
			delivered.Add(1)
		},
	})
	if err := s.Set("a", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("b", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	s.Delete("a")
	s.Delete("b")
	waitSignal(t, started, "first callback")

	closeDone := make(chan struct{})
	go func() {
		s.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned before queued callbacks drained")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after callbacks were released")
	}
	if got := delivered.Load(); got != 2 {
		t.Fatalf("delivered callbacks = %d, want 2", got)
	}
}

func TestCallbackPanicRecovered(t *testing.T) {
	events := make(chan string, 4)
	s := mustStore(t, Options{
		MaxBytes: 1024,
		Policy:   PolicyLRU2,
		OnEvicted: func(key string, _ Value) {
			if key == "boom" {
				panic("callback failure")
			}
			events <- key
		},
	})
	if err := s.Set("boom", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("ok", newVal(1), 0); err != nil {
		t.Fatal(err)
	}
	s.Delete("boom")
	s.Delete("ok")
	keys := waitKeys(t, events, 1)
	if keys[0] != "ok" {
		t.Fatalf("callback after panic = %q, want ok", keys[0])
	}
}
