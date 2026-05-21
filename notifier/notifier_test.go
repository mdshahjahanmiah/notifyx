package notifier

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func Test_InvalidURL(t *testing.T) {
	_, err := New(Config{
		URL: "://invalid-url",
	})
	if err == nil {
		t.Fatal("expected error for invalid URL")
	}
}

func Test_EmptyMessage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, err := New(Config{
		URL: server.URL,
	})
	if err != nil {
		t.Fatalf("failed to create notifier: %v", err)
	}

	err = n.Notify(Message{})
	if err == nil {
		t.Fatal("expected error for empty message")
	}

	n.Shutdown(context.Background())
}

// Notify after Shutdown returns ErrShutdown
func Test_NotifyAfterShutdown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{URL: server.URL})
	n.Shutdown(context.Background())

	err := n.Notify(Message{Body: []byte("late")})
	if !errors.Is(err, ErrShutdown) {
		t.Fatalf("expected ErrShutdown, got %v", err)
	}
}

// Shutdown is idempotent — calling twice must not panic
func Test_ShutdownIdempotent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{URL: server.URL})
	n.Shutdown(context.Background())

	// Must not panic or deadlock
	done := make(chan struct{})
	go func() {
		n.Shutdown(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("second Shutdown blocked")
	}
}

// Shutdown respects context timeout
func Test_ShutdownTimeout(t *testing.T) {
	block := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block // hang forever
	}))
	defer server.Close()
	defer close(block)

	n, _ := New(Config{
		URL:            server.URL,
		Workers:        1,
		QueueSize:      1,
		RequestTimeout: 10 * time.Second, // long per-request timeout
	})

	_ = n.Notify(Message{Body: []byte("stuck")})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := n.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

// Results channel is closed after Shutdown — range over it must terminate
func Test_ResultsClosedAfterShutdown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{URL: server.URL, Workers: 1, QueueSize: 5})

	for i := 0; i < 3; i++ {
		_ = n.Notify(Message{Body: []byte("msg")})
	}

	done := make(chan struct{})
	var count int
	go func() {
		for range n.Results() {
			count++
		}
		close(done)
	}()

	n.Shutdown(context.Background())

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Results channel never closed")
	}

	if count != 3 {
		t.Fatalf("expected 3 results, got %d", count)
	}
}

// NotifyContext respects cancellation
func Test_NotifyContextCancelled(t *testing.T) {
	var once sync.Once
	workerBlocked := make(chan struct{})
	block := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(workerBlocked) }) // safe: only closes once
		<-block
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{
		URL:       server.URL,
		Workers:   1,
		QueueSize: 1,
	})

	_ = n.Notify(Message{Body: []byte("fill-worker")})
	<-workerBlocked
	_ = n.Notify(Message{Body: []byte("fill-queue")})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := n.NotifyContext(ctx, Message{Body: []byte("blocked")})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	close(block)
	n.Shutdown(context.Background())
}

// Correct sentinel errors — use errors.Is not string matching
func Test_SentinelErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{URL: server.URL, Workers: 1, QueueSize: 1})

	if !errors.Is(n.Notify(Message{}), ErrEmptyBody) {
		t.Fatal("expected ErrEmptyBody")
	}

	n.Shutdown(context.Background())

	if !errors.Is(n.Notify(Message{Body: []byte("x")}), ErrShutdown) {
		t.Fatal("expected ErrShutdown")
	}
}

// High concurrency — many goroutines notifying simultaneously
func Test_ConcurrentNotify(t *testing.T) {
	var received atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	n, _ := New(Config{
		URL:       server.URL,
		Workers:   5,
		QueueSize: 200,
	})

	// Drain results concurrently — required by the package contract
	go func() {
		for range n.Results() {
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = n.Notify(Message{Body: []byte("concurrent")})
		}()
	}
	wg.Wait()

	n.Shutdown(context.Background())

	// Not all 100 guaranteed (queue may fill), but none should be lost silently
	if received.Load() == 0 {
		t.Fatal("expected some messages to be delivered")
	}
}
