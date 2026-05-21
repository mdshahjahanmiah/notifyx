// Package notifier provides an asynchronous HTTP notification client.
//
// A Notifier delivers messages to a configured HTTP endpoint using POST requests.
// Messages are queued and processed concurrently by a fixed-size worker pool.
//
// Calls to Notify are non-blocking. If the internal queue is full, Notify returns
// ErrQueueFull and the message is not enqueued.
//
// Results reports the outcome of each processed message. Callers must consume
// the Results channel to avoid blocking workers.
//
// Shutdown stops accepting new messages, waits for queued messages to be
// processed, and then closes the Results channel.
package notifier

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const defaultContentType = "application/octet-stream"

// Errors returned by the Notifier.
var (
	// ErrQueueFull indicates that the message queue is full.
	ErrQueueFull = errors.New("notifier: queue full")

	// ErrShutdown indicates that the notifier has been shut down.
	ErrShutdown = errors.New("notifier: shut down")

	// ErrEmptyBody indicates that the message body is empty.
	ErrEmptyBody = errors.New("notifier: empty message body")
)

// Message represents a notification payload.
type Message struct {
	Body []byte
}

// Result reports the outcome of a processed message.
type Result struct {
	Message Message
	Err     error
}

// Config configures a Notifier.
type Config struct {
	// URL is the HTTP endpoint that receives POST requests.
	URL string

	// Workers is the number of concurrent senders.
	// If zero, a default of 5 is used.
	Workers int

	// QueueSize is the capacity of the internal message queue.
	// If zero, a default of 100 is used.
	QueueSize int

	// RequestTimeout is the per-request timeout.
	// If zero, a default of 5 seconds is used.
	RequestTimeout time.Duration

	// UserAgent, if non-empty, is sent as the HTTP User-Agent header.
	UserAgent string

	// ContentType specifies the request Content-Type.
	// If empty, "application/octet-stream" is used.
	ContentType string
}

// Notifier sends messages to an HTTP endpoint.
type Notifier struct {
	cfg     Config
	client  *http.Client
	queue   chan Message
	results chan Result

	done chan struct{} // closed on shutdown

	wg           sync.WaitGroup
	shutdownOnce sync.Once
}

// New returns a new Notifier configured with cfg.
//
// New validates the configuration and starts worker goroutines.
func New(cfg Config) (*Notifier, error) {
	if cfg.URL == "" {
		return nil, errors.New("notifier: url is required")
	}

	u, err := url.ParseRequestURI(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("notifier: invalid url: %w", err)
	}
	if u.Host == "" {
		return nil, errors.New("notifier: url must contain a host")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("notifier: unsupported scheme %q", u.Scheme)
	}

	if cfg.Workers <= 0 {
		cfg.Workers = 5
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 100
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}

	transport := &http.Transport{
		MaxIdleConns:        cfg.Workers,
		MaxIdleConnsPerHost: cfg.Workers,
		IdleConnTimeout:     90 * time.Second,
	}

	n := &Notifier{
		cfg:     cfg,
		client:  &http.Client{Transport: transport},
		queue:   make(chan Message, cfg.QueueSize),
		results: make(chan Result, cfg.QueueSize+cfg.Workers),
		done:    make(chan struct{}),
	}

	n.cfg.URL = u.String()

	for i := 0; i < cfg.Workers; i++ {
		n.wg.Add(1)
		go n.worker()
	}

	return n, nil
}

// Notify enqueues msg for asynchronous delivery.
//
// Notify is non-blocking. It returns:
//   - ErrEmptyBody if msg.Body is empty
//   - ErrShutdown if the notifier has been shut down
//   - ErrQueueFull if the queue is full
func (n *Notifier) Notify(msg Message) error {
	if len(msg.Body) == 0 {
		return ErrEmptyBody
	}

	select {
	case <-n.done:
		return ErrShutdown
	default:
	}

	select {
	case n.queue <- msg:
		return nil
	default:
		return ErrQueueFull
	}
}

// NotifyContext behaves like Notify but respects ctx cancellation.
//
// It blocks until the message is enqueued, ctx is done, or the notifier is shut down.
func (n *Notifier) NotifyContext(ctx context.Context, msg Message) error {
	if len(msg.Body) == 0 {
		return ErrEmptyBody
	}

	select {
	case <-n.done:
		return ErrShutdown
	default:
	}

	select {
	case n.queue <- msg:
		return nil
	case <-n.done:
		return ErrShutdown
	case <-ctx.Done():
		return fmt.Errorf("notifier: enqueue cancelled: %w", ctx.Err())
	}
}

// Results returns a channel that yields one Result per processed message.
//
// The channel is closed after Shutdown completes and all workers exit.
func (n *Notifier) Results() <-chan Result {
	return n.results
}

// Shutdown gracefully stops the notifier.
//
// Shutdown prevents new messages from being accepted, waits for all queued
// messages to be processed, and then closes the Results channel.
//
// If ctx expires before completion, Shutdown returns an error, but cleanup
// continues in the background.
func (n *Notifier) Shutdown(ctx context.Context) error {
	var err error

	n.shutdownOnce.Do(func() {
		close(n.done)
		close(n.queue)

		done := make(chan struct{})
		go func() {
			n.wg.Wait()
			close(n.results)
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			err = fmt.Errorf("notifier: shutdown timed out: %w", ctx.Err())
		}
	})

	return err
}

func (n *Notifier) worker() {
	defer n.wg.Done()

	for msg := range n.queue {
		n.results <- Result{
			Message: msg,
			Err:     n.send(msg),
		}
	}
}

func (n *Notifier) send(msg Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.cfg.URL, bytes.NewReader(msg.Body))
	if err != nil {
		return fmt.Errorf("notifier: build request: %w", err)
	}

	contentType := n.cfg.ContentType
	if contentType == "" {
		contentType = defaultContentType
	}
	req.Header.Set("Content-Type", contentType)

	if userAgent := n.cfg.UserAgent; userAgent != "" {
		req.Header.Set("User-Agent", userAgent)
	}
	req.ContentLength = int64(len(msg.Body))

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("notifier: http: %w", err)
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode >= 300 {
		return fmt.Errorf("notifier: server returned %s", resp.Status)
	}

	return nil
}
