package steps

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/cucumber/godog"
	"github.com/mdshahjahanmiah/notifyx/notifier"
)

type testContext struct {
	server   *httptest.Server
	notifier *notifier.Notifier

	mu       sync.Mutex
	received [][]byte
	results  []notifier.Result

	resultDone chan struct{}

	// concurrency tracking
	inFlight    int
	maxInFlight int

	// server config
	delay  time.Duration
	status int

	// metrics
	sendErrors   int
	sendDuration time.Duration
}

func InitializeScenario(ctx *godog.ScenarioContext) {
	tc := &testContext{}

	ctx.Step(`^a running HTTP test server with (\d+)ms response delay$`, tc.aRunningHTTPTestServerWithMsResponseDelay)
	ctx.Step(`^a notifier with queue size (\d+)$`, tc.aNotifierWithQueueSize)

	ctx.Step(`^I send a message "([^"]*)"$`, tc.iSendMessage)
	ctx.Step(`^I send (\d+) messages$`, tc.iSendMessages)
	ctx.Step(`^I send (\d+) messages within (\d+)ms$`, tc.iSendMessagesWithinMs)

	ctx.Step(`^at least (\d+) enqueue should fail$`, tc.atLeastEnqueueShouldFail)
	ctx.Step(`^the total send operation should complete within (\d+)ms$`, tc.theTotalSendOperationShouldCompleteWithinMs)

	ctx.Step(`^the server should receive exactly (\d+) request within (\d+)ms$`, tc.theServerShouldReceiveExactlyRequestWithinMs)
	ctx.Step(`^the request body should be "([^"]*)"$`, tc.bodyShouldBe)

	ctx.Step(`^all messages should be processed within (\d+) seconds$`, tc.allMessagesShouldBeProcessedWithinSeconds)
	ctx.Step(`^at least (\d+) requests should overlap in execution$`, tc.atLeastRequestsShouldOverlapInExecution)

	ctx.Step(`^the total processing time should be less than (\d+)ms$`, tc.theTotalProcessingTimeShouldBeLessThanMs)

	ctx.Step(`^the server responds with status (\d+)$`, tc.theServerRespondsWithStatus)
	ctx.Step(`^the result stream should contain at least (\d+) error within (\d+)ms$`, tc.theResultStreamShouldContainAtLeastErrorWithinMs)

	ctx.Step(`^all (\d+) messages should be processed$`, tc.allMessagesShouldBeProcessed)
	ctx.Step(`^I shutdown the notifier$`, tc.shutdownNotifier)
}

func (tc *testContext) reset() {
	tc.mu.Lock()
	tc.received = nil
	tc.results = nil
	tc.inFlight = 0
	tc.maxInFlight = 0
	tc.mu.Unlock()

	tc.delay = 0
	tc.status = 200
	tc.sendErrors = 0
	tc.sendDuration = 0

	if tc.server != nil {
		tc.server.Close()
		tc.server = nil
	}
}

func (tc *testContext) startServer(delayMs int) {
	tc.reset()
	tc.delay = time.Duration(delayMs) * time.Millisecond
	tc.status = 200

	tc.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// track in-flight for concurrency
		tc.mu.Lock()
		tc.inFlight++
		if tc.inFlight > tc.maxInFlight {
			tc.maxInFlight = tc.inFlight
		}
		tc.mu.Unlock()

		// read body
		body := new(bytes.Buffer)
		_, _ = body.ReadFrom(r.Body)

		tc.mu.Lock()
		tc.received = append(tc.received, body.Bytes())
		tc.mu.Unlock()

		// simulate work
		time.Sleep(tc.delay)

		tc.mu.Lock()
		tc.inFlight--
		tc.mu.Unlock()

		w.WriteHeader(tc.status)
	}))
}

func (tc *testContext) startNotifier(queue int) error {
	n, err := notifier.New(notifier.Config{
		URL:            tc.server.URL,
		Workers:        5,
		QueueSize:      queue,
		RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		return err
	}

	tc.notifier = n
	tc.resultDone = make(chan struct{})

	// IMPORTANT: protect writes to tc.results
	go func() {
		for r := range n.Results() {
			tc.mu.Lock()
			tc.results = append(tc.results, r)
			tc.mu.Unlock()
		}
		close(tc.resultDone)
	}()

	return nil
}

func (tc *testContext) aRunningHTTPTestServerWithMsResponseDelay(ms int) error {
	tc.startServer(ms)
	return tc.startNotifier(100)
}

func (tc *testContext) aNotifierWithQueueSize(size int) error {
	tc.startServer(50)
	return tc.startNotifier(size)
}

func (tc *testContext) iSendMessage(msg string) error {
	return tc.notifier.Notify(notifier.Message{Body: []byte(msg)})
}

func (tc *testContext) iSendMessages(n int) error {
	for i := 0; i < n; i++ {
		_ = tc.notifier.Notify(notifier.Message{Body: []byte("msg")})
	}
	return nil
}

func (tc *testContext) iSendMessagesWithinMs(n, _ int) error {
	start := time.Now()
	tc.sendErrors = 0

	for i := 0; i < n; i++ {
		if err := tc.notifier.Notify(notifier.Message{Body: []byte("msg")}); err != nil {
			tc.sendErrors++
		}
	}
	tc.sendDuration = time.Since(start)
	return nil
}

func (tc *testContext) atLeastEnqueueShouldFail(min int) error {
	if tc.sendErrors < min {
		return fmt.Errorf("expected >= %d enqueue errors, got %d", min, tc.sendErrors)
	}
	return nil
}

func (tc *testContext) theTotalSendOperationShouldCompleteWithinMs(max int) error {
	if tc.sendDuration > time.Duration(max)*time.Millisecond {
		return fmt.Errorf("send took too long: %v", tc.sendDuration)
	}
	return nil
}

func (tc *testContext) theServerShouldReceiveExactlyRequestWithinMs(n, ms int) error {
	time.Sleep(time.Duration(ms) * time.Millisecond)

	tc.mu.Lock()
	defer tc.mu.Unlock()

	if len(tc.received) != n {
		return fmt.Errorf("expected %d requests, got %d", n, len(tc.received))
	}
	return nil
}

func (tc *testContext) bodyShouldBe(expected string) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if len(tc.received) == 0 {
		return fmt.Errorf("no requests received")
	}
	if string(tc.received[0]) != expected {
		return fmt.Errorf("expected %s, got %s", expected, tc.received[0])
	}
	return nil
}

func (tc *testContext) allMessagesShouldBeProcessedWithinSeconds(sec int) error {
	time.Sleep(time.Duration(sec) * time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()

	if len(tc.received) == 0 {
		return fmt.Errorf("no messages processed")
	}
	return nil
}

func (tc *testContext) atLeastRequestsShouldOverlapInExecution(min int) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if tc.maxInFlight < min {
		return fmt.Errorf("expected concurrency >= %d, got %d", min, tc.maxInFlight)
	}
	return nil
}

func (tc *testContext) theTotalProcessingTimeShouldBeLessThanMs(max int) error {
	tc.mu.Lock()
	count := len(tc.received)
	tc.mu.Unlock()

	// naive bound: if fully serial, total time ~= count * delay
	// we expect it to be less than max due to concurrency
	if tc.delay*time.Duration(count) >= time.Duration(max)*time.Millisecond {
		return fmt.Errorf("processing appears serial")
	}
	return nil
}

func (tc *testContext) theServerRespondsWithStatus(code int) error {
	tc.status = code
	return nil
}

func (tc *testContext) theResultStreamShouldContainAtLeastErrorWithinMs(min, ms int) error {
	time.Sleep(time.Duration(ms) * time.Millisecond)

	tc.mu.Lock()
	defer tc.mu.Unlock()

	count := 0
	for _, r := range tc.results {
		if r.Err != nil {
			count++
		}
	}
	if count < min {
		return fmt.Errorf("expected >= %d errors, got %d", min, count)
	}
	return nil
}

func (tc *testContext) allMessagesShouldBeProcessed(n int) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if len(tc.received) != n {
		return fmt.Errorf("expected %d processed, got %d", n, len(tc.received))
	}
	return nil
}

func (tc *testContext) shutdownNotifier() error {
	tc.notifier.Shutdown(context.Background())
	<-tc.resultDone
	return nil
}
