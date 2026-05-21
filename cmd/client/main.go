package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mdshahjahanmiah/notifyx/notifier"
)

func main() {
	url := flag.String("url", "", "target URL (required)")
	interval := flag.Duration("interval", 5*time.Second, "notification interval")
	flag.Parse()

	if *url == "" {
		fmt.Fprintln(os.Stderr, "error: --url is required")
		os.Exit(1)
	}

	// create notifier
	n, err := notifier.New(notifier.Config{URL: *url, Workers: 5, QueueSize: 100, RequestTimeout: 5 * time.Second, UserAgent: "notifyx/1.0"})
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}

	// Consume results is mandatory
	resultsDone := make(chan struct{})
	go func() {
		for res := range n.Results() {
			if res.Err != nil {
				fmt.Fprintf(os.Stderr, "failed: %s (%v)\n", string(res.Message.Body), res.Err)
			}
		}
		close(resultsDone)
	}()

	// Signal handling
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Read stdin
	scanner := bufio.NewScanner(os.Stdin)

loop:
	for {
		select {
		case <-sigCh:
			fmt.Fprintln(os.Stderr, "\nshutting down...")
			break loop

		default:
			if !scanner.Scan() {
				break loop
			}

			line := scanner.Text()

			err := n.Notify(notifier.Message{
				Body: []byte(line),
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "drop:", err)
			}

			// pacing between messages
			time.Sleep(*interval)
		}
	}

	// Graceful shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := n.Shutdown(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "shutdown warning:", err)
	}

	<-resultsDone
	fmt.Fprintln(os.Stderr, "done")
}
