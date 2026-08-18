// Example worker: registers three demo task types and processes them until
// SIGINT/SIGTERM.
//
//	docker compose up -d valkey
//	go run ./examples/worker
//
// Then enqueue work with `go run ./examples/producer` and watch it live
// with `go run ./cmd/taskq dashboard`.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	taskq "github.com/taskq-go/taskq"
)

func backend() taskq.RedisConfig {
	url := os.Getenv("VALKEY_URL")
	if url == "" {
		url = os.Getenv("REDIS_URL")
	}
	if url == "" {
		url = "redis://127.0.0.1:6379"
	}
	return taskq.RedisConfig{URL: url}
}

type emailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

type pdfPayload struct {
	Report string `json:"report"`
	Pages  int    `json:"pages"`
}

type resizePayload struct {
	File   string `json:"file"`
	Doomed bool   `json:"doomed"` // demo: always fails -> ends up in the dead-letter queue
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	srv, err := taskq.NewServer(backend(), taskq.ServerConfig{
		Concurrency: 5,
		Queues: map[string]int{
			"critical": 6,
			"default":  3,
			"low":      1,
		},
		ShutdownTimeout: 20 * time.Second,
		Logger:          logger,
	})
	if err != nil {
		logger.Error("setup failed", "error", err)
		os.Exit(1)
	}

	srv.HandleFunc("email.send", func(ctx context.Context, t *taskq.ActiveTask) error {
		var p emailPayload
		if err := json.Unmarshal(t.Payload, &p); err != nil {
			// Malformed payloads never get better: skip retries.
			return fmt.Errorf("%w: bad payload: %v", taskq.SkipRetry, err)
		}
		select { // simulate SMTP round trip, but respect the task context
		case <-time.After(time.Duration(50+rand.IntN(200)) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		logger.Info("email sent", "to", p.To, "subject", p.Subject)
		return nil
	})

	srv.HandleFunc("pdf.generate", func(ctx context.Context, t *taskq.ActiveTask) error {
		var p pdfPayload
		if err := json.Unmarshal(t.Payload, &p); err != nil {
			return fmt.Errorf("%w: bad payload: %v", taskq.SkipRetry, err)
		}
		select { // pretend rendering takes a while
		case <-time.After(time.Duration(300+rand.IntN(700)) * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		logger.Info("pdf generated", "report", p.Report, "pages", p.Pages)
		return nil
	})

	srv.HandleFunc("image.resize", func(ctx context.Context, t *taskq.ActiveTask) error {
		var p resizePayload
		if err := json.Unmarshal(t.Payload, &p); err != nil {
			return fmt.Errorf("%w: bad payload: %v", taskq.SkipRetry, err)
		}
		if p.Doomed {
			return fmt.Errorf("resize of %s failed: unsupported color profile", p.File)
		}
		// Flaky on the first attempt to demonstrate retries with backoff.
		if t.Retried == 0 && rand.IntN(2) == 0 {
			return fmt.Errorf("resize of %s failed: transient I/O error", p.File)
		}
		logger.Info("image resized", "file", p.File, "attempt", t.Retried+1)
		return nil
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := srv.Run(ctx); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
