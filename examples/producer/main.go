// Example producer: enqueues a mixed batch of demo tasks and exits.
//
//	docker compose up -d valkey
//	go run ./examples/producer
//
// Run ./examples/worker to process them and `go run ./cmd/taskq dashboard`
// to watch.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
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

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	client, err := taskq.NewClient(backend())
	if err != nil {
		logger.Error("setup failed", "error", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		logger.Error("backend unreachable — did you run `docker compose up -d valkey`?", "error", err)
		os.Exit(1)
	}

	enqueue := func(task *taskq.Task, opts ...taskq.Option) {
		info, err := client.Enqueue(ctx, task, opts...)
		if err != nil {
			logger.Error("enqueue failed", "type", task.Type, "error", err)
			os.Exit(1)
		}
		logger.Info("enqueued", "id", info.ID[:8], "type", info.Type, "queue", info.Queue, "state", info.State)
	}

	mustJSON := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		return b
	}

	// Transactional emails on the high-priority queue.
	for i := 1; i <= 6; i++ {
		enqueue(taskq.NewTask("email.send", mustJSON(map[string]string{
			"to":      fmt.Sprintf("user%d@example.com", i),
			"subject": "Welcome to taskq",
		})), taskq.Queue("critical"))
	}

	// Reports on the default queue, one delayed by 10 seconds.
	enqueue(taskq.NewTask("pdf.generate", mustJSON(map[string]any{"report": "monthly-revenue", "pages": 12})))
	enqueue(taskq.NewTask("pdf.generate", mustJSON(map[string]any{"report": "quarterly-summary", "pages": 48})),
		taskq.ProcessIn(10*time.Second))

	// Bulk work on the low-priority queue; flaky to demonstrate retries.
	for i := 1; i <= 4; i++ {
		enqueue(taskq.NewTask("image.resize", mustJSON(map[string]any{
			"file": fmt.Sprintf("photo-%03d.jpg", i),
		})), taskq.Queue("low"))
	}

	// One doomed task to demonstrate the dead-letter queue in the dashboard.
	enqueue(taskq.NewTask("image.resize", mustJSON(map[string]any{
		"file": "corrupt.tiff", "doomed": true,
	})), taskq.Queue("low"), taskq.MaxRetry(2))

	logger.Info("done — start ./examples/worker to process, `taskq dashboard` to watch")
}
