package taskq_test

// End-to-end test over the public API against an in-process miniredis.
//
// For a run against a real Valkey/Redis instance, set TASKQ_TEST_URL, e.g.:
//
//	docker compose up -d valkey
//	TASKQ_TEST_URL=redis://127.0.0.1:6379/15 go test -run TestEndToEnd ./...

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	taskq "github.com/taskq-go/taskq"
)

func testBackend(t *testing.T) taskq.RedisConfig {
	t.Helper()
	if url := os.Getenv("TASKQ_TEST_URL"); url != "" {
		return taskq.RedisConfig{URL: url}
	}
	mr := miniredis.RunT(t)
	return taskq.RedisConfig{Addr: mr.Addr()}
}

func TestEndToEnd(t *testing.T) {
	cfg := testBackend(t)

	client, err := taskq.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var processed, delayedDone atomic.Int64
	failCount := new(atomic.Int64)

	srv, err := taskq.NewServer(cfg, taskq.ServerConfig{
		Concurrency:     4,
		Queues:          map[string]int{"critical": 6, "default": 3},
		PollInterval:    20 * time.Millisecond,
		ShutdownTimeout: 5 * time.Second,
		RetryDelayFunc:  func(int, error, *taskq.ActiveTask) time.Duration { return 30 * time.Millisecond },
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.HandleFunc("email.send", func(ctx context.Context, task *taskq.ActiveTask) error {
		processed.Add(1)
		return nil
	})
	srv.HandleFunc("email.delayed", func(ctx context.Context, task *taskq.ActiveTask) error {
		delayedDone.Add(1)
		return nil
	})
	srv.HandleFunc("always.fails", func(ctx context.Context, task *taskq.ActiveTask) error {
		failCount.Add(1)
		return errors.New("intentional failure")
	})
	srv.HandleFunc("fails.once", func(ctx context.Context, task *taskq.ActiveTask) error {
		if task.Retried == 0 {
			return errors.New("first attempt fails")
		}
		processed.Add(1)
		return nil
	})

	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(runCtx) }()

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		queue := "default"
		if i%2 == 0 {
			queue = "critical"
		}
		if _, err := client.Enqueue(ctx, taskq.NewTask("email.send", []byte(fmt.Sprintf(`{"n":%d}`, i))), taskq.Queue(queue)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("email.delayed", nil), taskq.ProcessIn(200*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("fails.once", nil)); err != nil {
		t.Fatal(err)
	}
	deadTask, err := client.Enqueue(ctx, taskq.NewTask("always.fails", []byte(`{"doomed":true}`)), taskq.MaxRetry(2))
	if err != nil {
		t.Fatal(err)
	}

	insp, err := taskq.NewInspector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer insp.Close()

	waitFor(t, 10*time.Second, func() (bool, string) {
		dead, err := insp.AllDeadTasks(ctx, 10)
		if err != nil {
			return false, err.Error()
		}
		return processed.Load() == 6 && delayedDone.Load() == 1 && len(dead) == 1,
			fmt.Sprintf("processed=%d delayed=%d dead=%d", processed.Load(), delayedDone.Load(), len(dead))
	})

	// The doomed task ran 1 + MaxRetry times and carries its last error.
	if got := failCount.Load(); got != 3 {
		t.Errorf("always.fails attempts = %d, want 3 (1 initial + 2 retries)", got)
	}
	dead, err := insp.AllDeadTasks(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if dead[0].ID != deadTask.ID || dead[0].State != taskq.StateDead || dead[0].LastError != "intentional failure" {
		t.Errorf("dead task = %+v", dead[0])
	}

	// Manual re-enqueue from the dead-letter queue (as the dashboard does).
	if err := insp.RetryDead(ctx, dead[0].Queue, dead[0].ID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() (bool, string) {
		d, err := insp.AllDeadTasks(ctx, 10)
		if err != nil {
			return false, err.Error()
		}
		// Fresh budget: 1 + 2 retries again -> back to dead with 6 attempts total.
		return failCount.Load() == 6 && len(d) == 1, fmt.Sprintf("attempts=%d dead=%d", failCount.Load(), len(d))
	})

	// Stats reflect the work done.
	queues, err := insp.Queues(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var totalProcessed int64
	for _, q := range queues {
		totalProcessed += q.Processed
	}
	if totalProcessed != 7 { // 5 email.send + 1 delayed + 1 fails.once
		t.Errorf("processed counter = %d, want 7", totalProcessed)
	}

	// Graceful shutdown.
	stop()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}

func TestEnqueueValidation(t *testing.T) {
	cfg := testBackend(t)
	client, err := taskq.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	if _, err := client.Enqueue(ctx, nil); err == nil {
		t.Error("Enqueue(nil) should fail")
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("", nil)); err == nil {
		t.Error("Enqueue with empty type should fail")
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("x", nil), taskq.MaxRetry(-1)); err == nil {
		t.Error("Enqueue with negative MaxRetry should fail")
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("x", nil), taskq.Queue("")); err == nil {
		t.Error("Enqueue with empty queue should fail")
	}

	info, err := client.Enqueue(ctx, taskq.NewTask("x", []byte("p"), taskq.Queue("mail")), taskq.ProcessIn(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if info.Queue != "mail" || info.State != taskq.StateScheduled || info.ID == "" {
		t.Errorf("info = %+v", info)
	}
}

// waitFor polls cond until it reports true or the deadline passes.
func waitFor(t *testing.T, timeout time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		ok, detail := cond()
		if ok {
			return
		}
		last = detail
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, last)
}
