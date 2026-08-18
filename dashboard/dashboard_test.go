package dashboard_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	taskq "github.com/taskq-go/taskq"
	"github.com/taskq-go/taskq/dashboard"
)

// setup provisions a backend with one processed and one dead task, plus the
// dashboard handler under test.
func setup(t *testing.T) (*httptest.Server, *taskq.Inspector) {
	t.Helper()
	mr := miniredis.RunT(t)
	cfg := taskq.RedisConfig{Addr: mr.Addr()}

	client, err := taskq.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	srv, err := taskq.NewServer(cfg, taskq.ServerConfig{
		Concurrency:  2,
		PollInterval: 10 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.HandleFunc("demo.ok", func(context.Context, *taskq.ActiveTask) error { return nil })
	srv.HandleFunc("demo.doomed", func(context.Context, *taskq.ActiveTask) error {
		return errors.New("kaputt")
	})

	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("worker server did not shut down")
		}
	})

	ctx := context.Background()
	if _, err := client.Enqueue(ctx, taskq.NewTask("demo.ok", []byte(`{"n":1}`))); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Enqueue(ctx, taskq.NewTask("demo.doomed", []byte(`{"broken":true}`)), taskq.MaxRetry(0)); err != nil {
		t.Fatal(err)
	}

	insp, err := taskq.NewInspector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = insp.Close() })

	deadline := time.Now().Add(10 * time.Second)
	for {
		dead, err := insp.AllDeadTasks(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		stats, err := insp.Queues(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var processed int64
		for _, q := range stats {
			processed += q.Processed
		}
		if len(dead) == 1 && processed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fixture tasks not settled: processed=%d dead=%d", processed, len(dead))
		}
		time.Sleep(20 * time.Millisecond)
	}

	handler, err := dashboard.New(insp, dashboard.Config{RefreshInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)
	return ts, insp
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", url, resp.StatusCode, body)
	}
	return string(body)
}

func TestPagesRender(t *testing.T) {
	ts, _ := setup(t)

	overview := get(t, ts.URL+"/")
	for _, want := range []string{"queues", "workers", "data-stat=\"processed\"", "default"} {
		if !strings.Contains(overview, want) {
			t.Errorf("overview page missing %q", want)
		}
	}

	jobs := get(t, ts.URL+"/jobs")
	if !strings.Contains(jobs, "demo.") {
		t.Errorf("jobs page shows no recent jobs:\n%s", jobs)
	}

	dead := get(t, ts.URL+"/dead")
	for _, want := range []string{"demo.doomed", "kaputt", `{&#34;broken&#34;:true}`, "/dead/retry", "/dead/delete"} {
		if !strings.Contains(dead, want) {
			t.Errorf("dead page missing %q", want)
		}
	}

	css := get(t, ts.URL+"/static/style.css")
	if !strings.Contains(css, "--accent") {
		t.Error("style.css not served from embed.FS")
	}
	js := get(t, ts.URL+"/static/app.js")
	if !strings.Contains(js, "EventSource") {
		t.Error("app.js not served from embed.FS")
	}
}

func TestSSESnapshot(t *testing.T) {
	ts, _ := setup(t)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	buf := make([]byte, 8192)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	first := string(buf[:n])
	if !strings.HasPrefix(first, "data: {") || !strings.Contains(first, `"queues"`) {
		t.Fatalf("unexpected SSE frame: %q", first)
	}
}

func TestDeadRetryAndDelete(t *testing.T) {
	ts, insp := setup(t)
	ctx := context.Background()

	dead, err := insp.AllDeadTasks(ctx, 10)
	if err != nil || len(dead) != 1 {
		t.Fatalf("dead = %v, %v", dead, err)
	}
	task := dead[0]

	// Retry via the dashboard form endpoint: the task leaves the DLQ, gets
	// processed again (still failing, MaxRetry=0) and comes back dead.
	resp, err := http.PostForm(ts.URL+"/dead/retry", url.Values{"queue": {task.Queue}, "id": {task.ID}})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK { // after redirect to /dead
		t.Fatalf("retry status = %d", resp.StatusCode)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		d, err := insp.AllDeadTasks(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(d) == 1 && !d[0].DeadAt.Before(task.DeadAt) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retried task did not cycle back to dead")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Delete removes it for good.
	resp, err = http.PostForm(ts.URL+"/dead/delete", url.Values{"queue": {task.Queue}, "id": {task.ID}})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete status = %d", resp.StatusCode)
	}
	d, err := insp.AllDeadTasks(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(d) != 0 {
		t.Fatalf("dead tasks after delete = %v", d)
	}

	// Missing params are rejected.
	resp, err = http.PostForm(ts.URL+"/dead/retry", url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("retry without params = %d, want 400", resp.StatusCode)
	}
}
