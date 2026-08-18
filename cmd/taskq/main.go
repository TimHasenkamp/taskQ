// Command taskq is the all-in-one binary: worker (serve), web dashboard
// (dashboard), and small utilities (enqueue, stats). One binary, no process
// zoo.
//
// The backend URL is resolved from -url, then $VALKEY_URL, then $REDIS_URL,
// then redis://127.0.0.1:6379.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	taskq "github.com/taskq-go/taskq"
	"github.com/taskq-go/taskq/dashboard"
)

const version = "0.1.0"

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = cmdServe(os.Args[2:])
	case "dashboard":
		err = cmdDashboard(os.Args[2:])
	case "enqueue":
		err = cmdEnqueue(os.Args[2:])
	case "stats":
		err = cmdStats(os.Args[2:])
	case "version", "-version", "--version":
		fmt.Println("taskq", version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "taskq: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		slog.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `taskq — lightweight job queue backed by Valkey/Redis

Usage:
  taskq serve     -exec "email.send=./send-email" [-queues critical=6,default=3,low=1] [-concurrency N]
  taskq dashboard [-addr :8420]
  taskq enqueue   -type email.send [-payload '{"to":"x"}'] [-queue default] [-delay 10s] [-max-retry 5]
  taskq stats
  taskq version

Backend (all commands):
  -url redis://host:6379   or $VALKEY_URL / $REDIS_URL (default redis://127.0.0.1:6379)

taskq serve runs handlers as external commands: the payload is piped to
stdin, task metadata is passed via TASKQ_* env vars, exit code 0 acks the
task, anything else triggers a retry. For Go-native handlers, import the
library instead: https://github.com/taskq-go/taskq
`)
}

// backendFlag registers -url on fs and returns a resolver.
func backendFlag(fs *flag.FlagSet) func() taskq.RedisConfig {
	url := fs.String("url", "", "backend URL (default $VALKEY_URL, $REDIS_URL, redis://127.0.0.1:6379)")
	return func() taskq.RedisConfig {
		u := *url
		if u == "" {
			u = os.Getenv("VALKEY_URL")
		}
		if u == "" {
			u = os.Getenv("REDIS_URL")
		}
		if u == "" {
			u = "redis://127.0.0.1:6379"
		}
		return taskq.RedisConfig{URL: u}
	}
}

// stringList collects repeated flag values.
type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ", ") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

// parseQueues parses "critical=6,default=3,low" (weight defaults to 1).
func parseQueues(spec string) (map[string]int, error) {
	out := make(map[string]int)
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, weightStr, hasWeight := strings.Cut(part, "=")
		weight := 1
		if hasWeight {
			w, err := strconv.Atoi(weightStr)
			if err != nil || w <= 0 {
				return nil, fmt.Errorf("invalid queue weight in %q (want name=positive-int)", part)
			}
			weight = w
		}
		out[name] = weight
	}
	if len(out) == 0 {
		return nil, errors.New("no queues given")
	}
	return out, nil
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	backend := backendFlag(fs)
	concurrency := fs.Int("concurrency", 0, "worker goroutines (default: number of CPUs)")
	queues := fs.String("queues", "default", "queues with weights, e.g. critical=6,default=3,low=1")
	shutdownTimeout := fs.Duration("shutdown-timeout", 30*time.Second, "grace period for in-flight tasks on shutdown")
	var execs stringList
	fs.Var(&execs, "exec", `handler mapping "task.type=command" (repeatable); payload on stdin, exit 0 = success`)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(execs) == 0 {
		return errors.New(`serve needs at least one -exec "task.type=command" mapping (Go-native handlers use the library instead)`)
	}

	qmap, err := parseQueues(*queues)
	if err != nil {
		return err
	}
	srv, err := taskq.NewServer(backend(), taskq.ServerConfig{
		Concurrency:     *concurrency,
		Queues:          qmap,
		ShutdownTimeout: *shutdownTimeout,
	})
	if err != nil {
		return err
	}
	for _, spec := range execs {
		taskType, command, ok := strings.Cut(spec, "=")
		if !ok || taskType == "" || command == "" {
			return fmt.Errorf(`invalid -exec %q (want "task.type=command")`, spec)
		}
		srv.HandleFunc(taskType, execHandler(command))
		slog.Info("registered exec handler", "type", taskType, "command", command)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return srv.Run(ctx)
}

func cmdDashboard(args []string) error {
	fs := flag.NewFlagSet("dashboard", flag.ExitOnError)
	backend := backendFlag(fs)
	addr := fs.String("addr", ":8420", "HTTP listen address")
	refresh := fs.Duration("refresh", 2*time.Second, "SSE push interval")
	if err := fs.Parse(args); err != nil {
		return err
	}

	insp, err := taskq.NewInspector(backend())
	if err != nil {
		return err
	}
	defer insp.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := insp.Ping(ctx); err != nil {
		return err
	}

	handler, err := dashboard.New(insp, dashboard.Config{RefreshInterval: *refresh})
	if err != nil {
		return err
	}
	httpSrv := &http.Server{Addr: *addr, Handler: handler}
	errc := make(chan error, 1)
	go func() { errc <- httpSrv.ListenAndServe() }()
	slog.Info("dashboard listening", "addr", *addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return httpSrv.Shutdown(shutdownCtx)
}

func cmdEnqueue(args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	backend := backendFlag(fs)
	taskType := fs.String("type", "", "task type (required), e.g. email.send")
	payload := fs.String("payload", "", "payload string, or @file to read from a file")
	queue := fs.String("queue", "default", "target queue")
	delay := fs.Duration("delay", 0, "delay before processing (ProcessIn)")
	maxRetry := fs.Int("max-retry", 5, "retries before the task is moved to the dead-letter queue")
	timeout := fs.Duration("timeout", 30*time.Minute, "per-attempt handler timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *taskType == "" {
		return errors.New("enqueue: -type is required")
	}
	data := []byte(*payload)
	if strings.HasPrefix(*payload, "@") {
		var err error
		data, err = os.ReadFile(strings.TrimPrefix(*payload, "@"))
		if err != nil {
			return fmt.Errorf("enqueue: read payload file: %w", err)
		}
	}

	client, err := taskq.NewClient(backend())
	if err != nil {
		return err
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opts := []taskq.Option{taskq.Queue(*queue), taskq.MaxRetry(*maxRetry), taskq.Timeout(*timeout)}
	if *delay > 0 {
		opts = append(opts, taskq.ProcessIn(*delay))
	}
	info, err := client.Enqueue(ctx, taskq.NewTask(*taskType, data), opts...)
	if err != nil {
		return err
	}
	fmt.Printf("enqueued %s  type=%s queue=%s state=%s\n", info.ID, info.Type, info.Queue, info.State)
	return nil
}

func cmdStats(args []string) error {
	fs := flag.NewFlagSet("stats", flag.ExitOnError)
	backend := backendFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	insp, err := taskq.NewInspector(backend())
	if err != nil {
		return err
	}
	defer insp.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	queues, err := insp.Queues(ctx)
	if err != nil {
		return err
	}
	workers, err := insp.Workers(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%-12s %8s %10s %6s %7s %6s %10s %8s %8s\n",
		"QUEUE", "PENDING", "SCHEDULED", "RETRY", "ACTIVE", "DEAD", "PROCESSED", "FAILED", "AVG")
	for _, q := range queues {
		avg := "-"
		if q.AvgDuration > 0 {
			avg = q.AvgDuration.Round(time.Millisecond).String()
		}
		fmt.Printf("%-12s %8d %10d %6d %7d %6d %10d %8d %8s\n",
			q.Queue, q.Pending, q.Scheduled, q.Retry, q.Active, q.Dead, q.Processed, q.Failed, avg)
	}
	fmt.Printf("\nworkers online: %d\n", len(workers))
	for _, w := range workers {
		fmt.Printf("  %s  host=%s active=%d/%d queues=%s\n", w.ID, w.Host, w.Active, w.Concurrency, w.Queues)
	}
	return nil
}
