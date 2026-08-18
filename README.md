# taskq

A lightweight, performant job queue for Go applications — a simple
alternative to heavyweight message brokers (RabbitMQ, Celery) for small to
medium projects.

**One import, one binary, one dependency:** a Redis-protocol-compatible
store ([Valkey](https://valkey.io) recommended, Redis works identically) is
the *only* external service taskq needs. No framework, stdlib-first; the
sole library dependency is [go-redis](https://github.com/redis/go-redis).

## Features

- **Priority queues** — weighted fetching across queues (e.g. `critical=6,
  default=3, low=1`); high-priority work goes first, nothing starves
- **Delayed jobs** — `ProcessAt(time)` / `ProcessIn(duration)`
- **Retries with backoff** — exponential backoff with jitter by default,
  fully pluggable per server, `MaxRetry` per task
- **Dead-letter queue** — tasks that exhaust their retries land in `dead`,
  inspectable and re-enqueuable from the dashboard
- **Task timeout & heartbeat** — hung or crashed workers are detected via
  lease expiry and their tasks re-delivered
- **Graceful shutdown** — SIGTERM lets in-flight tasks finish (bounded by a
  shutdown timeout)
- **Web dashboard** — embedded in the same binary (`embed.FS`), no Node, no
  npm, no build step; server-rendered HTML that works without JavaScript,
  live-updated via Server-Sent Events when JS is available
- **Structured logging** via `log/slog`, explicit error handling throughout

## Quickstart

```
go get github.com/taskq-go/taskq
```

Enqueue (in your API, cron job, anywhere):

```go
client, _ := taskq.NewClient(taskq.RedisConfig{URL: "redis://127.0.0.1:6379"})
defer client.Close()

payload, _ := json.Marshal(map[string]string{"to": "user@example.com"})
info, err := client.Enqueue(ctx,
    taskq.NewTask("email.send", payload),
    taskq.Queue("critical"),
    taskq.MaxRetry(5),
    taskq.ProcessIn(10*time.Second),
)
```

Process (a worker process, or a goroutine in the same binary):

```go
srv, _ := taskq.NewServer(taskq.RedisConfig{URL: "redis://127.0.0.1:6379"}, taskq.ServerConfig{
    Concurrency: 10,
    Queues:      map[string]int{"critical": 6, "default": 3, "low": 1},
})
srv.HandleFunc("email.send", func(ctx context.Context, t *taskq.ActiveTask) error {
    var p struct{ To string `json:"to"` }
    if err := json.Unmarshal(t.Payload, &p); err != nil {
        return fmt.Errorf("%w: %v", taskq.SkipRetry, err) // don't retry garbage
    }
    return smtp.Send(ctx, p.To) // returning an error triggers retry with backoff
})

ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
srv.Run(ctx) // blocks; drains in-flight tasks on SIGTERM
```

Watch it live:

```
go run github.com/taskq-go/taskq/cmd/taskq@latest dashboard   # http://localhost:8420
```

## Try it locally

Requires Docker (for Valkey) and Go:

```
make run-example      # starts Valkey, enqueues demo tasks, runs the worker
make run-dashboard    # in a second terminal: http://localhost:8420
```

The example enqueues emails on `critical`, PDF reports on `default` (one
delayed by 10s), flaky image jobs on `low` (demonstrating retries), and one
doomed task that ends up in the dead-letter queue — retry or delete it from
the dashboard.

## The `taskq` binary

One binary for everything (`go build ./cmd/taskq`):

```
taskq serve -exec "email.send=./send-email.sh" -queues critical=6,default=3,low=1
taskq dashboard -addr :8420
taskq enqueue -type email.send -payload '{"to":"x@example.com"}' -queue critical
taskq stats
```

The backend URL comes from `-url`, `$VALKEY_URL`, or `$REDIS_URL` (default
`redis://127.0.0.1:6379`). `taskq serve` runs handlers as external
commands: payload on stdin, metadata in `TASKQ_*` env vars, exit code 0 =
success. Go-native handlers use the library (see above) — that's the
primary way to consume taskq.

## Architecture / data model

taskq uses **Lists + Sorted Sets + Hashes**, not Redis Streams. Streams
can't express delayed delivery or weighted priorities natively — both would
need a ZSET side-structure anyway, at which point Streams only add moving
parts (PEL bookkeeping, XAUTOCLAIM tuning) without removing any. Every
state transition is a small Lua script, so it's atomic: a task ID lives in
exactly one place at any time.

```
taskq:q:{queue}:pending    LIST  ready to run (FIFO)
taskq:q:{queue}:scheduled  ZSET  score = process-at (unix ms)
taskq:q:{queue}:retry      ZSET  score = next retry (unix ms)
taskq:q:{queue}:active     ZSET  score = lease deadline; heartbeat extends it
taskq:q:{queue}:dead       ZSET  the dead-letter queue
taskq:task:{id}            HASH  type, payload, state, retried, timestamps, ...
```

Lifecycle: `enqueue → pending → active → done`, with detours through
`scheduled` (delayed), `retry` (failed, backoff), and `dead` (retries
exhausted). A background housekeeper promotes due scheduled/retry tasks and
reclaims tasks whose lease expired (worker crashed or hung) — each expiry
counts as a failed attempt. Full details in the package docs
([doc.go](doc.go)).

### Delivery semantics: at-least-once

taskq guarantees **at-least-once** delivery, not exactly-once. A task is
re-delivered if a worker crashes, hangs past its lease, or a network
partition hits between "handler finished" and "acknowledged". **Make your
handlers idempotent**: key side effects on the task ID, use upserts, or
check-before-write. This is the honest contract of every queue in this
class (Sidekiq, Celery, asynq all behave the same).

## Valkey or Redis?

Both work — taskq speaks the Redis protocol through go-redis and uses only
core commands (lists, sorted sets, hashes, `EVAL`) that are identical in
Valkey and Redis, and no Redis-8-exclusive features. We recommend
**Valkey**: BSD-3 licensed, governed by the Linux Foundation, drop-in
compatible. Redis (including older BSD-licensed versions) works unchanged.

## Comparison

|                            | taskq              | [asynq](https://github.com/hibiken/asynq) | [machinery](https://github.com/RichardKnop/machinery) |
|----------------------------|--------------------|--------------------|----------------------|
| Backend                    | Valkey/Redis       | Redis              | Redis, AMQP, SQS, Mongo, ... |
| Dependencies (direct)      | go-redis only      | go-redis, cast, uuid, protobuf, x/* | many (per backend)  |
| Dashboard                  | built into the same binary, no Node | separate binary + React build | none                 |
| Priorities                 | weighted queues    | weighted queues    | limited              |
| Delayed jobs / retries / DLQ | yes / backoff+jitter / yes | yes / backoff / yes ("archived") | yes / yes / no |
| Workflows (chains, groups) | no (by design)     | partial            | yes                  |
| Scope                      | small & auditable  | full-featured      | multi-broker framework |

If you need task aggregation, cron schedules, or Redis Cluster support
today, use asynq — it's excellent. taskq is for projects that want the 20%
of features covering 95% of use cases, in a codebase you can read in an
afternoon.

## Durability & high availability

**Durability is the backend's job.** Once `Enqueue` returns without error,
the task is stored (a MULTI/EXEC transaction) — whether it survives a crash
*of Valkey itself* depends on Valkey's persistence settings:

- **Recommended:** AOF with `appendonly yes` and `appendfsync everysec` —
  a store crash loses at most ~1 second of enqueued tasks. This is what
  the bundled [docker-compose.yml](docker-compose.yml) configures.
- RDB snapshots alone (the Valkey default) can lose everything since the
  last snapshot — fine for caches, usually not for a job queue.
- `appendfsync always` trades throughput for zero-loss if you need it.

**Worker crashes are handled by taskq itself:** every in-flight task holds
a lease (default 30s) that its worker extends via heartbeat. If a worker
crashes or hangs, the lease expires and any running server reclaims the
task — re-queued, or dead-lettered once `MaxRetry` is exhausted. Every
state transition is a single atomic Lua script, so a task ID is never
lost between data structures, even if a process dies mid-transition.

**Failover:** for HA, run Valkey with replicas + Sentinel and point taskq
at the sentinels — the client follows the master across failovers:

```go
cfg := taskq.RedisConfig{
    SentinelMaster: "mymaster",
    SentinelAddrs:  []string{"10.0.0.1:26379", "10.0.0.2:26379", "10.0.0.3:26379"},
}
```

**Redis Cluster is intentionally not supported:** taskq's atomicity
guarantees come from multi-key Lua scripts whose keys would land on
different cluster slots. Sentinel covers the HA story without giving up
those guarantees.

## Operations notes

- The dashboard is **unauthenticated** — bind it to localhost or put it
  behind a reverse proxy with auth.
- Configuration is flags + environment variables only; there are no config
  files and no secrets in code.
- Completed task metadata is kept for inspection for a retention window
  (default 2h, `taskq.Retention`); dead tasks are kept until you act on
  them.
- Multiple worker processes (and multiple dashboards) can run against the
  same backend; housekeeping is coordination-free because every transition
  is atomic.

## Development

```
make build     # binaries into ./bin
make test      # unit + integration tests (in-process miniredis, no docker)
make test-integration  # same suite against a real Valkey via docker compose
make lint      # golangci-lint
```

Versioning follows [SemVer](https://semver.org); the API is pre-1.0 and may
still change. License: [MIT](LICENSE).
