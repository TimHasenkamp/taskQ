package taskq

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Inspector provides read access to queue state plus dead-letter
// management. It powers the dashboard and can be used directly for custom
// tooling.
type Inspector struct {
	broker *broker
}

// NewInspector connects to the backend described by cfg.
func NewInspector(cfg RedisConfig) (*Inspector, error) {
	rdb, err := cfg.client()
	if err != nil {
		return nil, err
	}
	return &Inspector{broker: &broker{rdb: rdb}}, nil
}

// Close releases the underlying connection pool.
func (i *Inspector) Close() error { return i.broker.rdb.Close() }

// Ping verifies connectivity to the backend.
func (i *Inspector) Ping(ctx context.Context) error {
	if err := i.broker.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("taskq: backend unreachable: %w", err)
	}
	return nil
}

// QueueStats holds per-queue counters.
type QueueStats struct {
	Queue     string
	Pending   int64 // ready to run now
	Scheduled int64 // delayed via ProcessAt/ProcessIn
	Retry     int64 // waiting for their retry backoff
	Active    int64 // currently being processed
	Dead      int64 // in the dead-letter queue
	Processed int64 // lifetime successes
	Failed    int64 // lifetime failed attempts (retries + deaths)
	// AvgDuration is the mean handler runtime across all processed tasks.
	AvgDuration time.Duration
}

// Queues returns stats for every queue ever seen, sorted by name.
func (i *Inspector) Queues(ctx context.Context) ([]*QueueStats, error) {
	names, err := i.broker.rdb.SMembers(ctx, queuesKey).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: list queues: %w", err)
	}
	sort.Strings(names)
	out := make([]*QueueStats, 0, len(names))
	for _, q := range names {
		pipe := i.broker.rdb.Pipeline()
		pending := pipe.LLen(ctx, pendingKey(q))
		scheduled := pipe.ZCard(ctx, scheduledKey(q))
		retry := pipe.ZCard(ctx, retryKey(q))
		active := pipe.ZCard(ctx, activeKey(q))
		dead := pipe.ZCard(ctx, deadKey(q))
		processed := pipe.Get(ctx, processedKey(q))
		failed := pipe.Get(ctx, failedKey(q))
		durSum := pipe.Get(ctx, durationSumKey(q))
		durCnt := pipe.Get(ctx, durationCntKey(q))
		if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
			return nil, fmt.Errorf("taskq: stats for %q: %w", q, err)
		}
		st := &QueueStats{
			Queue:     q,
			Pending:   pending.Val(),
			Scheduled: scheduled.Val(),
			Retry:     retry.Val(),
			Active:    active.Val(),
			Dead:      dead.Val(),
			Processed: atoi64(processed.Val()),
			Failed:    atoi64(failed.Val()),
		}
		if cnt := atoi64(durCnt.Val()); cnt > 0 {
			st.AvgDuration = time.Duration(atoi64(durSum.Val())/cnt) * time.Millisecond
		}
		out = append(out, st)
	}
	return out, nil
}

// WorkerInfo describes one live worker process.
type WorkerInfo struct {
	ID          string
	Host        string
	PID         int
	Queues      string
	Concurrency int
	Active      int
	StartedAt   time.Time
	LastBeat    time.Time
}

// Workers returns all workers that sent a heartbeat recently, and prunes
// entries of workers that disappeared without deregistering.
func (i *Inspector) Workers(ctx context.Context) ([]*WorkerInfo, error) {
	now := time.Now()
	cutoff := ms(now.Add(-workerTTL))
	// Prune stale registry entries (crashed workers).
	if err := i.broker.rdb.ZRemRangeByScore(ctx, workersKey, "-inf", strconv.FormatInt(cutoff, 10)).Err(); err != nil {
		return nil, fmt.Errorf("taskq: prune workers: %w", err)
	}
	ids, err := i.broker.rdb.ZRange(ctx, workersKey, 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: list workers: %w", err)
	}
	out := make([]*WorkerInfo, 0, len(ids))
	for _, id := range ids {
		h, err := i.broker.rdb.HGetAll(ctx, workerKey(id)).Result()
		if err != nil {
			return nil, fmt.Errorf("taskq: worker %q: %w", id, err)
		}
		if len(h) == 0 {
			continue
		}
		out = append(out, &WorkerInfo{
			ID:          h["id"],
			Host:        h["host"],
			PID:         int(atoi64(h["pid"])),
			Queues:      h["queues"],
			Concurrency: int(atoi64(h["concurrency"])),
			Active:      int(atoi64(h["active"])),
			StartedAt:   msToTime(atoi64(h["started_at"])),
			LastBeat:    msToTime(atoi64(h["last_beat"])),
		})
	}
	return out, nil
}

// GetTask returns a task snapshot by ID, or ErrTaskNotFound.
func (i *Inspector) GetTask(ctx context.Context, id string) (*TaskInfo, error) {
	msg, err := i.broker.getTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		return nil, ErrTaskNotFound
	}
	return msg.taskInfo(), nil
}

// ActiveTasks returns all tasks currently being processed, across queues.
func (i *Inspector) ActiveTasks(ctx context.Context) ([]*TaskInfo, error) {
	names, err := i.broker.rdb.SMembers(ctx, queuesKey).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: list queues: %w", err)
	}
	sort.Strings(names)
	var out []*TaskInfo
	for _, q := range names {
		ids, err := i.broker.rdb.ZRange(ctx, activeKey(q), 0, -1).Result()
		if err != nil {
			return nil, fmt.Errorf("taskq: active tasks %q: %w", q, err)
		}
		infos, err := i.hydrate(ctx, ids)
		if err != nil {
			return nil, err
		}
		out = append(out, infos...)
	}
	return out, nil
}

// RecentTasks returns the n most recently enqueued tasks (newest first).
// Tasks whose retention already expired are skipped.
func (i *Inspector) RecentTasks(ctx context.Context, n int) ([]*TaskInfo, error) {
	if n <= 0 || n > recentCap {
		n = recentCap
	}
	ids, err := i.broker.rdb.LRange(ctx, recentKey, 0, int64(n-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: recent tasks: %w", err)
	}
	return i.hydrate(ctx, ids)
}

// DeadTasks returns up to n dead tasks of one queue, most recently died
// first.
func (i *Inspector) DeadTasks(ctx context.Context, queue string, n int) ([]*TaskInfo, error) {
	if n <= 0 {
		n = 100
	}
	ids, err := i.broker.rdb.ZRevRange(ctx, deadKey(queue), 0, int64(n-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: dead tasks %q: %w", queue, err)
	}
	return i.hydrate(ctx, ids)
}

// AllDeadTasks returns dead tasks across all queues, most recently died
// first.
func (i *Inspector) AllDeadTasks(ctx context.Context, n int) ([]*TaskInfo, error) {
	names, err := i.broker.rdb.SMembers(ctx, queuesKey).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: list queues: %w", err)
	}
	var out []*TaskInfo
	for _, q := range names {
		infos, err := i.DeadTasks(ctx, q, n)
		if err != nil {
			return nil, err
		}
		out = append(out, infos...)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].DeadAt.After(out[b].DeadAt) })
	if n > 0 && len(out) > n {
		out = out[:n]
	}
	return out, nil
}

// RetryDead moves a dead task back into its queue's pending list with a
// fresh retry budget.
func (i *Inspector) RetryDead(ctx context.Context, queue, id string) error {
	return i.broker.retryDead(ctx, queue, id)
}

// DeleteDead removes a dead task permanently.
func (i *Inspector) DeleteDead(ctx context.Context, queue, id string) error {
	return i.broker.deleteDead(ctx, queue, id)
}

func (i *Inspector) hydrate(ctx context.Context, ids []string) ([]*TaskInfo, error) {
	out := make([]*TaskInfo, 0, len(ids))
	for _, id := range ids {
		msg, err := i.broker.getTask(ctx, id)
		if err != nil {
			return nil, err
		}
		if msg == nil {
			continue // retention expired or deleted
		}
		out = append(out, msg.taskInfo())
	}
	return out, nil
}

func atoi64(s string) int64 {
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}
