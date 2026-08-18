package taskq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// broker implements all state transitions against the backend. Every
// multi-key transition is a Lua script so it executes atomically: a task ID
// is always in exactly one of pending / scheduled / retry / active / dead.
//
// All timestamps are unix milliseconds and are passed in from Go (never
// read via TIME inside scripts) so tests can control the clock.
type broker struct {
	rdb *redis.Client
}

// taskMessage mirrors the taskq:task:{id} hash.
type taskMessage struct {
	ID           string
	Type         string
	Payload      []byte
	Queue        string
	State        string
	Retried      int
	MaxRetry     int
	TimeoutMs    int64
	RetentionSec int64
	EnqueuedAt   int64 // unix ms; zero means unset
	ProcessAt    int64
	StartedAt    int64
	CompletedAt  int64
	DeadAt       int64
	LastError    string
	LastFailedAt int64
}

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func msToTime(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}

// enqueue writes the task hash and places the ID in pending or scheduled.
func (b *broker) enqueue(ctx context.Context, msg *taskMessage) error {
	pipe := b.rdb.TxPipeline()
	fields := map[string]any{
		"id":          msg.ID,
		"type":        msg.Type,
		"payload":     msg.Payload,
		"queue":       msg.Queue,
		"state":       msg.State,
		"retried":     msg.Retried,
		"max_retry":   msg.MaxRetry,
		"timeout_ms":  msg.TimeoutMs,
		"retention_s": msg.RetentionSec,
		"enqueued_at": msg.EnqueuedAt,
		"process_at":  msg.ProcessAt,
	}
	pipe.HSet(ctx, taskKey(msg.ID), fields)
	pipe.SAdd(ctx, queuesKey, msg.Queue)
	if msg.State == StateScheduled {
		pipe.ZAdd(ctx, scheduledKey(msg.Queue), redis.Z{Score: float64(msg.ProcessAt), Member: msg.ID})
	} else {
		pipe.LPush(ctx, pendingKey(msg.Queue), msg.ID)
	}
	pipe.LPush(ctx, recentKey, msg.ID)
	pipe.LTrim(ctx, recentKey, 0, recentCap-1)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("taskq: enqueue: %w", err)
	}
	return nil
}

// dequeueScript pops one ID from pending and moves it to active with a
// lease deadline, marking the hash. KEYS: pending, active.
// ARGV: leaseDeadlineMs, nowMs, taskKeyPrefix.
var dequeueScript = redis.NewScript(`
local id = redis.call("RPOP", KEYS[1])
if not id then return false end
redis.call("ZADD", KEYS[2], ARGV[1], id)
redis.call("HSET", ARGV[3] .. id, "state", "active", "started_at", ARGV[2])
return id
`)

// dequeue tries the given queues in order and returns the first available
// task, or nil if all queues are empty.
func (b *broker) dequeue(ctx context.Context, queues []string, lease time.Duration, now time.Time) (*taskMessage, error) {
	for _, q := range queues {
		res, err := dequeueScript.Run(ctx, b.rdb,
			[]string{pendingKey(q), activeKey(q)},
			ms(now.Add(lease)), ms(now), taskKeyPrefix,
		).Result()
		if errors.Is(err, redis.Nil) {
			continue // queue empty
		}
		if err != nil {
			return nil, fmt.Errorf("taskq: dequeue %q: %w", q, err)
		}
		id, _ := res.(string)
		if id == "" {
			continue
		}
		msg, err := b.getTask(ctx, id)
		if err != nil {
			return nil, err
		}
		if msg == nil {
			// Orphaned ID (hash expired or deleted): drop it and keep going.
			if err := b.rdb.ZRem(ctx, activeKey(q), id).Err(); err != nil {
				return nil, fmt.Errorf("taskq: drop orphan %q: %w", id, err)
			}
			continue
		}
		msg.Queue = q
		return msg, nil
	}
	return nil, nil
}

// doneScript acknowledges a finished task and records stats.
// KEYS: active, task hash, processed, dur:sum, dur:cnt.
// ARGV: id, nowMs, retentionSec, durationMs.
var doneScript = redis.NewScript(`
redis.call("ZREM", KEYS[1], ARGV[1])
if tonumber(ARGV[3]) > 0 then
  redis.call("HSET", KEYS[2], "state", "done", "completed_at", ARGV[2])
  redis.call("EXPIRE", KEYS[2], ARGV[3])
else
  redis.call("DEL", KEYS[2])
end
redis.call("INCR", KEYS[3])
redis.call("INCRBY", KEYS[4], ARGV[4])
redis.call("INCR", KEYS[5])
return 1
`)

func (b *broker) done(ctx context.Context, msg *taskMessage, now time.Time) error {
	dur := ms(now) - msg.StartedAt
	if dur < 0 {
		dur = 0
	}
	err := doneScript.Run(ctx, b.rdb,
		[]string{activeKey(msg.Queue), taskKey(msg.ID), processedKey(msg.Queue), durationSumKey(msg.Queue), durationCntKey(msg.Queue)},
		msg.ID, ms(now), msg.RetentionSec, dur,
	).Err()
	if err != nil {
		return fmt.Errorf("taskq: done %q: %w", msg.ID, err)
	}
	return nil
}

// retryScript moves a failed task from active to the retry set.
// KEYS: active, retry, task hash, failed counter.
// ARGV: id, retryAtMs, nowMs, errMsg.
var retryScript = redis.NewScript(`
redis.call("ZREM", KEYS[1], ARGV[1])
redis.call("ZADD", KEYS[2], ARGV[2], ARGV[1])
redis.call("HSET", KEYS[3], "state", "retry", "process_at", ARGV[2], "last_error", ARGV[4], "last_failed_at", ARGV[3])
redis.call("HINCRBY", KEYS[3], "retried", 1)
redis.call("INCR", KEYS[4])
return 1
`)

func (b *broker) retry(ctx context.Context, msg *taskMessage, retryAt time.Time, errMsg string, now time.Time) error {
	err := retryScript.Run(ctx, b.rdb,
		[]string{activeKey(msg.Queue), retryKey(msg.Queue), taskKey(msg.ID), failedKey(msg.Queue)},
		msg.ID, ms(retryAt), ms(now), errMsg,
	).Err()
	if err != nil {
		return fmt.Errorf("taskq: retry %q: %w", msg.ID, err)
	}
	return nil
}

// killScript moves a task from active to the dead-letter queue. Dead task
// hashes are PERSISTed: they are kept until manually retried or deleted.
// KEYS: active, dead, task hash, failed counter.
// ARGV: id, nowMs, errMsg.
var killScript = redis.NewScript(`
redis.call("ZREM", KEYS[1], ARGV[1])
redis.call("ZADD", KEYS[2], ARGV[2], ARGV[1])
redis.call("HSET", KEYS[3], "state", "dead", "dead_at", ARGV[2], "last_error", ARGV[3], "last_failed_at", ARGV[2])
redis.call("PERSIST", KEYS[3])
redis.call("INCR", KEYS[4])
return 1
`)

func (b *broker) kill(ctx context.Context, msg *taskMessage, errMsg string, now time.Time) error {
	err := killScript.Run(ctx, b.rdb,
		[]string{activeKey(msg.Queue), deadKey(msg.Queue), taskKey(msg.ID), failedKey(msg.Queue)},
		msg.ID, ms(now), errMsg,
	).Err()
	if err != nil {
		return fmt.Errorf("taskq: kill %q: %w", msg.ID, err)
	}
	return nil
}

// promoteScript moves due IDs from a time-ordered ZSET (scheduled or retry)
// into pending. KEYS: zset, pending. ARGV: nowMs, limit, taskKeyPrefix.
var promoteScript = redis.NewScript(`
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, ARGV[2])
for _, id in ipairs(ids) do
  redis.call("ZREM", KEYS[1], id)
  redis.call("LPUSH", KEYS[2], id)
  redis.call("HSET", ARGV[3] .. id, "state", "pending")
end
return #ids
`)

// promote moves all due scheduled and retry tasks of a queue into pending
// and returns how many were promoted.
func (b *broker) promote(ctx context.Context, queue string, now time.Time) (int, error) {
	const batch = 100
	total := 0
	for _, zset := range []string{scheduledKey(queue), retryKey(queue)} {
		for {
			n, err := promoteScript.Run(ctx, b.rdb,
				[]string{zset, pendingKey(queue)},
				ms(now), batch, taskKeyPrefix,
			).Int()
			if err != nil {
				return total, fmt.Errorf("taskq: promote %q: %w", queue, err)
			}
			total += n
			if n < batch {
				break
			}
		}
	}
	return total, nil
}

// reclaimScript re-queues tasks whose lease expired (worker crashed or
// hung). Each expiry counts as a failed attempt; past max_retry the task is
// moved to dead. KEYS: active, pending, dead, failed counter.
// ARGV: nowMs, limit, taskKeyPrefix, errMsg.
var reclaimScript = redis.NewScript(`
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, ARGV[2])
local requeued = 0
local killed = 0
for _, id in ipairs(ids) do
  redis.call("ZREM", KEYS[1], id)
  local key = ARGV[3] .. id
  if redis.call("EXISTS", key) == 1 then
    local retried = tonumber(redis.call("HINCRBY", key, "retried", 1))
    local maxr = tonumber(redis.call("HGET", key, "max_retry")) or 0
    redis.call("INCR", KEYS[4])
    if retried > maxr then
      redis.call("HSET", key, "state", "dead", "dead_at", ARGV[1], "last_error", ARGV[4], "last_failed_at", ARGV[1])
      redis.call("PERSIST", key)
      redis.call("ZADD", KEYS[3], ARGV[1], id)
      killed = killed + 1
    else
      redis.call("HSET", key, "state", "pending", "last_error", ARGV[4], "last_failed_at", ARGV[1])
      redis.call("LPUSH", KEYS[2], id)
      requeued = requeued + 1
    end
  end
end
return {requeued, killed}
`)

// reclaim returns (requeued, killed).
func (b *broker) reclaim(ctx context.Context, queue string, now time.Time) (int, int, error) {
	const batch = 100
	res, err := reclaimScript.Run(ctx, b.rdb,
		[]string{activeKey(queue), pendingKey(queue), deadKey(queue), failedKey(queue)},
		ms(now), batch, taskKeyPrefix, "lease expired: worker crashed, hung, or lost connectivity",
	).Int64Slice()
	if err != nil {
		return 0, 0, fmt.Errorf("taskq: reclaim %q: %w", queue, err)
	}
	if len(res) != 2 {
		return 0, 0, fmt.Errorf("taskq: reclaim %q: unexpected script result %v", queue, res)
	}
	return int(res[0]), int(res[1]), nil
}

// extendLeases pushes the lease deadline of the given active tasks forward.
// ZADD XX only updates existing members, so a task that was reclaimed in
// the meantime is not resurrected.
func (b *broker) extendLeases(ctx context.Context, queue string, ids []string, deadline time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	zs := make([]redis.Z, len(ids))
	for i, id := range ids {
		zs[i] = redis.Z{Score: float64(ms(deadline)), Member: id}
	}
	if err := b.rdb.ZAddXX(ctx, activeKey(queue), zs...).Err(); err != nil {
		return fmt.Errorf("taskq: extend leases %q: %w", queue, err)
	}
	return nil
}

// retryDeadScript moves a dead task back to pending with a reset retry
// counter. KEYS: dead, pending, task hash. ARGV: id.
var retryDeadScript = redis.NewScript(`
if redis.call("ZREM", KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call("HSET", KEYS[3], "state", "pending", "retried", 0)
redis.call("LPUSH", KEYS[2], ARGV[1])
return 1
`)

func (b *broker) retryDead(ctx context.Context, queue, id string) error {
	n, err := retryDeadScript.Run(ctx, b.rdb,
		[]string{deadKey(queue), pendingKey(queue), taskKey(id)}, id,
	).Int()
	if err != nil {
		return fmt.Errorf("taskq: retry dead %q: %w", id, err)
	}
	if n == 0 {
		return ErrTaskNotFound
	}
	return nil
}

func (b *broker) deleteDead(ctx context.Context, queue, id string) error {
	n, err := b.rdb.ZRem(ctx, deadKey(queue), id).Result()
	if err != nil {
		return fmt.Errorf("taskq: delete dead %q: %w", id, err)
	}
	if n == 0 {
		return ErrTaskNotFound
	}
	if err := b.rdb.Del(ctx, taskKey(id)).Err(); err != nil {
		return fmt.Errorf("taskq: delete dead %q: %w", id, err)
	}
	return nil
}

// getTask loads a task hash; returns (nil, nil) if it does not exist.
func (b *broker) getTask(ctx context.Context, id string) (*taskMessage, error) {
	h, err := b.rdb.HGetAll(ctx, taskKey(id)).Result()
	if err != nil {
		return nil, fmt.Errorf("taskq: get task %q: %w", id, err)
	}
	if len(h) == 0 {
		return nil, nil
	}
	return hashToMessage(h), nil
}

func hashToMessage(h map[string]string) *taskMessage {
	atoi := func(s string) int64 {
		v, _ := strconv.ParseInt(s, 10, 64)
		return v
	}
	return &taskMessage{
		ID:           h["id"],
		Type:         h["type"],
		Payload:      []byte(h["payload"]),
		Queue:        h["queue"],
		State:        h["state"],
		Retried:      int(atoi(h["retried"])),
		MaxRetry:     int(atoi(h["max_retry"])),
		TimeoutMs:    atoi(h["timeout_ms"]),
		RetentionSec: atoi(h["retention_s"]),
		EnqueuedAt:   atoi(h["enqueued_at"]),
		ProcessAt:    atoi(h["process_at"]),
		StartedAt:    atoi(h["started_at"]),
		CompletedAt:  atoi(h["completed_at"]),
		DeadAt:       atoi(h["dead_at"]),
		LastError:    h["last_error"],
		LastFailedAt: atoi(h["last_failed_at"]),
	}
}

func (m *taskMessage) taskInfo() *TaskInfo {
	return &TaskInfo{
		ID:          m.ID,
		Type:        m.Type,
		Queue:       m.Queue,
		State:       m.State,
		Payload:     m.Payload,
		Retried:     m.Retried,
		MaxRetry:    m.MaxRetry,
		Timeout:     time.Duration(m.TimeoutMs) * time.Millisecond,
		LastError:   m.LastError,
		EnqueuedAt:  msToTime(m.EnqueuedAt),
		ProcessAt:   msToTime(m.ProcessAt),
		StartedAt:   msToTime(m.StartedAt),
		CompletedAt: msToTime(m.CompletedAt),
		DeadAt:      msToTime(m.DeadAt),
	}
}

func (m *taskMessage) activeTask() *ActiveTask {
	return &ActiveTask{
		ID:       m.ID,
		Type:     m.Type,
		Queue:    m.Queue,
		Payload:  m.Payload,
		Retried:  m.Retried,
		MaxRetry: m.MaxRetry,
	}
}

// --- worker registry ---

type workerInfo struct {
	ID          string
	Host        string
	PID         int
	Queues      string
	Concurrency int
	Active      int
	StartedAt   int64
	LastBeat    int64
}

const workerTTL = 15 * time.Second

func (b *broker) writeWorker(ctx context.Context, w *workerInfo, now time.Time) error {
	pipe := b.rdb.TxPipeline()
	pipe.HSet(ctx, workerKey(w.ID), map[string]any{
		"id": w.ID, "host": w.Host, "pid": w.PID, "queues": w.Queues,
		"concurrency": w.Concurrency, "active": w.Active,
		"started_at": w.StartedAt, "last_beat": ms(now),
	})
	pipe.Expire(ctx, workerKey(w.ID), workerTTL)
	pipe.ZAdd(ctx, workersKey, redis.Z{Score: float64(ms(now)), Member: w.ID})
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("taskq: write worker info: %w", err)
	}
	return nil
}

func (b *broker) removeWorker(ctx context.Context, id string) error {
	pipe := b.rdb.TxPipeline()
	pipe.Del(ctx, workerKey(id))
	pipe.ZRem(ctx, workersKey, id)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("taskq: remove worker info: %w", err)
	}
	return nil
}
