package taskq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestBroker spins up an in-process miniredis and a broker against it.
// All broker methods take explicit timestamps, so tests control the clock.
func newTestBroker(t *testing.T) (*broker, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return &broker{rdb: rdb}, mr
}

func newMsg(id, queue string) *taskMessage {
	return &taskMessage{
		ID:           id,
		Type:         "email.send",
		Payload:      []byte(`{"to":"a@example.com"}`),
		Queue:        queue,
		State:        StatePending,
		MaxRetry:     2,
		TimeoutMs:    60_000,
		RetentionSec: 3600,
		EnqueuedAt:   ms(time.Now()),
		ProcessAt:    ms(time.Now()),
	}
}

func TestEnqueueDequeueDone(t *testing.T) {
	b, mr := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	msg := newMsg("t1", "default")
	if err := b.enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if got, _ := mr.List(pendingKey("default")); len(got) != 1 || got[0] != "t1" {
		t.Fatalf("pending list = %v, want [t1]", got)
	}

	got, err := b.dequeue(ctx, []string{"default"}, 30*time.Second, now)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.ID != "t1" || got.State != StateActive {
		t.Fatalf("dequeued %+v, want active t1", got)
	}
	if string(got.Payload) != `{"to":"a@example.com"}` {
		t.Fatalf("payload = %q", got.Payload)
	}
	// Lease deadline recorded in the active set.
	score, err := b.rdb.ZScore(ctx, activeKey("default"), "t1").Result()
	if err != nil {
		t.Fatal(err)
	}
	if int64(score) != ms(now.Add(30*time.Second)) {
		t.Fatalf("lease score = %v, want %v", int64(score), ms(now.Add(30*time.Second)))
	}

	// Empty queue yields nil, nil.
	if again, err := b.dequeue(ctx, []string{"default"}, time.Second, now); err != nil || again != nil {
		t.Fatalf("dequeue on empty queue = %v, %v; want nil, nil", again, err)
	}

	got.StartedAt = ms(now)
	if err := b.done(ctx, got, now.Add(150*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, _ := b.rdb.ZCard(ctx, activeKey("default")).Result(); n != 0 {
		t.Fatalf("active set not empty after done")
	}
	if v, _ := b.rdb.Get(ctx, processedKey("default")).Result(); v != "1" {
		t.Fatalf("processed = %q, want 1", v)
	}
	if v, _ := b.rdb.Get(ctx, durationSumKey("default")).Result(); v != "150" {
		t.Fatalf("duration sum = %q, want 150", v)
	}
	// Retention: hash still there, marked done, with a TTL.
	final, err := b.getTask(ctx, "t1")
	if err != nil || final == nil || final.State != StateDone {
		t.Fatalf("task after done = %+v, %v; want state done", final, err)
	}
	if ttl := mr.TTL(taskKey("t1")); ttl <= 0 {
		t.Fatalf("task hash has no TTL after done, got %v", ttl)
	}
}

func TestDoneWithoutRetentionDeletesHash(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	msg := newMsg("t1", "default")
	msg.RetentionSec = 0
	if err := b.enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}
	got, err := b.dequeue(ctx, []string{"default"}, time.Second, time.Now())
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if err := b.done(ctx, got, time.Now()); err != nil {
		t.Fatal(err)
	}
	if final, _ := b.getTask(ctx, "t1"); final != nil {
		t.Fatalf("task hash still exists with zero retention: %+v", final)
	}
}

func TestScheduledPromotion(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	msg := newMsg("t1", "default")
	msg.State = StateScheduled
	msg.ProcessAt = ms(now.Add(time.Hour))
	if err := b.enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}

	// Not due yet.
	if n, err := b.promote(ctx, "default", now); err != nil || n != 0 {
		t.Fatalf("promote before due = %d, %v; want 0, nil", n, err)
	}
	if got, _ := b.dequeue(ctx, []string{"default"}, time.Second, now); got != nil {
		t.Fatalf("dequeued scheduled task before its time: %+v", got)
	}

	// Due: promoted into pending, then dequeueable.
	if n, err := b.promote(ctx, "default", now.Add(time.Hour+time.Second)); err != nil || n != 1 {
		t.Fatalf("promote after due = %d, %v; want 1, nil", n, err)
	}
	got, err := b.dequeue(ctx, []string{"default"}, time.Second, now)
	if err != nil || got == nil || got.ID != "t1" {
		t.Fatalf("dequeue after promotion = %+v, %v", got, err)
	}
}

func TestRetryFlowUntilDead(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	msg := newMsg("t1", "default")
	msg.MaxRetry = 1
	if err := b.enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}

	// Attempt 1 fails -> retry set.
	got, _ := b.dequeue(ctx, []string{"default"}, time.Second, now)
	retryAt := now.Add(5 * time.Second)
	if err := b.retry(ctx, got, retryAt, "boom", now); err != nil {
		t.Fatal(err)
	}
	after, _ := b.getTask(ctx, "t1")
	if after.State != StateRetry || after.Retried != 1 || after.LastError != "boom" {
		t.Fatalf("after retry: %+v", after)
	}
	if v, _ := b.rdb.Get(ctx, failedKey("default")).Result(); v != "1" {
		t.Fatalf("failed counter = %q, want 1", v)
	}

	// Retry due -> promoted -> attempt 2 fails -> dead (MaxRetry=1).
	if n, _ := b.promote(ctx, "default", retryAt.Add(time.Second)); n != 1 {
		t.Fatalf("retry not promoted")
	}
	got, _ = b.dequeue(ctx, []string{"default"}, time.Second, now)
	if got.Retried != 1 {
		t.Fatalf("retried = %d, want 1", got.Retried)
	}
	if err := b.kill(ctx, got, "boom again", now); err != nil {
		t.Fatal(err)
	}
	dead, _ := b.getTask(ctx, "t1")
	if dead.State != StateDead || dead.LastError != "boom again" || dead.DeadAt == 0 {
		t.Fatalf("after kill: %+v", dead)
	}
	if n, _ := b.rdb.ZCard(ctx, deadKey("default")).Result(); n != 1 {
		t.Fatalf("dead set size = %d, want 1", n)
	}
	if n, _ := b.rdb.ZCard(ctx, activeKey("default")).Result(); n != 0 {
		t.Fatalf("active set not cleaned up")
	}
}

func TestReclaimExpiredLeaseRequeues(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	if err := b.enqueue(ctx, newMsg("t1", "default")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.dequeue(ctx, []string{"default"}, 10*time.Second, now); err != nil {
		t.Fatal(err)
	}

	// Lease still valid: nothing reclaimed.
	requeued, killed, err := b.reclaim(ctx, "default", now.Add(5*time.Second))
	if err != nil || requeued != 0 || killed != 0 {
		t.Fatalf("reclaim before expiry = %d, %d, %v", requeued, killed, err)
	}

	// Lease expired: requeued as pending, expiry counted as failed attempt.
	requeued, killed, err = b.reclaim(ctx, "default", now.Add(11*time.Second))
	if err != nil || requeued != 1 || killed != 0 {
		t.Fatalf("reclaim after expiry = %d, %d, %v; want 1, 0", requeued, killed, err)
	}
	after, _ := b.getTask(ctx, "t1")
	if after.State != StatePending || after.Retried != 1 {
		t.Fatalf("after reclaim: %+v", after)
	}
}

func TestReclaimExhaustedRetriesKills(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	msg := newMsg("t1", "default")
	msg.MaxRetry = 0 // no retries allowed
	if err := b.enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if _, err := b.dequeue(ctx, []string{"default"}, time.Second, now); err != nil {
		t.Fatal(err)
	}
	requeued, killed, err := b.reclaim(ctx, "default", now.Add(2*time.Second))
	if err != nil || requeued != 0 || killed != 1 {
		t.Fatalf("reclaim = %d, %d, %v; want 0, 1", requeued, killed, err)
	}
	after, _ := b.getTask(ctx, "t1")
	if after.State != StateDead {
		t.Fatalf("state = %q, want dead", after.State)
	}
}

func TestExtendLeases(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	if err := b.enqueue(ctx, newMsg("t1", "default")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.dequeue(ctx, []string{"default"}, 10*time.Second, now); err != nil {
		t.Fatal(err)
	}
	newDeadline := now.Add(40 * time.Second)
	if err := b.extendLeases(ctx, "default", []string{"t1"}, newDeadline); err != nil {
		t.Fatal(err)
	}
	score, _ := b.rdb.ZScore(ctx, activeKey("default"), "t1").Result()
	if int64(score) != ms(newDeadline) {
		t.Fatalf("lease = %v, want %v", int64(score), ms(newDeadline))
	}
	// ZADD XX: a task no longer active must not be resurrected.
	if err := b.extendLeases(ctx, "default", []string{"ghost"}, newDeadline); err != nil {
		t.Fatal(err)
	}
	if err := b.rdb.ZScore(ctx, activeKey("default"), "ghost").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("ghost task was added to active set")
	}
}

func TestRetryDeadAndDeleteDead(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	for _, id := range []string{"t1", "t2"} {
		msg := newMsg(id, "default")
		if err := b.enqueue(ctx, msg); err != nil {
			t.Fatal(err)
		}
		got, _ := b.dequeue(ctx, []string{"default"}, time.Second, now)
		if err := b.kill(ctx, got, "kaputt", now); err != nil {
			t.Fatal(err)
		}
	}

	// Manual retry: back to pending with a fresh retry budget.
	if err := b.retryDead(ctx, "default", "t1"); err != nil {
		t.Fatal(err)
	}
	after, _ := b.getTask(ctx, "t1")
	if after.State != StatePending || after.Retried != 0 {
		t.Fatalf("after retryDead: %+v", after)
	}
	if got, _ := b.rdb.LRange(ctx, pendingKey("default"), 0, -1).Result(); len(got) != 1 || got[0] != "t1" {
		t.Fatalf("pending = %v, want [t1]", got)
	}

	// Delete removes set entry and hash.
	if err := b.deleteDead(ctx, "default", "t2"); err != nil {
		t.Fatal(err)
	}
	if msg, _ := b.getTask(ctx, "t2"); msg != nil {
		t.Fatalf("t2 hash still exists after delete")
	}

	// Both again: not found.
	if err := b.retryDead(ctx, "default", "t2"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("retryDead on missing = %v, want ErrTaskNotFound", err)
	}
	if err := b.deleteDead(ctx, "default", "t2"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("deleteDead on missing = %v, want ErrTaskNotFound", err)
	}
}

func TestDequeuePriorityOrder(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	now := time.Now()

	for i, q := range []string{"low", "critical"} {
		msg := newMsg([]string{"tlow", "tcrit"}[i], q)
		if err := b.enqueue(ctx, msg); err != nil {
			t.Fatal(err)
		}
	}
	// The queue order given to dequeue is honored.
	got, err := b.dequeue(ctx, []string{"critical", "low"}, time.Second, now)
	if err != nil || got == nil || got.ID != "tcrit" {
		t.Fatalf("dequeue = %+v, %v; want tcrit first", got, err)
	}
	got, err = b.dequeue(ctx, []string{"critical", "low"}, time.Second, now)
	if err != nil || got == nil || got.ID != "tlow" {
		t.Fatalf("dequeue = %+v, %v; want tlow after critical drained", got, err)
	}
}
