package taskq

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// Task states as stored in the task hash.
const (
	StatePending   = "pending"
	StateScheduled = "scheduled"
	StateRetry     = "retry"
	StateActive    = "active"
	StateDone      = "done"
	StateDead      = "dead"
)

// SkipRetry can be returned (or wrapped) by a handler to send the task
// straight to the dead-letter queue, bypassing remaining retries.
var SkipRetry = errors.New("taskq: skip retry")

// ErrTaskNotFound is returned when a task ID cannot be resolved, e.g. when
// retrying or deleting a dead task that no longer exists.
var ErrTaskNotFound = errors.New("taskq: task not found")

// Task is a unit of work: a type name that selects the handler and an
// opaque payload (typically JSON).
type Task struct {
	// Type routes the task to the handler registered for the same name,
	// e.g. "email.send".
	Type string
	// Payload is passed to the handler untouched.
	Payload []byte

	opts []Option
}

// NewTask creates a task. Options given here can be overridden per call to
// Client.Enqueue.
func NewTask(typ string, payload []byte, opts ...Option) *Task {
	return &Task{Type: typ, Payload: payload, opts: opts}
}

// ActiveTask is the handler-side view of a task being processed.
type ActiveTask struct {
	ID      string
	Type    string
	Queue   string
	Payload []byte
	// Retried is the number of previously failed attempts.
	Retried  int
	MaxRetry int
}

// TaskInfo is a read-only snapshot of a task's stored state, as returned by
// Client.Enqueue and the Inspector.
type TaskInfo struct {
	ID          string
	Type        string
	Queue       string
	State       string
	Payload     []byte
	Retried     int
	MaxRetry    int
	Timeout     time.Duration
	LastError   string
	EnqueuedAt  time.Time
	ProcessAt   time.Time
	StartedAt   time.Time
	CompletedAt time.Time
	DeadAt      time.Time
}

// Duration returns the handler runtime for completed tasks, or the time
// spent running so far for active ones. Zero if the task never started.
func (t *TaskInfo) Duration() time.Duration {
	if t.StartedAt.IsZero() {
		return 0
	}
	if !t.CompletedAt.IsZero() {
		return t.CompletedAt.Sub(t.StartedAt)
	}
	if t.State == StateActive {
		return time.Since(t.StartedAt)
	}
	return 0
}

// options holds resolved per-task settings.
type options struct {
	queue     string
	maxRetry  int
	timeout   time.Duration
	processAt time.Time
	retention time.Duration
}

func defaultOptions() options {
	return options{
		queue:     "default",
		maxRetry:  5,
		timeout:   30 * time.Minute,
		retention: 2 * time.Hour,
	}
}

// Option configures a task at creation or enqueue time.
type Option func(*options) error

// Queue routes the task to the named queue (default "default").
func Queue(name string) Option {
	return func(o *options) error {
		if name == "" {
			return errors.New("taskq: queue name must not be empty")
		}
		o.queue = name
		return nil
	}
}

// MaxRetry sets how many times a failed task is retried before it is moved
// to the dead-letter queue (default 5). 0 means no retries.
func MaxRetry(n int) Option {
	return func(o *options) error {
		if n < 0 {
			return fmt.Errorf("taskq: MaxRetry must be >= 0, got %d", n)
		}
		o.maxRetry = n
		return nil
	}
}

// Timeout limits how long a single handler invocation may run (default
// 30m). On expiry the handler context is cancelled and the attempt counts
// as failed.
func Timeout(d time.Duration) Option {
	return func(o *options) error {
		if d <= 0 {
			return fmt.Errorf("taskq: Timeout must be > 0, got %v", d)
		}
		o.timeout = d
		return nil
	}
}

// ProcessAt delays the task until the given time.
func ProcessAt(t time.Time) Option {
	return func(o *options) error {
		o.processAt = t
		return nil
	}
}

// ProcessIn delays the task by the given duration.
func ProcessIn(d time.Duration) Option {
	return func(o *options) error {
		o.processAt = time.Now().Add(d)
		return nil
	}
}

// Retention sets how long a completed task's metadata is kept for
// inspection before the hash expires (default 2h). 0 deletes it
// immediately on completion. Dead tasks are always kept until manually
// deleted.
func Retention(d time.Duration) Option {
	return func(o *options) error {
		if d < 0 {
			return fmt.Errorf("taskq: Retention must be >= 0, got %v", d)
		}
		o.retention = d
		return nil
	}
}

// newID returns a 32-char random hex task ID.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand never fails on supported platforms; if it does,
		// something is deeply wrong with the host.
		panic("taskq: crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
