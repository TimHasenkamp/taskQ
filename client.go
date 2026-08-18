package taskq

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Client enqueues tasks. It is safe for concurrent use and should be shared
// and reused.
type Client struct {
	broker *broker
}

// NewClient connects to the backend described by cfg.
func NewClient(cfg RedisConfig) (*Client, error) {
	rdb, err := cfg.client()
	if err != nil {
		return nil, err
	}
	return &Client{broker: &broker{rdb: rdb}}, nil
}

// Close releases the underlying connection pool.
func (c *Client) Close() error {
	return c.broker.rdb.Close()
}

// Ping verifies connectivity to the backend.
func (c *Client) Ping(ctx context.Context) error {
	if err := c.broker.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("taskq: backend unreachable: %w", err)
	}
	return nil
}

// Enqueue stores the task and makes it available to workers — immediately,
// or at the time given via ProcessAt/ProcessIn. Options passed here
// override options set on the task itself.
func (c *Client) Enqueue(ctx context.Context, task *Task, opts ...Option) (*TaskInfo, error) {
	if task == nil {
		return nil, errors.New("taskq: task must not be nil")
	}
	if task.Type == "" {
		return nil, errors.New("taskq: task type must not be empty")
	}
	o := defaultOptions()
	for _, opt := range append(append([]Option{}, task.opts...), opts...) {
		if err := opt(&o); err != nil {
			return nil, err
		}
	}

	now := time.Now()
	msg := &taskMessage{
		ID:           newID(),
		Type:         task.Type,
		Payload:      task.Payload,
		Queue:        o.queue,
		State:        StatePending,
		MaxRetry:     o.maxRetry,
		TimeoutMs:    o.timeout.Milliseconds(),
		RetentionSec: int64(o.retention.Seconds()),
		EnqueuedAt:   ms(now),
		ProcessAt:    ms(now),
	}
	if o.processAt.After(now) {
		msg.State = StateScheduled
		msg.ProcessAt = ms(o.processAt)
	}
	if err := c.broker.enqueue(ctx, msg); err != nil {
		return nil, err
	}
	return msg.taskInfo(), nil
}
