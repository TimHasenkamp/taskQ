package taskq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// Handler processes one task. Returning nil acknowledges the task;
// returning an error schedules a retry (or moves the task to the
// dead-letter queue once MaxRetry is exhausted, or immediately if the error
// wraps SkipRetry). The context carries the task timeout and is cancelled
// when the server gives up waiting during shutdown.
type Handler func(ctx context.Context, task *ActiveTask) error

// ServerConfig tunes a worker server. The zero value is usable.
type ServerConfig struct {
	// Concurrency is the number of concurrent worker goroutines
	// (default: runtime.NumCPU()).
	Concurrency int

	// Queues maps queue names to fetch weights. A queue with weight 6 is
	// polled first roughly 6x as often as a queue with weight 1, but lower
	// weighted queues are never starved (weighted sampling, not strict
	// priority). Default: {"default": 1}.
	Queues map[string]int

	// ShutdownTimeout is how long Run waits for in-flight tasks after the
	// context is cancelled before abandoning them (default 30s). Abandoned
	// tasks are re-delivered after their lease expires.
	ShutdownTimeout time.Duration

	// RetryDelayFunc computes retry delays (default: DefaultRetryDelay,
	// exponential backoff with jitter).
	RetryDelayFunc RetryDelayFunc

	// PollInterval is the sleep between fetch attempts when all queues are
	// empty, and the cadence of the delayed-task promoter (default 500ms).
	PollInterval time.Duration

	// LeaseDuration is how long a dequeued task may go without a heartbeat
	// before it is considered abandoned and re-queued (default 30s).
	// Heartbeats run automatically at LeaseDuration/3.
	LeaseDuration time.Duration

	// Logger receives structured logs (default: slog.Default()).
	Logger *slog.Logger
}

func (c *ServerConfig) withDefaults() ServerConfig {
	out := *c
	if out.Concurrency <= 0 {
		out.Concurrency = runtime.NumCPU()
	}
	if len(out.Queues) == 0 {
		out.Queues = map[string]int{"default": 1}
	}
	if out.ShutdownTimeout <= 0 {
		out.ShutdownTimeout = 30 * time.Second
	}
	if out.RetryDelayFunc == nil {
		out.RetryDelayFunc = DefaultRetryDelay
	}
	if out.PollInterval <= 0 {
		out.PollInterval = 500 * time.Millisecond
	}
	if out.LeaseDuration < time.Second {
		out.LeaseDuration = 30 * time.Second
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	return out
}

// Server fetches tasks and dispatches them to registered handlers.
type Server struct {
	broker *broker
	cfg    ServerConfig
	log    *slog.Logger
	id     string

	mu       sync.RWMutex
	handlers map[string]Handler
	running  bool

	inflight inflightSet
}

// NewServer creates a worker server. Register handlers with HandleFunc,
// then call Run.
func NewServer(cfg RedisConfig, scfg ServerConfig) (*Server, error) {
	rdb, err := cfg.client()
	if err != nil {
		return nil, err
	}
	resolved := scfg.withDefaults()
	for q, w := range resolved.Queues {
		if q == "" {
			return nil, errors.New("taskq: queue name must not be empty")
		}
		if w <= 0 {
			return nil, fmt.Errorf("taskq: queue %q must have weight > 0, got %d", q, w)
		}
	}
	host, _ := os.Hostname()
	return &Server{
		broker:   &broker{rdb: rdb},
		cfg:      resolved,
		log:      resolved.Logger.With("component", "taskq"),
		id:       fmt.Sprintf("%s:%d:%s", host, os.Getpid(), newID()[:8]),
		handlers: make(map[string]Handler),
		inflight: inflightSet{tasks: make(map[string]string)},
	}, nil
}

// HandleFunc registers the handler for a task type. It must be called
// before Run and panics on duplicate registration (like http.ServeMux).
func (s *Server) HandleFunc(taskType string, h Handler) {
	if taskType == "" || h == nil {
		panic("taskq: HandleFunc requires a non-empty type and a non-nil handler")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		panic("taskq: HandleFunc called after Run")
	}
	if _, dup := s.handlers[taskType]; dup {
		panic(fmt.Sprintf("taskq: duplicate handler registration for %q", taskType))
	}
	s.handlers[taskType] = h
}

func (s *Server) handler(taskType string) Handler {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.handlers[taskType]
}

// Run starts processing and blocks until ctx is cancelled, then shuts down
// gracefully: fetching stops, in-flight tasks get up to ShutdownTimeout to
// finish, anything still running is abandoned (its lease expires and it is
// re-delivered elsewhere). Wire ctx to SIGINT/SIGTERM via
// signal.NotifyContext for clean systemd/Kubernetes behavior.
func (s *Server) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return errors.New("taskq: server is already running")
	}
	s.running = true
	s.mu.Unlock()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := s.broker.rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("taskq: backend unreachable: %w", err)
	}

	queues, weights := queueSlices(s.cfg.Queues)
	s.log.Info("server starting",
		"worker_id", s.id,
		"concurrency", s.cfg.Concurrency,
		"queues", strings.Join(queues, ","))

	// fetchCtx stops fetching/housekeeping on shutdown; handlerCtx is the
	// base context of running handlers and is only cancelled when the
	// shutdown timeout expires (hard abandon).
	fetchCtx, stopFetch := context.WithCancel(context.Background())
	handlerCtx, hardCancel := context.WithCancel(context.Background())
	defer hardCancel()
	defer stopFetch()

	var wg sync.WaitGroup
	for i := 0; i < s.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.workerLoop(fetchCtx, handlerCtx, queues, weights)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.housekeepingLoop(fetchCtx, queues)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.heartbeatLoop(fetchCtx, queues)
	}()

	<-ctx.Done()
	s.log.Info("shutdown: waiting for in-flight tasks", "timeout", s.cfg.ShutdownTimeout)
	stopFetch()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		s.log.Info("shutdown complete")
	case <-time.After(s.cfg.ShutdownTimeout):
		s.log.Warn("shutdown timeout exceeded; abandoning tasks (they will be re-delivered after lease expiry)")
		hardCancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.broker.removeWorker(cleanupCtx, s.id); err != nil {
		s.log.Warn("failed to deregister worker", "error", err)
	}
	return s.broker.rdb.Close()
}

func (s *Server) workerLoop(fetchCtx, handlerCtx context.Context, queues []string, weights []int) {
	rng := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	for {
		if fetchCtx.Err() != nil {
			return
		}
		order := weightedOrder(rng, queues, weights)
		msg, err := s.broker.dequeue(fetchCtx, order, s.cfg.LeaseDuration, time.Now())
		if err != nil {
			if fetchCtx.Err() != nil {
				return
			}
			s.log.Error("dequeue failed", "error", err)
			s.sleep(fetchCtx, time.Second)
			continue
		}
		if msg == nil {
			// All queues empty; back off briefly with jitter so a fleet of
			// idle workers doesn't poll in lockstep.
			s.sleep(fetchCtx, s.cfg.PollInterval+time.Duration(rng.Int64N(int64(s.cfg.PollInterval)/2+1)))
			continue
		}
		s.process(handlerCtx, msg)
	}
}

// process runs one task through its handler and acknowledges the outcome.
func (s *Server) process(handlerCtx context.Context, msg *taskMessage) {
	s.inflight.add(msg.ID, msg.Queue)
	defer s.inflight.remove(msg.ID)

	log := s.log.With("task_id", msg.ID, "type", msg.Type, "queue", msg.Queue, "retried", msg.Retried)

	timeout := time.Duration(msg.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	ctx, cancel := context.WithTimeout(handlerCtx, timeout)
	defer cancel()

	start := time.Now()
	err := s.invoke(ctx, msg)
	took := time.Since(start)

	// Acknowledgement must not depend on the (possibly cancelled) handler
	// context, otherwise shutdown would lose the result of finished work.
	ackCtx, ackCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer ackCancel()

	if err == nil {
		if derr := s.broker.done(ackCtx, msg, time.Now()); derr != nil {
			log.Error("failed to ack completed task", "error", derr)
			return
		}
		log.Info("task done", "took", took)
		return
	}

	if errors.Is(err, SkipRetry) || msg.Retried >= msg.MaxRetry {
		if kerr := s.broker.kill(ackCtx, msg, err.Error(), time.Now()); kerr != nil {
			log.Error("failed to move task to dead-letter queue", "error", kerr)
			return
		}
		log.Error("task dead", "error", err, "max_retry", msg.MaxRetry, "took", took)
		return
	}

	delay := s.cfg.RetryDelayFunc(msg.Retried, err, msg.activeTask())
	if delay < 0 {
		delay = 0
	}
	if rerr := s.broker.retry(ackCtx, msg, time.Now().Add(delay), err.Error(), time.Now()); rerr != nil {
		log.Error("failed to schedule retry", "error", rerr)
		return
	}
	log.Warn("task failed, retrying", "error", err, "retry_in", delay, "attempt", msg.Retried+1, "max_retry", msg.MaxRetry, "took", took)
}

// invoke runs the handler with panic recovery. If the handler ignores its
// context and outlives the timeout, invoke returns anyway (the goroutine is
// abandoned and logged); the lease stops being extended, so the task is
// eventually re-delivered — at-least-once semantics.
func (s *Server) invoke(ctx context.Context, msg *taskMessage) error {
	h := s.handler(msg.Type)
	if h == nil {
		return fmt.Errorf("no handler registered for task type %q", msg.Type)
	}
	result := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- fmt.Errorf("handler panic: %v", r)
			}
		}()
		result <- h(ctx, msg.activeTask())
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// Give the handler a moment to observe cancellation and return a
		// more specific error before we abandon it.
		select {
		case err := <-result:
			return err
		case <-time.After(time.Second):
			s.log.Warn("handler did not return after context cancellation; abandoning goroutine",
				"task_id", msg.ID, "type", msg.Type)
			return fmt.Errorf("task timeout: %w", ctx.Err())
		}
	}
}

// housekeepingLoop promotes due scheduled/retry tasks into pending and
// reclaims tasks whose lease expired. Every server instance runs this; the
// Lua scripts make concurrent housekeeping safe.
func (s *Server) housekeepingLoop(ctx context.Context, queues []string) {
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		now := time.Now()
		for _, q := range queues {
			if _, err := s.broker.promote(ctx, q, now); err != nil && ctx.Err() == nil {
				s.log.Error("promoting delayed tasks failed", "queue", q, "error", err)
			}
			requeued, killed, err := s.broker.reclaim(ctx, q, now)
			if err != nil && ctx.Err() == nil {
				s.log.Error("reclaiming expired leases failed", "queue", q, "error", err)
			}
			if requeued > 0 || killed > 0 {
				s.log.Warn("reclaimed tasks with expired leases", "queue", q, "requeued", requeued, "dead", killed)
			}
		}
	}
}

// heartbeatLoop advertises this worker and extends the leases of its
// in-flight tasks.
func (s *Server) heartbeatLoop(ctx context.Context, queues []string) {
	interval := s.cfg.LeaseDuration / 3
	beat := func() {
		hbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		now := time.Now()
		byQueue := s.inflight.byQueue()
		host, _ := os.Hostname()
		err := s.broker.writeWorker(hbCtx, &workerInfo{
			ID: s.id, Host: host, PID: os.Getpid(),
			Queues: strings.Join(queues, ","), Concurrency: s.cfg.Concurrency,
			Active: s.inflight.count(), StartedAt: ms(s.startedAt()), LastBeat: ms(now),
		}, now)
		if err != nil {
			s.log.Warn("worker heartbeat failed", "error", err)
		}
		deadline := now.Add(s.cfg.LeaseDuration)
		for q, ids := range byQueue {
			if err := s.broker.extendLeases(hbCtx, q, ids, deadline); err != nil {
				s.log.Warn("lease extension failed", "queue", q, "error", err)
			}
		}
	}
	beat()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// One final beat so "active" counts stay accurate while
			// in-flight tasks drain during shutdown.
			beat()
			return
		case <-ticker.C:
			beat()
		}
	}
}

var processStart = time.Now()

func (s *Server) startedAt() time.Time { return processStart }

// queueSlices returns queue names (sorted for determinism) and their
// weights.
func queueSlices(m map[string]int) ([]string, []int) {
	names := make([]string, 0, len(m))
	for q := range m {
		names = append(names, q)
	}
	sort.Strings(names)
	weights := make([]int, len(names))
	for i, q := range names {
		weights[i] = m[q]
	}
	return names, weights
}

// weightedOrder returns a fetch order over queues: each position is drawn
// proportional to the remaining queues' weights (weighted sampling without
// replacement). High-weight queues are usually polled first, but every
// queue reaches the front sometimes, so none starves.
func weightedOrder(rng *rand.Rand, queues []string, weights []int) []string {
	if len(queues) == 1 {
		return queues
	}
	names := append([]string(nil), queues...)
	w := append([]int(nil), weights...)
	order := make([]string, 0, len(names))
	for len(names) > 0 {
		total := 0
		for _, x := range w {
			total += x
		}
		pick := rng.IntN(total)
		idx := 0
		for i, x := range w {
			if pick < x {
				idx = i
				break
			}
			pick -= x
		}
		order = append(order, names[idx])
		names = append(names[:idx], names[idx+1:]...)
		w = append(w[:idx], w[idx+1:]...)
	}
	return order
}

// sleep waits for d or until ctx is cancelled.
func (s *Server) sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// inflightSet tracks tasks currently being processed by this server, keyed
// by task ID with the queue as value (for lease extension).
type inflightSet struct {
	mu    sync.Mutex
	tasks map[string]string
}

func (f *inflightSet) add(id, queue string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tasks[id] = queue
}

func (f *inflightSet) remove(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tasks, id)
}

func (f *inflightSet) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.tasks)
}

func (f *inflightSet) byQueue() map[string][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][]string)
	for id, q := range f.tasks {
		out[q] = append(out[q], id)
	}
	return out
}
