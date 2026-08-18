// Package taskq is a lightweight, Redis-protocol-backed job queue for Go.
//
// It is designed as a simple alternative to heavyweight message brokers
// (RabbitMQ, Celery, ...) for small to medium projects. The only external
// dependency is a Redis-protocol-compatible store; Valkey is the recommended
// default, Redis works identically. Only core commands that exist in both
// Valkey and Redis are used (lists, sorted sets, hashes, EVAL) — no
// Redis-8-exclusive features.
//
// # Semantics
//
// TaskQ provides at-least-once delivery. A task that was picked up by a
// worker which then crashes or hangs is re-delivered after its lease
// expires. Handlers must therefore be idempotent, or tolerate the rare
// duplicate execution.
//
// # Data model
//
// We deliberately use Lists + Sorted Sets + Hashes instead of Redis
// Streams. Rationale:
//
//   - Streams with consumer groups (XADD/XREADGROUP/XAUTOCLAIM) offer
//     at-least-once semantics too, but they cannot express *delayed*
//     delivery or *priority-weighted* fetching natively — both would need a
//     ZSET side-structure anyway, at which point Streams only add moving
//     parts (PEL management, consumer-group bookkeeping, XAUTOCLAIM tuning)
//     without removing any.
//   - Lists give O(1) push/pop FIFO semantics; a ZSET keyed by timestamp is
//     the canonical, easily inspectable representation for "run at time X"
//     (delayed jobs, retries, leases); a Hash per task keeps metadata
//     mutable and individually TTL-able.
//   - Every state transition is a small Lua script, so each transition is
//     atomic — a task ID is always in exactly one place.
//
// All keys share the "taskq:" prefix:
//
//	taskq:q:{queue}:pending    LIST   task IDs ready to run (LPUSH producer side, RPOP worker side → FIFO)
//	taskq:q:{queue}:scheduled  ZSET   member=task ID, score=process-at (unix ms) — delayed jobs
//	taskq:q:{queue}:retry      ZSET   member=task ID, score=next-retry-at (unix ms)
//	taskq:q:{queue}:active     ZSET   member=task ID, score=lease deadline (unix ms); heartbeat extends the score
//	taskq:q:{queue}:dead       ZSET   member=task ID, score=death time (unix ms) — the dead-letter queue
//	taskq:q:{queue}:processed  STRING counter of successfully processed tasks
//	taskq:q:{queue}:failed     STRING counter of failed attempts (retries + deaths)
//	taskq:q:{queue}:dur:sum    STRING sum of handler durations in ms (for avg latency)
//	taskq:q:{queue}:dur:cnt    STRING count of measured durations
//	taskq:task:{id}            HASH   task metadata: type, payload, queue, state, retried, max_retry, ...
//	taskq:queues               SET    all queue names ever seen
//	taskq:workers              ZSET   member=worker ID, score=last heartbeat (unix ms)
//	taskq:worker:{id}          HASH   worker info (host, pid, queues, concurrency, active), TTL'd
//	taskq:recent               LIST   recently enqueued task IDs (capped), feeds the dashboard job list
//
// Task lifecycle:
//
//	               enqueue                     dequeue (lua)
//	ProcessAt set ────────► scheduled ──┐   ┌────────────────► active ──► done (hash TTL'd or deleted)
//	                                    ├─► pending ◄─┐          │
//	immediate ──────────────────────────┘             │ promote  ├─ handler error / timeout / lease expiry
//	                                                  ├──────── retry (backoff)      │
//	                                                  │                              ▼
//	                                                  └── manual retry ◄─────────── dead (after MaxRetry)
package taskq
