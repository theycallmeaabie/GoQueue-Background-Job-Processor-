# GoQueue

A background job processor in Go — concurrent worker pool, priority scheduling, and automatic retries. No external dependencies.

## Features

- **Priority queue** — higher-priority jobs are always processed first
- **Worker pool** — configurable number of concurrent goroutines
- **Retry with linear backoff** — failed jobs are retried up to `MaxRetries` times, with delay growing per attempt
- **Graceful shutdown** — in-flight jobs finish; pending retries are cancelled cleanly via context

## Project Structure

```
goqueue/
├── main.go              # demo
└── queue/
    ├── job.go           # Job type and HandlerFunc
    ├── queue.go         # thread-safe priority queue (heap + sync.Cond)
    └── dispatcher.go    # worker pool and retry logic
```

## Quick Start

```go
d := queue.NewDispatcher(queue.Config{
    Workers:    4,
    RetryDelay: time.Second,
})
d.Start()
defer d.Stop()

job := queue.NewJob(
    "send-email",   // ID
    5,              // priority (higher = sooner)
    3,              // max retries
    payload,        // any value
    func(ctx context.Context, j *queue.Job) error {
        // do work
        return nil
    },
)

d.Submit(job)
```

## How It Works

```
Submit(job)
    │
    ▼
PriorityQueue (max-heap)
    │
    ▼  (highest priority first)
Worker goroutines ──► Handler(ctx, job)
                           │
                    error? ├── retries < max  → backoff → re-enqueue
                           └── retries == max → log permanent failure
```

### Priority Queue

Uses `container/heap` (max-heap). Jobs with a higher `Priority` integer are dequeued before lower-priority ones, regardless of submission order. Workers block via `sync.Cond` when the queue is empty — no busy-waiting.

### Retry Logic

On handler error, the job is re-enqueued after a delay:

```
delay = RetryDelay × attempt_number
```

The retry sleep respects context cancellation, so `Stop()` exits immediately without waiting for pending backoffs.

### Graceful Shutdown

`Stop()` cancels the shared context (signalling handlers to exit early), closes the queue (unblocking all waiting workers), then waits for all goroutines to finish.

## Configuration

| Field        | Type            | Description                                  |
|--------------|-----------------|----------------------------------------------|
| `Workers`    | `int`           | Number of concurrent worker goroutines        |
| `RetryDelay` | `time.Duration` | Base delay between retries (grows linearly)   |

```go
// Sensible defaults
cfg := queue.DefaultConfig() // Workers: 4, RetryDelay: 1s
```

## Running the Demo

```bash
go run .
```

The demo submits 12 jobs with random priorities (0–9) and a 30 % simulated failure rate, so you can observe priority ordering and retry behaviour in the logs.
