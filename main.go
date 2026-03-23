package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"time"

	"goqueue/queue"
)

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	d := queue.NewDispatcher(queue.Config{
		Workers:    3,
		RetryDelay: 200 * time.Millisecond,
	})
	d.Start()
	defer d.Stop()

	// Submit 12 jobs with varying priorities (0–9).
	// Higher priority jobs are dequeued first regardless of submission order.
	for i := 1; i <= 12; i++ {
		i := i
		priority := rand.Intn(10)
		job := queue.NewJob(
			fmt.Sprintf("job-%02d", i),
			priority,
			3, // up to 3 retries
			fmt.Sprintf("payload-%d", i),
			func(ctx context.Context, j *queue.Job) error {
				// Respect shutdown signal.
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}

				// Simulate a 30 % transient failure rate.
				if rand.Float32() < 0.3 {
					return errors.New("transient failure")
				}

				time.Sleep(60 * time.Millisecond) // simulate real work
				log.Printf("  └─ %s | priority=%-2d | %v",
					j.ID, j.Priority, j.Payload)
				return nil
			},
		)

		d.Submit(job)
		log.Printf("submitted %s (priority=%d, queue_len=%d)",
			job.ID, priority, d.QueueLen())
	}

	// Give workers enough time to drain the queue.
	time.Sleep(5 * time.Second)
	log.Println("shutting down...")
}
