package queue

import (
	"context"
	"log"
	"sync"
	"time"
)

// Config holds the dispatcher settings.
type Config struct {
	Workers    int           // number of concurrent workers
	RetryDelay time.Duration // base delay between retries (grows linearly per attempt)
}

// DefaultConfig returns a production-ready default configuration.
func DefaultConfig() Config {
	return Config{
		Workers:    4,
		RetryDelay: time.Second,
	}
}

// Dispatcher owns the priority queue and the worker pool.
type Dispatcher struct {
	queue  *PriorityQueue
	cfg    Config
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

// NewDispatcher creates a Dispatcher. Call Start to begin processing.
func NewDispatcher(cfg Config) *Dispatcher {
	ctx, cancel := context.WithCancel(context.Background())
	return &Dispatcher{
		queue:  newPriorityQueue(),
		cfg:    cfg,
		ctx:    ctx,
		cancel: cancel,
	}
}

// Submit enqueues a job. Safe to call concurrently.
func (d *Dispatcher) Submit(job *Job) {
	d.queue.push(job)
}

// QueueLen returns the number of jobs currently waiting.
func (d *Dispatcher) QueueLen() int {
	return d.queue.Len()
}

// Start launches the worker goroutines.
func (d *Dispatcher) Start() {
	for i := range d.cfg.Workers {
		d.wg.Add(1)
		go d.runWorker(i)
	}
}

// Stop signals all workers to finish and waits for them to exit.
// In-flight handlers are given a chance to finish via context cancellation.
func (d *Dispatcher) Stop() {
	d.cancel()
	d.queue.close()
	d.wg.Wait()
}

// runWorker is the goroutine body for each worker.
func (d *Dispatcher) runWorker(id int) {
	defer d.wg.Done()
	for {
		job, ok := d.queue.pop()
		if !ok {
			return
		}
		d.process(id, job)
	}
}

// process executes a job and handles retry logic on failure.
func (d *Dispatcher) process(workerID int, job *Job) {
	if err := job.Handler(d.ctx, job); err != nil {
		if job.Retries < job.MaxRetries {
			job.Retries++
			// Linear backoff: delay grows with each attempt.
			delay := d.cfg.RetryDelay * time.Duration(job.Retries)
			log.Printf("[worker-%d] job %q failed (attempt %d/%d): %v — retrying in %s",
				workerID, job.ID, job.Retries, job.MaxRetries, err, delay)

			select {
			case <-time.After(delay):
				d.queue.push(job)
			case <-d.ctx.Done():
				log.Printf("[worker-%d] job %q retry cancelled (shutdown)", workerID, job.ID)
			}
			return
		}
		log.Printf("[worker-%d] job %q permanently failed after %d attempt(s): %v",
			workerID, job.ID, job.Retries+1, err)
		return
	}
	log.Printf("[worker-%d] job %q done (priority=%d)", workerID, job.ID, job.Priority)
}
