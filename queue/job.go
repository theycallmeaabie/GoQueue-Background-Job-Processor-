package queue

import (
	"context"
	"time"
)

// HandlerFunc is the function a worker calls to process a job.
type HandlerFunc func(ctx context.Context, job *Job) error

// Job is a single unit of work submitted to the dispatcher.
type Job struct {
	ID         string
	Priority   int // higher value = processed first
	MaxRetries int
	Retries    int
	Payload    any
	Handler    HandlerFunc
	CreatedAt  time.Time
}

// NewJob constructs a Job ready for submission.
func NewJob(id string, priority, maxRetries int, payload any, handler HandlerFunc) *Job {
	return &Job{
		ID:         id,
		Priority:   priority,
		MaxRetries: maxRetries,
		Payload:    payload,
		Handler:    handler,
		CreatedAt:  time.Now(),
	}
}
