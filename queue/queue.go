package queue

import (
	"container/heap"
	"sync"
)

// jobHeap implements heap.Interface, ordered by descending Priority (max-heap).
type jobHeap []*Job

func (h jobHeap) Len() int           { return len(h) }
func (h jobHeap) Less(i, j int) bool { return h[i].Priority > h[j].Priority }
func (h jobHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *jobHeap) Push(x any) { *h = append(*h, x.(*Job)) }
func (h *jobHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil // avoid memory leak
	*h = old[:n-1]
	return x
}

// PriorityQueue is a thread-safe, blocking priority queue backed by a heap.
type PriorityQueue struct {
	items  jobHeap
	mu     sync.Mutex
	cond   *sync.Cond
	closed bool
}

func newPriorityQueue() *PriorityQueue {
	pq := &PriorityQueue{}
	pq.cond = sync.NewCond(&pq.mu)
	heap.Init(&pq.items)
	return pq
}

// push enqueues a job and wakes one waiting worker.
func (pq *PriorityQueue) push(job *Job) {
	pq.mu.Lock()
	heap.Push(&pq.items, job)
	pq.cond.Signal()
	pq.mu.Unlock()
}

// pop blocks until a job is available or the queue is closed.
// Returns (job, true) on success, or (nil, false) when closed and empty.
func (pq *PriorityQueue) pop() (*Job, bool) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	for pq.items.Len() == 0 {
		if pq.closed {
			return nil, false
		}
		pq.cond.Wait()
	}
	return heap.Pop(&pq.items).(*Job), true
}

// close marks the queue as closed and wakes all blocked workers.
func (pq *PriorityQueue) close() {
	pq.mu.Lock()
	pq.closed = true
	pq.cond.Broadcast()
	pq.mu.Unlock()
}

// Len returns the current number of pending jobs.
func (pq *PriorityQueue) Len() int {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	return pq.items.Len()
}
