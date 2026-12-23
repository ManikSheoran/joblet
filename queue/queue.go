package main

import "sync"

type Job struct {
	ID string
}

type Queue struct {
	mu sync.Mutex
	q []Job
}

func (q *Queue) Enqueue(job Job) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.q = append(q.q, job)
}

func (q *Queue) TryDequeue() (Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.q) > 0 {
		job := q.q[0]
		q.q = q.q[1:]

		return job, true
	}

	return Job{}, false
}
