package main

import "sync"

type Job struct {
	ID string
}

type Queue struct {
	mu    sync.Mutex
	q     []Job
	close bool
	ready *sync.Cond
}

func (q *Queue) Enqueue(job Job) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.close == false {
		q.q = append(q.q, job)
		if q.ready != nil {
			q.ready.Signal()
		}
	}
}

func (q *Queue) Dequeue() (Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.ready == nil {
		q.ready = sync.NewCond(&q.mu)
	}
	for len(q.q) == 0 && !q.close {
		q.ready.Wait()
	}

	if q.close {
		if len(q.q) > 0 {
			job := q.q[0]
			q.q = q.q[1:]

			return job, true
		}
		return Job{}, false
	}

	job := q.q[0]
	q.q = q.q[1:]

	return job, true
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

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.close = true
	if q.ready != nil {
		q.ready.Broadcast()
	}
}
