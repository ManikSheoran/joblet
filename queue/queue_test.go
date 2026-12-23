package main

import "testing"

func TestQueueFIFO(t *testing.T) {
	var q Queue
	if job, ok := q.TryDequeue(); job != (Job{}) || ok {
		t.Fatalf("dequeue from new queue = (%+v, %t), want (zero Job, false)", job, ok)
	}

	q.Enqueue(Job{ID: "A"})
	q.Enqueue(Job{ID: "B"})

	for _, want := range []Job{{ID: "A"}, {ID: "B"}} {
		if job, ok := q.TryDequeue(); job != want || !ok {
			t.Fatalf("dequeue = (%+v, %t), want (%+v, true)", job, ok, want)
		}
	}

	if job, ok := q.TryDequeue(); job != (Job{}) || ok {
		t.Fatalf("dequeue after removing all jobs = (%+v, %t), want (zero Job, false)", job, ok)
	}
}

func TestQueueConcurrentDequeue(t *testing.T) {
	var q Queue
	q.Enqueue(Job{ID: "A"})

	type result struct {
		job Job
		ok  bool
	}

	start := make(chan struct{})
	results := make(chan result, 2)

	for i := 0; i < 2; i++ {
		go func() {
			<-start
			job, ok := q.TryDequeue()
			results <- result{job: job, ok: ok}
		}()
	}

	close(start)
	first, second := <-results, <-results

	if first.ok == second.ok {
		t.Fatalf("expected exactly one successful dequeue, got %+v and %+v", first, second)
	}

	winner := first
	if second.ok {
		winner = second
	}
	if winner.job.ID != "A" {
		t.Fatalf("dequeued job %q, want A", winner.job.ID)
	}
}
