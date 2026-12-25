package main

import (
	"testing"
	"testing/synctest"
)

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

func TestDrainOnClose(t *testing.T) {
	var q Queue

	q.Enqueue(Job{ID: "A"})
	q.Enqueue(Job{ID: "B"})

	q.Close()
	q.Enqueue(Job{ID: "C"})

	job1, _ := q.TryDequeue()
	job2, _ := q.TryDequeue()
	_, ok3 := q.TryDequeue()

	if job1.ID != "A" || job2.ID != "B" || ok3 {
		t.Fatalf("Drainage wrong")
	}
}

func TestQueueConcurrentCloseAndEnqueue(t *testing.T) {
	var q Queue
	racingJob := Job{ID: "racing"}
	done := make(chan struct{})

	go func() {
		q.Enqueue(racingJob)
		close(done)
	}()

	q.Close()
	<-done

	q.Enqueue(Job{ID: "after close"})

	job, ok := q.TryDequeue()
	if ok {
		if job != racingJob {
			t.Fatalf("dequeued %+v, want only the job that raced with Close", job)
		}
		job, ok = q.TryDequeue()
	}
	if job != (Job{}) || ok {
		t.Fatalf("dequeue = (%+v, %t), want (zero Job, false)", job, ok)
	}
}

func TestQueueCloseWakesWaitingConsumers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q Queue

		type result struct {
			job Job
			ok  bool
		}
		results := make(chan result, 2)

		for range 2 {
			go func() {
				job, ok := q.Dequeue()
				results <- result{job: job, ok: ok}
			}()
		}

		synctest.Wait()
		earlyResults := len(results)
		q.Close()
		if earlyResults != 0 {
			t.Errorf("%d consumers returned before Close, want 0", earlyResults)
		}

		for range 2 {
			got := <-results
			if got.job != (Job{}) || got.ok {
				t.Errorf("dequeue after Close = (%+v, %t), want (zero Job, false)", got.job, got.ok)
			}
		}
	})
}
