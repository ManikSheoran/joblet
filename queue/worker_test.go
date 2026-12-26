package main

import (
	"maps"
	"sync"
	"testing"
	"testing/synctest"
)

func TestRunPoolDrainsClosedQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q Queue
		jobs := []Job{{ID: "A"}, {ID: "B"}, {ID: "C"}}
		for _, job := range jobs {
			q.Enqueue(job)
		}
		q.Close()

		const workers = 2
		var mu sync.Mutex
		handled := make(map[string]int)
		started := make(chan struct{}, len(jobs))
		release := make(chan struct{})
		done := make(chan struct{})
		go func() {
			runPool(&q, workers, func(job Job) {
				started <- struct{}{}
				<-release
				mu.Lock()
				handled[job.ID]++
				mu.Unlock()
			})
			close(done)
		}()

		// Hold the handlers open to check concurrency and detect an early return.
		synctest.Wait()
		if got := len(started); got != workers {
			t.Errorf("handlers started while blocked = %d, want %d", got, workers)
		}
		select {
		case <-done:
			t.Error("runPool returned while handlers were still blocked")
		default:
		}

		close(release)
		<-done

		want := map[string]int{"A": 1, "B": 1, "C": 1}
		mu.Lock()
		defer mu.Unlock()
		if !maps.Equal(handled, want) {
			t.Errorf("job counts at pool return = %v, want %v", handled, want)
		}
	})
}
