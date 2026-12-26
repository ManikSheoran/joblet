package main

import "sync"

func runWorker(q *Queue, handle func(Job)) {
	for {
		job, ok := q.Dequeue()
		if !ok {
			return
		}
		handle(job)
	}
}

// runPool waits for all workers to exit after the caller closes the queue.
func runPool(q *Queue, workers int, handle func(Job)) {
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			runWorker(q, handle)
		})
	}
	wg.Wait()
}
