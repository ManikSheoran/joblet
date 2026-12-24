# Distributed job queue roadmap

Build a Go service that accepts jobs over HTTP and runs them in independently scalable workers. Each phase should end with a runnable demonstration and clear behavior that can be tested or explained in an interview.

## In-memory milestone

Ship a single-process Go service with HTTP job submission, an in-memory FIFO, a bounded worker pool, and graceful shutdown that drains accepted jobs. Verify HTTP submission through handler execution with an integration test. Run the Go tests and race detector in CI, build a container image, and document how to run the demo and verify a job was handled.

The milestone is complete when those steps work from a clean checkout. Pending jobs are held in memory and can be lost if the process crashes.

## Distributed portfolio release

Complete the Redis Streams, API, and worker flow in Phase 2. Run the API and two independently running workers alongside Redis with Docker Compose. Verify HTTP submission through acknowledgment with an integration test. Reproduce a worker exit between delivery and acknowledgment, then show the pending job in Redis. Document the demo and the recovery behavior it supports.

Automatic recovery, durable job history, and the later operational work remain follow-up phases.

## Phase 1 · In-memory queue and worker pool

**Goal.** Learn to protect shared state, define FIFO behavior, and manage goroutine lifecycles using the Go standard library.

1. Build a mutex-protected FIFO with a nonblocking dequeue. Test empty behavior, insertion order, and concurrent access.
2. Extend the queue so consumers can wait for work and wake on shutdown. Define whether shutdown drains pending work and what happens to an enqueue after shutdown.
3. Run jobs with a fixed-size worker pool. Pass jobs to a handler, define how handler errors are surfaced, and wait for workers to exit on shutdown.

**Done when** multiple producers can submit jobs, multiple workers can process them with bounded concurrency, dequeue order follows enqueue order, and shutdown follows the documented policy. Handler completion order may differ from dequeue order. The tests pass with the race detector.

## Phase 2 · Redis, distributed workers, and REST

**Goal.** Move queue state across a process boundary and run the API and workers independently.

- Use a Redis Stream and consumer group as the initial design. Compare its pending entries and acknowledgments with the simpler Redis list model before settling on the adapter.
- Build separate API and worker commands. Add `POST /jobs` to validate and submit a job, return a stable ID and `202 Accepted`, and use a versioned job envelope.
- Add an acknowledgment after successful handling. Describe what happens to pending entries on worker failure before automatic recovery is implemented.

**Done when** a job submitted over HTTP is handled by one of two independent worker processes connected to the same Redis instance, and an integration test verifies submission through acknowledgment.

## Phase 3 · Reliability and job state

**Goal.** Recover interrupted work and make duplicate delivery safe for handlers that support idempotency.

- Add bounded retries, exponential backoff with jitter, and a dead-letter queue. Define which failures are retryable and when a job exhausts its attempt budget.
- Reclaim abandoned work after a worker crash. Define how a live worker maintains ownership and how stale completions are handled.
- Use PostgreSQL for durable job state, attempt history, and API idempotency keys. Add `GET /jobs/{id}` and design a recoverable handoff between PostgreSQL and Redis, such as an outbox. Use a sample handler with an idempotent side effect to demonstrate the at-least-once delivery model.

**Done when** tests demonstrate delayed retries, dead-lettering, crash recovery, duplicate submissions and deliveries, and convergence after an interrupted handoff between PostgreSQL and Redis.

## Phase 4 · Priority, scheduling, and execution control

**Goal.** Define how jobs become eligible and how execution responds to user or system limits.

- Add priority levels with a documented fairness policy, scheduled execution, and a scheduler that can resume after interruption.
- Add cancellation for queued work and cooperative cancellation and timeouts for running handlers using context. Define how cancellation, timeout, completion, and retries interact.

**Done when** tests cover priority and fairness, scheduled eligibility, cancellation before and during execution, and races between timeout and completion.

## Phase 5 · Testing, performance, and operations

**Goal.** Make the service easy to run, measure, and operate. Each earlier phase adds its own tests as features land.

- Add repeatable benchmarks and end-to-end failure tests. Report the workload, throughput, enqueue-to-start latency, and how results change with worker count.
- Export Prometheus metrics for queue depth, job wait and execution duration, retry and failure counts, and worker activity. Build a Grafana dashboard and use structured logs with job IDs.
- Package the API and worker with Docker. Use Docker Compose to provide a reproducible local stack with Redis, PostgreSQL, Prometheus, and Grafana.
- Use GitHub Actions to run tests and build images. Automate release publishing or deployment after choosing a destination.
- Extend the deployment to Kubernetes after the Compose setup works. Demonstrate health probes, graceful termination, and independent worker scaling.

**Done when** the documented local demo submits jobs, recovers a failed job, and shows both on the dashboard. CI verifies the build and tests, benchmark results are reproducible, and the Kubernetes extension demonstrates scaling and shutdown.
