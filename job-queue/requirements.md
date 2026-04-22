# Requirements — Job Queue System

## Problem Statement

Design a job queue system that allows services to enqueue background tasks and have them processed reliably by a pool of workers, with support for retries, delayed execution, and failure isolation.

---

## Functional Requirements

### Core
- [ ] **Enqueue a job**: Producers can submit a job with a payload (JSON), job type, and optional metadata
- [ ] **Dequeue and process**: Workers can pull jobs and execute them
- [ ] **Job status tracking**: Consumers can query job state (pending, running, succeeded, failed)
- [ ] **Retry on failure**: Failed jobs are retried up to a configurable limit
- [ ] **Dead letter queue**: Jobs that exceed retry limits are moved to a DLQ for inspection
- [ ] **Delayed jobs**: Jobs can be scheduled to run after a time delay (e.g., "run in 10 minutes")
- [ ] **Job cancellation**: Producers can cancel a pending or scheduled job

### Extended
- [ ] **Priority queues**: Higher-priority jobs are processed before lower-priority ones
- [ ] **Scheduled/recurring jobs**: Cron-style job scheduling (e.g., "every day at 9am")
- [ ] **Job chaining / workflows**: A job can enqueue child jobs upon completion
- [ ] **Batch enqueueing**: Submit many jobs atomically
- [ ] **Rate limiting**: Limit the number of jobs processed per second per worker or globally
- [ ] **Deduplication**: Prevent duplicate jobs from being enqueued within a time window

---

## Non-Functional Requirements

### Scale Targets (assumed for interview scoping)
- **Throughput**: 10,000 jobs/second ingested; 5,000 jobs/second processed
- **Latency**: P99 job pickup latency < 500ms for normal-priority jobs
- **Job payload size**: Up to 1 MB per job (large payloads stored in object storage, queue holds a reference)
- **Job retention**: Completed job records retained for 30 days
- **Queue depth**: Support queues with millions of pending jobs

### Reliability
- **Durability**: Jobs must not be lost if a broker node crashes (persistent storage)
- **At-least-once delivery**: Every job is processed at least once (idempotency handles duplicates)
- **Fault tolerance**: Worker failures do not cause job loss (visibility timeout / lease pattern)

### Availability
- **Uptime target**: 99.9% availability for job ingestion
- **No single point of failure**: Broker and worker tiers must be horizontally scalable

### Observability
- **Metrics**: Queue depth, job throughput, failure rate, worker utilization
- **Alerting**: Alert on DLQ growth, queue backlog exceeding threshold, error rate spikes
- **Tracing**: Distributed trace IDs propagated through job execution

---

## Constraints & Assumptions

- Workers are stateless; job state is stored in the queue system or an external DB
- Jobs are idempotent by design or made so via deduplication keys
- Workers may crash mid-execution; the queue must re-deliver unacknowledged jobs after a visibility timeout
- The system does **not** need to guarantee strict ordering within a queue (FIFO is best-effort unless explicitly required)
- Large binary blobs (e.g., video files) are not stored in the queue — a reference URL is passed instead

---

## Out of Scope

- Real-time streaming (use Kafka/Kinesis for that)
- Request-response RPC (use gRPC/REST)
- User-facing synchronous APIs (job results are async)

---

## Capacity Estimation

| Metric | Value |
|---|---|
| Write QPS | 10,000 jobs/sec |
| Read QPS (workers polling) | 5,000 workers × 1 poll/sec = 5,000 QPS |
| Avg job payload | 10 KB |
| Ingestion bandwidth | 10,000 × 10 KB = ~100 MB/s |
| Storage (30-day retention) | 10,000 × 10KB × 86400 × 30 ≈ **~250 TB** |
| Active jobs in-flight | ~50,000 (assuming 10s avg execution time) |

> **Storage note**: At 250TB of raw job data over 30 days, compression + tiered storage (hot → cold) is essential. In practice, only metadata is stored in the queue — payloads reference S3/GCS.
