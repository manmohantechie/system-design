# Interview Cheatsheet — Job Queue System

> Quick-reference for system design interviews. 30-second answers to the most common follow-up questions.

---

## The Opening 2 Minutes

**Clarify scope first. Ask:**
1. What's the expected throughput? (jobs/sec)
2. Do we need strict FIFO, or is best-effort ordering fine?
3. Do we need exactly-once processing, or is at-least-once + idempotency okay?
4. Are there priority tiers?
5. Delayed / scheduled jobs needed?
6. What's the job execution time range? (milliseconds vs minutes vs hours)

**Frame your answer around:**
- Producer → Queue → Worker → State Store pattern
- At-least-once delivery + idempotency
- Failure isolation via DLQ

---

## Must-Know Concepts

### At-Least-Once vs Exactly-Once
| | At-Least-Once | Exactly-Once |
|---|---|---|
| Guarantee | Job runs ≥1 time | Job runs exactly 1 time |
| How | Visibility timeout + re-delivery | Distributed transactions / idempotency keys |
| Cost | Cheap, common | Expensive, complex |
| Recommendation | **Use this + idempotent workers** | Only if side effects can't be idempotent |

### Visibility Timeout
- Worker claims job → job hidden from other workers for N seconds
- Worker must ACK within N seconds or job becomes visible again
- Prevents lost jobs on worker crash
- **Set timeout to 2× expected job execution time**

### The Retry + Backoff Rule
```
retry_delay = min(base_delay × 2^attempt + jitter, max_delay)
```
- Base delay: 1s
- Max delay: 1 hour
- Jitter: random(0, retry_delay × 0.1) — prevents thundering herd

### DLQ (Dead Letter Queue)
- Jobs land here after `max_retries` exceeded
- Enables debugging without blocking the main queue
- **Always alert on DLQ growth** — it signals a systemic problem

---

## Common Interview Questions & Answers

### "How do you prevent a job from being processed twice?"

> At-least-once delivery is the foundation. Workers are made **idempotent** using an `idempotency_key`. Before processing, the worker checks a deduplication store (Redis `SET NX` or DB unique constraint). If the key exists → skip. This makes duplicate delivery safe.

### "What happens if a worker crashes mid-job?"

> The **visibility timeout** (lease) protects against this. When a worker dequeues a job, it's hidden from others for N seconds. If the worker crashes without ACKing, the lease expires and a **reaper process** re-queues the job. The job's `attempt_count` increments.

### "How do you handle a poison pill (job that always crashes workers)?"

> After `max_retries`, the job is moved to the **Dead Letter Queue** instead of retrying. This isolates bad jobs from the main queue, preventing them from crashing workers in a loop. The DLQ can be inspected manually.

### "How do you scale the system to 100k jobs/sec?"

> **Shard the queue** horizontally — partition by queue name or a hash of the job type. Each shard is an independent Redis node with its own worker pool. The Job Service routes enqueues to the correct shard. Workers are stateless so they scale horizontally. Use a message broker like Kafka for very high throughput (millions/sec).

### "How do you implement delayed jobs?"

> Store delayed jobs in a **Redis Sorted Set** with score = `run_at` Unix timestamp. A **Scheduler daemon** runs every second, queries `ZRANGEBYSCORE 0 <now>`, and moves ready jobs to the normal queue. The daemon holds a distributed lock to prevent duplicate scheduling.

### "How do you handle priority queues fairly (prevent starvation)?"

> Two strategies:
> 1. **Separate queues per priority tier** — workers poll high-priority queue first, fall back to lower if empty
> 2. **Priority aging** — increase priority score of waiting jobs over time so old low-priority jobs eventually get processed

### "Where do you store job payloads?"

> Small payloads (< 256KB): inline in the queue message. Large payloads: store in **S3/GCS**, pass a pre-signed URL in the job message. Workers fetch the payload from object storage. This keeps queue messages small and queue throughput high.

### "How do you implement job status tracking?"

> Every job has a record in a **PostgreSQL jobs table** with a status field. On enqueue: `pending`. On pickup: `running`. On success: `succeeded`. On failure: back to `pending` (or `dead` if retries exhausted). Producers poll `GET /jobs/{id}` or subscribe to a webhook on completion.

### "How do you handle long-running jobs (hours)?"

> - Set a generous visibility timeout (or use heartbeat renewals)
> - Workers periodically renew their lease (extend visibility timeout)
> - Use a separate queue/worker pool for long-running jobs to avoid head-of-line blocking
> - Consider a workflow engine (Temporal, Step Functions) for multi-hour/multi-step jobs

### "What's the difference between a job queue and a message queue?"

> A **message queue** (Kafka, RabbitMQ) is a general pub/sub or point-to-point message transport. A **job queue** adds semantics on top: job lifecycle tracking, retries, DLQ, scheduling, and acknowledgment patterns. Job queues are often built on top of message queues.

---

## Tradeoffs to Mention

| Decision | Option A | Option B | Pick When |
|---|---|---|---|
| Broker | Redis | Kafka | Redis: simple, low latency. Kafka: high throughput, replay needed |
| Delivery | At-least-once | Exactly-once | Almost always at-least-once + idempotency |
| Ordering | FIFO | Best-effort | FIFO: use single partition/queue. Best-effort: allows parallelism |
| Worker poll | Short poll | Long poll | Long poll: fewer idle requests. Short poll: simpler |
| Payload | Inline | S3 reference | Inline: < 256KB. S3: > 256KB |

---

## Architecture in 3 Bullets

1. **Producers** call a Job API → validated job written to DB (pending) + pushed to Redis queue
2. **Workers** poll queue → claim lease → execute → ACK (success) or NACK + retry (failure)
3. **Failed jobs** retry with exponential backoff → after max retries → DLQ for inspection

---

## Numbers to Know

| Metric | Value |
|---|---|
| Redis throughput | ~100k ops/sec single node |
| Kafka throughput | ~1M messages/sec |
| SQS max message size | 256 KB |
| SQS visibility timeout max | 12 hours |
| Typical job pickup latency | < 100ms (Redis), < 500ms (SQS) |
| Recommended max retries | 3–5 for external calls, 1–2 for idempotent ops |

---

## Red Flags to Avoid

- ❌ "Store the queue in MySQL with `SELECT FOR UPDATE`" — doesn't scale, hotspot issues
- ❌ No retry strategy — jobs silently fail
- ❌ No DLQ — bad jobs block the queue forever
- ❌ Ignoring idempotency — at-least-once delivery causes duplicate side effects
- ❌ Single worker process — no fault tolerance, no scale
- ❌ Storing large payloads in the queue — kills throughput
