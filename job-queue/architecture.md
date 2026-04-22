# Architecture — Job Queue System

## High-Level Architecture

```
┌─────────────┐     enqueue      ┌──────────────────────────────────────┐
│  Producers  │ ───────────────► │           API Gateway / LB            │
│ (Services,  │                  └──────────────┬───────────────────────┘
│  Web Apps)  │                                 │
└─────────────┘                                 ▼
                                  ┌─────────────────────────┐
                                  │     Job Service (API)    │
                                  │  - Validate & enqueue    │
                                  │  - Status lookups        │
                                  │  - Cancellation          │
                                  └────────────┬────────────┘
                                               │
                        ┌──────────────────────┼──────────────────────┐
                        │                      │                      │
                        ▼                      ▼                      ▼
               ┌────────────────┐   ┌────────────────┐   ┌────────────────┐
               │  Priority Queue│   │  Normal Queue  │   │  Delayed Queue │
               │  (Redis ZSET)  │   │  (Redis List)  │   │  (Redis ZSET)  │
               └───────┬────────┘   └───────┬────────┘   └───────┬────────┘
                       └───────────────────┬┘───────────────────-┘
                                           │
                              ┌────────────▼────────────┐
                              │     Worker Pool          │
                              │  (Auto-scaled, stateless)│
                              └────────────┬────────────┘
                                           │
                        ┌──────────────────┼──────────────┐
                        │                  │              │
                        ▼                  ▼              ▼
               ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
               │  Job State   │  │  Result Store│  │     DLQ      │
               │     DB       │  │  (optional)  │  │  (Inspection)│
               └──────────────┘  └──────────────┘  └──────────────┘
```

---

## Components

### 1. Job Service (API Layer)

The public-facing service that handles job lifecycle operations.

**Responsibilities:**
- Accept `POST /jobs` requests from producers
- Validate job payloads, assign a unique `job_id` (UUID v4)
- Write job metadata to the **Job State DB**
- Push job reference to the appropriate queue tier
- Expose `GET /jobs/{job_id}` for status polling

**Endpoints:**
```
POST   /v1/jobs              → Enqueue a job
GET    /v1/jobs/{id}         → Get job status
DELETE /v1/jobs/{id}         → Cancel a pending job
POST   /v1/jobs/batch        → Batch enqueue
GET    /v1/queues/{name}/stats → Queue depth, throughput
```

**Job Payload Schema:**
```json
{
  "job_id": "uuid",
  "queue": "email-notifications",
  "type": "send_welcome_email",
  "payload": { "user_id": 123, "email": "user@example.com" },
  "priority": 5,
  "delay_seconds": 0,
  "max_retries": 3,
  "idempotency_key": "welcome-email-user-123",
  "created_at": "2024-01-15T10:00:00Z",
  "run_at": "2024-01-15T10:00:00Z"
}
```

---

### 2. Queue Tier

Three logical queue types, all backed by Redis (or equivalent):

#### Normal Queue
- Redis **LIST** (`LPUSH` to enqueue, `BRPOP` to dequeue)
- Workers block-poll with a short timeout
- FIFO ordering

#### Priority Queue
- Redis **SORTED SET** (score = priority × timestamp)
- Workers use `ZPOPMAX` to always get highest-priority job
- Prevents starvation via priority aging

#### Delayed Queue
- Redis **SORTED SET** (score = `run_at` Unix timestamp)
- A **Scheduler daemon** runs every second: `ZRANGEBYSCORE queue 0 now` → moves ready jobs to Normal Queue
- Handles both one-time delays and recurring jobs

#### Visibility Timeout (Lease Pattern)
When a worker dequeues a job:
1. Job is moved to an **In-Flight set** with a lease expiry timestamp
2. Worker must **acknowledge** (delete) or **fail** (re-enqueue) before expiry
3. A **reaper process** periodically scans for expired leases and re-enqueues orphaned jobs

```
ZRANGEBYSCORE in_flight_jobs 0 <now>  → find expired leases
→ move back to queue (increment attempt count)
```

---

### 3. Worker Pool

Stateless workers that execute job logic.

**Worker Loop:**
```
while true:
    job = queue.dequeue(block=True, timeout=5s)
    if job is None: continue
    
    try:
        lease = claim_lease(job.id, ttl=30s)
        execute(job)
        ack(job.id)
        update_status(job.id, "succeeded")
    except RetryableError as e:
        nack(job.id, reason=e)
        schedule_retry(job)
    except FatalError as e:
        move_to_dlq(job.id, reason=e)
    finally:
        release_lease(job.id)
```

**Scaling:**
- Workers are horizontally scalable (add more pods/containers)
- Scale based on queue depth metric (K8s HPA or AWS auto-scaling)
- Each worker type can specialize in a queue (e.g., `video-transcoding` workers only pull from that queue)

---

### 4. Job State Database

Tracks the lifecycle of every job.

**Schema (PostgreSQL):**
```sql
CREATE TABLE jobs (
    id              UUID PRIMARY KEY,
    queue           VARCHAR(128) NOT NULL,
    type            VARCHAR(128) NOT NULL,
    payload         JSONB NOT NULL,
    status          VARCHAR(32) NOT NULL DEFAULT 'pending',
    priority        INT DEFAULT 5,
    attempt_count   INT DEFAULT 0,
    max_retries     INT DEFAULT 3,
    idempotency_key VARCHAR(256) UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL,
    run_at          TIMESTAMPTZ NOT NULL,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    error_message   TEXT,
    worker_id       VARCHAR(128)
);

CREATE INDEX ON jobs (status, run_at);
CREATE INDEX ON jobs (queue, status);
```

**Status Transitions:**
```
pending → running → succeeded
                 ↘ failed → pending (retry)
                          ↘ dead (max retries exceeded)
cancelled (terminal, from pending only)
```

---

### 5. Dead Letter Queue (DLQ)

A separate queue/table where jobs land after exhausting retries.

- **Purpose**: Inspection, alerting, manual replay
- **Schema**: Same as jobs table + `failure_reason`, `final_error`
- **Actions available**: Replay to original queue, discard, archive
- **Alerting**: Alert when DLQ depth grows unexpectedly (indicates systemic failure)

---

### 6. Scheduler Daemon

A single-leader process (using distributed lock via Redis `SETNX` or ZooKeeper) that:

1. Every second: scans Delayed Queue ZSET for jobs with `score ≤ now` and moves them to Normal Queue
2. Every minute: evaluates recurring job schedules and enqueues new instances
3. Ensures **exactly-one scheduling** via the distributed lock (prevents duplicate scheduling in multi-node deploy)

---

## Data Flow: Happy Path

```
1. Producer calls POST /v1/jobs
2. API Service assigns job_id, writes status=pending to DB
3. API Service pushes job to Redis queue
4. Worker polls queue, claims job (sets status=running, records started_at)
5. Worker executes job logic
6. On success: ACK job, update status=succeeded, record completed_at
```

## Data Flow: Retry Path

```
1. Worker fails to execute job (e.g., downstream service timeout)
2. Worker increments attempt_count, sets status=pending, schedules retry (with backoff delay)
3. Job re-enters Delayed Queue with new run_at = now + backoff
4. After max_retries exhausted: status=dead, job moved to DLQ
```

---

## Scalability Considerations

| Concern | Solution |
|---|---|
| Queue broker bottleneck | Shard queues across multiple Redis nodes (consistent hashing by queue name) |
| Worker bottleneck | Horizontal scaling; independent per queue type |
| DB write bottleneck | Write job state async (fire-and-forget after enqueue); use write-ahead log |
| Hot queues | Separate queue clusters for high-volume types |
| Large payloads | Store payload in S3; queue holds S3 URI reference only |

---

## Observability Stack

- **Metrics**: Prometheus + Grafana — queue depth, throughput, error rate, P99 latency
- **Tracing**: OpenTelemetry — trace_id propagated from producer → job → worker
- **Logging**: Structured JSON logs with job_id, worker_id, attempt_count
- **Alerting**: PagerDuty / OpsGenie on DLQ spike, queue depth > threshold, error rate > 1%
