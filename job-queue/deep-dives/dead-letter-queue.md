# Deep Dive — Dead Letter Queue (DLQ)

## What Is a Dead Letter Queue?

A **Dead Letter Queue** is a special queue where jobs are moved when they cannot be processed successfully after a configured number of retries. It acts as a **quarantine zone** for problematic jobs, preventing them from blocking normal queue processing.

```
Normal Queue → Worker fails repeatedly → max_retries exceeded → DLQ
```

Without a DLQ, failed jobs either:
- Block the queue (if FIFO-strict)
- Are silently dropped (data loss)
- Retry forever (resource waste, noisy logs)

---

## When Does a Job Enter the DLQ?

| Trigger | Example |
|---|---|
| `attempt_count >= max_retries` | Job failed 5 times with transient errors |
| Fatal / non-retryable error | Invalid payload, schema validation failure |
| Poison pill (crashes worker) | Malformed data causes segfault in worker |
| Timeout budget exceeded | Job exceeds global TTL |
| Manual routing | Operator explicitly sends job to DLQ |

---

## DLQ Schema

```sql
CREATE TABLE dead_letter_jobs (
    id                  UUID PRIMARY KEY,
    original_job_id     UUID NOT NULL,
    queue               VARCHAR(128) NOT NULL,
    type                VARCHAR(128) NOT NULL,
    payload             JSONB NOT NULL,
    attempt_count       INT NOT NULL,
    max_retries         INT NOT NULL,
    final_error         TEXT NOT NULL,
    error_type          VARCHAR(64),  -- 'transient' | 'fatal' | 'timeout' | 'poison_pill'
    failure_history     JSONB,        -- array of {attempt, error, timestamp}
    worker_id           VARCHAR(128),
    first_failed_at     TIMESTAMPTZ NOT NULL,
    last_failed_at      TIMESTAMPTZ NOT NULL,
    dlq_entered_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolution_status   VARCHAR(32) DEFAULT 'unresolved',  -- 'unresolved' | 'replayed' | 'discarded' | 'archived'
    resolved_at         TIMESTAMPTZ,
    resolved_by         VARCHAR(128),  -- operator ID
    notes               TEXT
);

CREATE INDEX ON dead_letter_jobs (queue, dlq_entered_at);
CREATE INDEX ON dead_letter_jobs (resolution_status, dlq_entered_at);
```

---

## The Poison Pill Problem

A **poison pill** is a job that consistently crashes its worker process (not just raises an exception, but causes a hard crash — segfault, OOM kill, infinite loop).

**Problem**: Standard retry logic doesn't work because the worker dies before it can NACK the job.

```
Worker dequeues poison pill → worker crashes → lease expires → reaper re-queues job → 
next worker dequeues → crashes → ... → N workers crash in succession
```

**Solutions:**

### 1. Attempt Counter in the Queue (not just the job record)
Track attempt count atomically in Redis, not just in the application DB. When reaper re-queues an expired lease, it increments the counter. If counter > max_retries, route directly to DLQ without a worker touching it.

```python
# Reaper process
def requeue_expired_job(job_id):
    job = db.get_job(job_id)
    job.attempt_count += 1
    
    if job.attempt_count >= job.max_retries:
        move_to_dlq(job, reason="max_retries_exceeded_via_lease_expiry")
    else:
        delay = exponential_backoff(job.attempt_count)
        queue.schedule(job, run_at=now() + delay)
```

### 2. Process Isolation
Run workers in separate processes (not threads). A crashing worker doesn't take down others. Use a supervisor (systemd, Kubernetes restart policy) to restart dead workers.

### 3. Sandbox Execution (for user-submitted jobs)
If jobs run user code, execute in isolated containers (gVisor, Firecracker) with strict CPU/memory limits. OOM kills are contained.

---

## DLQ Management Operations

### Replay
Re-enqueue a DLQ job back to its original queue (possibly with a fix applied first):
```
POST /v1/dlq/{job_id}/replay
→ copies job to original queue with attempt_count reset to 0
→ updates resolution_status = 'replayed'
```

### Batch Replay
Replay all DLQ jobs of a specific type (e.g., after fixing a bug):
```
POST /v1/dlq/batch-replay
{ "queue": "email-notifications", "type": "send_invoice", "limit": 1000 }
```
**Caution**: Batch replays can cause sudden queue spikes. Rate-limit the replay.

### Discard
Permanently delete a job from the DLQ (acknowledged as unrecoverable):
```
DELETE /v1/dlq/{job_id}
→ resolution_status = 'discarded'
```

### Archive
Move old DLQ jobs to cold storage (S3) after N days for compliance/audit:
```
DLQ jobs older than 30 days → export to S3 as JSON → delete from DB
```

---

## DLQ Alerting

The DLQ is an **early warning system**. Alert on:

| Alert | Condition | Severity |
|---|---|---|
| DLQ inflow spike | >10 jobs/min for queue X | Warning |
| DLQ depth threshold | DLQ depth > 1000 | Critical |
| New error type | First occurrence of error_type X | Info |
| All workers for queue crashing | 3+ workers in 60s | Critical (potential poison pill) |

Never silently accumulate DLQ entries — unresolved DLQ growth means something is broken.

---

## DLQ Anti-Patterns

❌ **No DLQ at all** — failed jobs are silently dropped or retry forever
❌ **DLQ that is never monitored** — equivalent to /dev/null
❌ **Replaying without fixing the root cause** — same jobs will fail again
❌ **DLQ as permanent storage** — DLQ should be transient; archive or discard after resolution
❌ **Mixing all failure types in one DLQ** — makes triage harder; consider per-queue DLQs

---

## Production Example: AWS SQS DLQ Setup

```json
{
  "QueueName": "email-notifications",
  "Attributes": {
    "RedrivePolicy": {
      "deadLetterTargetArn": "arn:aws:sqs:us-east-1:123456789:email-notifications-dlq",
      "maxReceiveCount": "5"
    },
    "VisibilityTimeout": "30",
    "MessageRetentionPeriod": "86400"
  }
}
```

- `maxReceiveCount`: How many times a message can be received before going to DLQ
- `MessageRetentionPeriod`: How long DLQ messages are kept (default 4 days, max 14 days)
- DLQ retains the original message body unchanged for inspection

---

## Summary

| Concern | Solution |
|---|---|
| Silent job loss | Always use a DLQ |
| Poison pills | Atomic attempt counter in broker, process isolation |
| DLQ visibility | Alert on inflow rate and depth |
| Recovery | Replay API with rate limiting |
| Audit | Archive DLQ entries to cold storage |
