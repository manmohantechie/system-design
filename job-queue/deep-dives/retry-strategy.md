# Deep Dive — Retry Strategy

## Why Retries Matter

In distributed systems, failures are inevitable:
- Network timeouts
- Downstream service temporarily unavailable (503)
- Database deadlocks
- Resource exhaustion (OOM, rate limits)

A retry strategy determines **how**, **when**, and **how many times** a failed job is re-attempted before giving up.

---

## Failure Classification

Before designing retries, classify errors:

| Type | Description | Should Retry? | Example |
|---|---|---|---|
| **Transient** | Temporary, self-resolving | ✅ Yes | Network timeout, 503, DB lock |
| **Rate limit** | Too many requests | ✅ Yes (with backoff) | 429 Too Many Requests |
| **Fatal / Permanent** | Will never succeed | ❌ No | 400 Bad Request, invalid payload |
| **Partial failure** | Side effect partially applied | ⚠️ Idempotently | Payment partially processed |

> **Key insight**: Retrying a fatal error wastes resources and delays detection. Workers should distinguish error types and only retry transient failures.

---

## Retry Strategies

### 1. Fixed Interval
```
retry at: now + 30s (every time)
```
- Simple but can cause **thundering herd**: all failed jobs retry simultaneously
- Appropriate for: low-volume systems, non-critical tasks

### 2. Linear Backoff
```
retry at: now + (attempt × 30s)
attempt 1: +30s
attempt 2: +60s
attempt 3: +90s
```
- Better than fixed, but still synchronizes retries across jobs

### 3. Exponential Backoff ✅ (Recommended)
```
retry_delay = base × 2^attempt
attempt 1: 1s × 2^1 = 2s
attempt 2: 1s × 2^2 = 4s
attempt 3: 1s × 2^3 = 8s
attempt 4: 1s × 2^4 = 16s
attempt 5: 1s × 2^5 = 32s
```
- Rapidly increases wait time, giving recovering systems breathing room
- **Problem**: Multiple jobs failing simultaneously still retry at the same times (synchronized spikes)

### 4. Exponential Backoff + Jitter ✅✅ (Best Practice)
```python
import random

def retry_delay(attempt, base=1, cap=3600):
    exponential = min(base * (2 ** attempt), cap)
    jitter = random.uniform(0, exponential)
    return jitter  # "Full jitter" strategy
```

AWS recommends **"Full Jitter"**: delay = random(0, min(cap, base × 2^attempt))

This **spreads retries over time**, preventing the thundering herd entirely.

**Jitter strategies comparison:**
| Strategy | Formula | Spread |
|---|---|---|
| No jitter | base × 2^n | None (synchronized) |
| Equal jitter | (base × 2^n / 2) + random(0, base × 2^n / 2) | Partial |
| Full jitter | random(0, base × 2^n) | Maximum (recommended) |
| Decorrelated jitter | random(base, prev_delay × 3) | Good, simple |

---

## Retry Limits

Always set a **maximum retry count**:
```
max_retries: 3   # for external API calls
max_retries: 5   # for internal service calls  
max_retries: 1   # for idempotent, fast operations
max_retries: 0   # for non-retryable (fatal errors only)
```

After `max_retries` is exceeded → move to **Dead Letter Queue** (see `dead-letter-queue.md`).

**Total time spent retrying** (exponential backoff, no jitter, base=1s, cap=1h):
```
attempt 1: fail → wait 2s
attempt 2: fail → wait 4s
attempt 3: fail → wait 8s
attempt 4: fail → wait 16s
attempt 5: fail → wait 32s
Total: ~62s before job is marked dead
```

Increase base/cap for jobs that fail due to long outages (e.g., external API down for 1 hour).

---

## Implementation

### Storing Retry Metadata on the Job
```json
{
  "job_id": "abc-123",
  "attempt_count": 2,
  "max_retries": 5,
  "last_error": "ConnectionTimeout: api.example.com:443",
  "next_retry_at": "2024-01-15T10:05:32Z",
  "retry_history": [
    { "attempt": 1, "failed_at": "2024-01-15T10:00:00Z", "error": "Timeout" },
    { "attempt": 2, "failed_at": "2024-01-15T10:00:02Z", "error": "Timeout" }
  ]
}
```

### Worker NACK Logic (Python pseudocode)
```python
def process_job(job):
    try:
        execute(job)
        queue.ack(job.id)
        db.update_status(job.id, "succeeded")
    
    except RetryableError as e:
        job.attempt_count += 1
        if job.attempt_count >= job.max_retries:
            queue.move_to_dlq(job.id, str(e))
            db.update_status(job.id, "dead")
        else:
            delay = exponential_backoff_with_jitter(job.attempt_count)
            queue.schedule(job, run_at=now() + delay)
            db.update_status(job.id, "pending")
    
    except FatalError as e:
        queue.ack(job.id)  # don't retry
        db.update_status(job.id, "failed", error=str(e))
        log.error(f"Fatal failure for job {job.id}: {e}")
```

---

## Circuit Breaker Integration

For jobs calling an external service, combine retries with a **circuit breaker**:

```
CLOSED (normal) → OPEN (tripped after N failures) → HALF-OPEN (testing recovery)
```

- When circuit is **OPEN**: immediately fail-fast new jobs (don't even try)
- This prevents cascading failures and reduces load on struggling downstream services
- Re-queue jobs with long delay when circuit opens (they'll be retried when circuit closes)

```python
if circuit_breaker.is_open("payment-service"):
    raise CircuitOpenError("payment-service circuit is open, re-queueing with 5min delay")
```

---

## Retry vs. Timeout

Retries and timeouts work together:
- **Timeout**: How long to wait for a single attempt before giving up
- **Retry**: How many times to try after failure

Rule of thumb:
```
job_execution_timeout < visibility_timeout
total_retry_time < job_TTL (if jobs expire)
```

Set worker job timeout slightly less than the visibility timeout, so the worker can NACK gracefully before the lease expires.

---

## Observability for Retries

Key metrics to track:
- `job_retry_count` — histogram of retry attempts at success/failure
- `job_failure_rate` by job type
- `retry_storm_rate` — retries/second (spike = potential thundering herd)
- `dlq_inflow_rate` — jobs/min entering DLQ

**Alert on**: retry rate spike for a specific job type (indicates downstream degradation).
