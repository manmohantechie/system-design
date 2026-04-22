# Deep Dive — Idempotency

## What Is Idempotency?

An operation is **idempotent** if performing it multiple times produces the same result as performing it once.

```
f(f(x)) = f(x)   →   idempotent
```

In the context of job queues:
- At-least-once delivery guarantees a job will be processed **at least once**, but possibly more
- Idempotent job handlers ensure duplicate executions are **safe** — no double charges, no duplicate emails, no data corruption

---

## Why Duplicates Happen

Duplicates are an inherent property of at-least-once delivery:

1. **Visibility timeout expires** — worker processes job but ACK arrives too late; job re-delivered
2. **Worker crashes after processing but before ACKing** — reaper re-queues the job
3. **Producer retries on network timeout** — job enqueued twice (producer thought first attempt failed)
4. **Broker replication lag** — job delivered once from each replica in a split-brain scenario
5. **Batch replay from DLQ** — operator replays jobs that already succeeded

---

## Levels of Idempotency

### Level 1: Natural Idempotency
Some operations are inherently idempotent — no extra work needed:
- Setting a value: `UPDATE users SET status='active' WHERE id=123` (safe to run twice)
- Deleting a resource that doesn't exist (returns 404, not error)
- Writing to an append-once log with a unique entry ID

### Level 2: Conditional Idempotency (Check Before Act)
```python
def send_welcome_email(user_id):
    user = db.get_user(user_id)
    if user.welcome_email_sent:
        log.info(f"Welcome email already sent for user {user_id}, skipping")
        return
    
    send_email(user.email, template="welcome")
    db.update_user(user_id, welcome_email_sent=True)
```
**Problem**: Race condition — two workers check `welcome_email_sent=False` simultaneously, both send.

### Level 3: Idempotency Keys + Deduplication Store ✅ (Recommended)

---

## Idempotency Keys

An **idempotency key** is a unique identifier for a logical operation. If the same key is seen again, the operation is skipped or its original result is returned.

**Key design:**
- Must be **deterministic**: same logical operation always produces the same key
- Must be **unique** across different operations

```python
# Good idempotency keys
f"send-welcome-email:{user_id}"
f"charge-order:{order_id}:{amount_cents}"
f"send-invoice:{invoice_id}:{month}"
f"provision-server:{request_id}"

# Bad idempotency keys
f"job-{uuid.uuid4()}"        # Random — won't catch producer retries
f"send-email:{timestamp}"    # Time-based — same operation gets different keys
```

---

## Implementation: Redis-Based Deduplication

```python
DEDUP_TTL = 86400  # 24 hours

def process_job_idempotently(job):
    key = f"job_processed:{job.idempotency_key}"
    
    # Atomic check-and-set
    already_processed = not redis.set(key, job.job_id, nx=True, ex=DEDUP_TTL)
    
    if already_processed:
        log.info(f"Duplicate job detected, skipping: {job.idempotency_key}")
        return {"status": "duplicate", "original_job_id": redis.get(key)}
    
    try:
        result = execute(job)
        # Store result for potential replay lookup
        redis.set(f"job_result:{job.idempotency_key}", json.dumps(result), ex=DEDUP_TTL)
        return result
    except Exception as e:
        # Delete dedup key so the job can be retried
        redis.delete(key)
        raise
```

**Key detail**: Delete the dedup key on failure so retries are allowed. Only keep it on success.

---

## Implementation: Database-Based Deduplication

More durable than Redis (survives restarts), but slower:

```sql
CREATE TABLE job_executions (
    idempotency_key VARCHAR(256) PRIMARY KEY,
    job_id          UUID NOT NULL,
    status          VARCHAR(32) NOT NULL,  -- 'processing' | 'completed' | 'failed'
    result          JSONB,
    created_at      TIMESTAMPTZ DEFAULT now(),
    expires_at      TIMESTAMPTZ
);
```

```python
def process_job_idempotently(job):
    try:
        # Claim this idempotency key (will fail if already exists)
        db.execute("""
            INSERT INTO job_executions (idempotency_key, job_id, status)
            VALUES (%s, %s, 'processing')
        """, (job.idempotency_key, job.job_id))
    except UniqueViolation:
        existing = db.get_execution(job.idempotency_key)
        if existing.status == 'completed':
            return existing.result  # Return cached result
        elif existing.status == 'processing':
            raise RetryLater("Job is already being processed")
    
    result = execute(job)
    db.update_execution(job.idempotency_key, status='completed', result=result)
    return result
```

---

## Handling Partial Failures

The hardest case: **job partially succeeds** before crashing.

```
Job: "charge customer AND send receipt email"
Step 1: Charge customer ← succeeds
Step 2: Worker crashes
Step 3: Job retried
Step 4: Charge customer ← DOUBLE CHARGE 💥
```

**Solutions:**

### A. Outbox Pattern
Write the charge intent to a local DB in the same transaction as your business logic. A separate process reads the outbox and executes the charge exactly once.

```sql
-- In single transaction:
BEGIN;
  INSERT INTO charges (order_id, amount, status) VALUES (..., 'pending');
  INSERT INTO outbox (type, payload) VALUES ('charge', {...});
COMMIT;

-- Outbox processor (separate process):
-- Reads outbox, makes API call, marks as processed
```

### B. Sagas with Compensation
Break the job into steps, each with a corresponding compensation (undo) action:

```
Step 1: Charge customer       | Compensate: Refund customer
Step 2: Send receipt email    | Compensate: Log "email not sent"
Step 3: Update order status   | Compensate: Revert order status
```

If any step fails, run compensations in reverse order. Requires each step to be idempotent.

### C. Idempotency at Every External Call

Pass an idempotency key to every external API call:

```python
# Stripe charges are idempotent if you pass the same idempotency_key
stripe.charges.create(
    amount=2000,
    currency="usd",
    source="tok_visa",
    idempotency_key=f"charge-{order_id}"  # Stripe deduplicates this
)
```

---

## Exactly-Once vs At-Least-Once + Idempotency

| | Exactly-Once | At-Least-Once + Idempotency |
|---|---|---|
| Complexity | Very high | Moderate |
| Performance | Slower (distributed txn) | Fast |
| Applicable to | Any operation | Idempotent operations only |
| Real-world use | Kafka Streams, Flink | 99% of job queue use cases |
| Recommendation | Rarely worth it | Preferred approach |

**Rule of thumb**: Design your job handlers to be idempotent first. Reach for exactly-once semantics only when idempotency is truly impossible.

---

## Idempotency TTL Considerations

Dedup records can't be kept forever. Choose TTL based on your retry window:

```
TTL >= max_retry_window + clock_skew_buffer

Example:
  max_retries: 5
  max_backoff: 1 hour
  max_retry_window: ~2 hours
  TTL: 24 hours (safe buffer)
```

After TTL expires, the operation can be re-processed. This is acceptable if re-processing a very old job is unlikely and the side effects are low-risk.

---

## Summary Checklist

- [ ] Every job handler is designed to be safe to run twice
- [ ] Idempotency keys are deterministic and unique per logical operation
- [ ] Dedup store (Redis or DB) prevents duplicate execution
- [ ] Dedup key is deleted on failure (so retries work)
- [ ] External API calls use idempotency keys where supported
- [ ] Partial failure scenarios are handled (outbox or saga pattern)
- [ ] Dedup TTL is set appropriately for the retry window
