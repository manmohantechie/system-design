# Deep Dive — Job Scheduling

## Types of Scheduled Jobs

| Type | Description | Example |
|---|---|---|
| **Immediate** | Run as soon as possible | Background task after user action |
| **Delayed** | Run after a fixed delay | Send reminder email in 24h |
| **Scheduled** | Run at a specific datetime | Send invoice on Jan 15 at 9am |
| **Recurring** | Run repeatedly on a schedule | Daily report at midnight |
| **Rate-limited** | Run at most N times per interval | Process 100 API calls/hour |

---

## Delayed Jobs

### Implementation: Redis Sorted Set

The simplest and most widely-used pattern:

```
Key: delayed_queue:{queue_name}
Score: Unix timestamp (run_at)
Member: job_id (or serialized job)
```

**Enqueue a delayed job:**
```python
run_at = now() + delay_seconds
redis.zadd("delayed_queue:email", {job_id: run_at})
```

**Scheduler daemon (runs every second):**
```python
def scheduler_tick():
    now = time.time()
    
    # Get all jobs ready to run
    ready_jobs = redis.zrangebyscore(
        "delayed_queue:email", 
        min=0, 
        max=now, 
        withscores=False,
        start=0, 
        count=100  # process in batches
    )
    
    for job_id in ready_jobs:
        # Atomically move from delayed → ready queue
        pipe = redis.pipeline()
        pipe.zrem("delayed_queue:email", job_id)
        pipe.lpush("ready_queue:email", job_id)
        pipe.execute()
```

**Precision**: Second-level granularity (sub-second possible by running tick more frequently)

---

## Scheduler Daemon: Distributed Locking

If multiple scheduler daemon instances run, they'll duplicate job promotions. Use a **distributed lock**:

```python
LOCK_KEY = "scheduler_lock"
LOCK_TTL = 5  # seconds

def run_scheduler():
    while True:
        acquired = redis.set(LOCK_KEY, instance_id, nx=True, ex=LOCK_TTL)
        if acquired:
            try:
                scheduler_tick()
            finally:
                redis.delete(LOCK_KEY)
        time.sleep(1)
```

Or use **leader election** (Zookeeper, etcd, or Kubernetes leader election) for a more robust single-active-scheduler guarantee.

---

## Recurring Jobs

Recurring jobs require a **schedule definition** (cron syntax or interval-based) and logic to spawn new job instances.

### Cron Syntax
```
┌──── minute (0-59)
│ ┌──── hour (0-23)
│ │ ┌──── day of month (1-31)
│ │ │ ┌──── month (1-12)
│ │ │ │ ┌──── day of week (0-6, Sun=0)
│ │ │ │ │
* * * * *

0 9 * * 1-5     → 9am every weekday
0 0 * * *       → midnight every day
*/15 * * * *    → every 15 minutes
0 9 1 * *       → 9am on the 1st of every month
```

### Schema for Recurring Job Definitions
```sql
CREATE TABLE recurring_jobs (
    id              UUID PRIMARY KEY,
    name            VARCHAR(128) UNIQUE NOT NULL,
    queue           VARCHAR(128) NOT NULL,
    type            VARCHAR(128) NOT NULL,
    payload_template JSONB,
    cron_expression VARCHAR(64) NOT NULL,
    timezone        VARCHAR(64) DEFAULT 'UTC',
    enabled         BOOLEAN DEFAULT true,
    last_run_at     TIMESTAMPTZ,
    next_run_at     TIMESTAMPTZ,
    max_retries     INT DEFAULT 3,
    timeout_seconds INT DEFAULT 300,
    created_at      TIMESTAMPTZ DEFAULT now()
);
```

### Spawning Recurring Job Instances

```python
def check_recurring_jobs():
    now = datetime.utcnow()
    
    due_jobs = db.query("""
        SELECT * FROM recurring_jobs 
        WHERE enabled = true 
        AND next_run_at <= %s
    """, (now,))
    
    for rec in due_jobs:
        # Enqueue a new job instance
        job = Job(
            queue=rec.queue,
            type=rec.type,
            payload=render_template(rec.payload_template, now=now),
            idempotency_key=f"{rec.name}-{rec.next_run_at.isoformat()}"
        )
        enqueue(job)
        
        # Update next_run_at
        next_run = croniter(rec.cron_expression, now).get_next(datetime)
        db.update(rec.id, last_run_at=now, next_run_at=next_run)
```

**Idempotency key** = `job_name + scheduled_time` → prevents double-spawning if scheduler runs twice.

---

## Preventing Concurrent Recurring Job Runs

Problem: A recurring job is scheduled every minute, but one instance takes 3 minutes. Now 3 instances run simultaneously.

**Solution: Concurrency control policy**

```sql
ALTER TABLE recurring_jobs ADD COLUMN 
  concurrency_policy VARCHAR(32) DEFAULT 'allow';
  -- 'allow': multiple instances run concurrently
  -- 'skip': skip if previous run is still active
  -- 'replace': cancel previous run, start new
```

Implementation for "skip":
```python
if rec.concurrency_policy == 'skip':
    active = db.query("""
        SELECT 1 FROM jobs 
        WHERE type = %s AND status = 'running'
    """, (rec.type,))
    if active:
        log.info(f"Skipping {rec.name} — previous run still active")
        continue
```

---

## Clock Skew & Timezone Handling

- Always store `run_at` in **UTC** in the database
- Accept timezone-aware cron schedules from users (convert to UTC at storage time)
- Use a library like `croniter` (Python) or `node-cron` (Node.js) for cron parsing
- Daylight Saving Time: be explicit — "9am America/New_York" means 9am local, which may shift UTC offset

```python
from croniter import croniter
from pytz import timezone
import datetime

tz = timezone("America/New_York")
now_local = datetime.datetime.now(tz)
cron = croniter("0 9 * * *", now_local)
next_run_local = cron.get_next(datetime.datetime)
next_run_utc = next_run_local.astimezone(timezone("UTC"))
```

---

## Scheduling Edge Cases

| Scenario | Problem | Solution |
|---|---|---|
| Scheduler downtime (1 hour) | Missed recurring runs | On restart, check for missed windows; fire catch-up jobs or skip depending on policy |
| Clock drift across nodes | Jobs run slightly off-schedule | Use NTP; don't rely on wall clock for precise timing |
| Job takes longer than interval | Concurrent runs pile up | Concurrency policy: skip or replace |
| Large batch of delayed jobs trigger simultaneously | Queue spike | Schedule with small random jitter on enqueue |
| Recurring job no longer needed | Keeps running after feature removal | Soft-delete with `enabled=false`, hard-delete after confirming |

---

## Observability for Scheduling

- **Metric**: `scheduler_jobs_promoted_total` — jobs moved from delayed → ready per second
- **Metric**: `scheduler_lag_seconds` — difference between `run_at` and actual enqueue time
- **Alert**: scheduler lag > 30s (scheduler daemon may be stuck or crashed)
- **Alert**: recurring job missed > 2 expected runs (scheduler down or job definition broken)

---

## Real-World Tools

| Tool | Scheduling Support |
|---|---|
| **BullMQ** (Node/Redis) | Delayed jobs, repeatable jobs with cron |
| **Celery Beat** (Python) | Cron-style periodic tasks |
| **Sidekiq Pro** (Ruby) | Cron scheduling built-in |
| **Temporal** | Cron workflows, durable timers |
| **AWS EventBridge Scheduler** | Cron/rate expressions, invokes any AWS target |
| **Kubernetes CronJob** | Container-based recurring jobs |
