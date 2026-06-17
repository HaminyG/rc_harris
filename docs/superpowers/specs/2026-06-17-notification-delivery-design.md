# API Notification Delivery System Design

## Background

Internal business systems need to notify external HTTP APIs when important events happen. Examples include notifying an ads platform after a successful user registration, notifying CRM after a subscription payment, and notifying an inventory system after an order.

Different providers have different URLs, headers, and body formats. Business systems do not need the external API response in their own synchronous path. They only need the notification request to be accepted and delivered as reliably as possible.

This project implements an internal asynchronous HTTP notification middleware. Business systems submit notification tasks through a unified API. The service persists the task, delivers it asynchronously, retries failures, records delivery history, and exposes status query and replay APIs.

## Goals

- Accept notification requests from internal business systems.
- Persist notification tasks before returning to callers.
- Deliver external HTTP requests asynchronously.
- Support multiple workers consuming pending work.
- Avoid multiple workers claiming the same batch of tasks.
- Retry transient failures with bounded backoff.
- Mark long-term failures explicitly.
- Provide task status and delivery job history.
- Support manual replay of failed notifications.
- Keep the first version small enough to be understandable and runnable.

## Non-Goals

- No exactly-once delivery guarantee.
- No general workflow engine.
- No visual admin dashboard in the first version.
- No full authentication or authorization system in the MVP.
- No dynamic template language.
- No provider-level rate limiting or circuit breaking in the MVP.
- No Celery, RabbitMQ, Kafka, or other message queue in the MVP.
- No synchronous return of external provider responses to business systems.
- No business semantic decisions, such as deciding what CRM state a payment should map to. That remains in the caller or provider adapter layer.

## Delivery Semantics

The service provides at-least-once delivery.

External HTTP calls can fail in ambiguous ways. If a worker sends a request and times out before receiving the response, the external provider may or may not have processed the request. Retrying is necessary to avoid losing the notification, but retrying can produce duplicate delivery.

The service therefore does not promise exactly-once delivery. It provides stable notification identifiers and idempotency keys so external providers or provider adapters can recognize duplicate notifications where supported.

## Architecture

```text
Business System
  |
  | POST /notifications or /provider-notifications
  v
FastAPI API Server
  |
  | durable accept: validate, deduplicate, insert DB row
  v
Database
  - notifications
  - notification_jobs
  ^
  |
Multiple Delivery Workers
  |
  | acquire Redis scheduler lock for batch claim only
  v
Redis
  - notification:scheduler:lock
  |
  | claim batch, release lock, deliver concurrently
  v
External HTTP Providers
```

The API server only performs durable acceptance. It validates the request, computes the deduplication fingerprint, writes a notification row, and returns `202 Accepted`. It never calls external providers in the caller's request path.

Delivery workers poll the database for due notifications. Multiple workers may run at the same time. A Redis scheduler lock protects the short batch-claim phase, so only one worker claims a batch at a time. The lock is released immediately after the database state is updated. External HTTP delivery happens after the lock is released, so delivery remains parallel across workers.

## Storage Model

### `notifications`

`notifications` is the source of truth for each business notification.

Fields:

- `id`: UUID primary key.
- `caller`: internal business system name.
- `provider`: optional provider name, such as `crm`.
- `event_type`: optional event type, such as `contact_paid`.
- `dedup_key`: optional business idempotency key from the caller.
- `dedup_fingerprint`: system-computed deduplication fingerprint.
- `url`: target HTTP URL.
- `method`: HTTP method, usually `POST`.
- `headers`: JSON object.
- `body`: JSON object.
- `status`: `pending`, `delivering`, `retrying`, `succeeded`, or `failed`.
- `attempt_count`: number of delivery attempts recorded so far.
- `max_retries`: fixed to 5 in the MVP.
- `next_attempt_at`: next time this task is eligible for delivery.
- `worker_id`: worker that currently owns a delivering task.
- `locked_until`: execution lease timeout for the current delivery attempt.
- `last_error`: latest error summary.
- `created_at`, `updated_at`, `succeeded_at`, `failed_at`.

Unique constraint:

```text
unique(caller, dedup_fingerprint)
```

Deduplication:

- If the caller provides `dedup_key`, the fingerprint is derived from `caller + dedup_key`.
- If the caller does not provide `dedup_key`, the fingerprint is derived from `caller + method + url + canonical_headers + canonical_body`.

The default fingerprint only deduplicates identical HTTP notification requests. It does not claim to understand business semantics.

### `notification_jobs`

`notification_jobs` records every actual delivery attempt.

Fields:

- `id`: UUID primary key.
- `notification_id`: foreign key to `notifications.id`.
- `job_no`: 1-based attempt number.
- `worker_id`: worker that executed the attempt.
- `status`: `running`, `succeeded`, or `failed`.
- `request_started_at`.
- `request_finished_at`.
- `duration_ms`.
- `response_status`.
- `response_body_excerpt`.
- `error_type`.
- `error_message`.
- `created_at`.

Historical jobs are retained even when a failed notification is manually replayed.

## Worker Scheduling

Each worker runs the same loop:

```text
1. Try to acquire Redis scheduler lock.
2. If lock is not acquired, sleep briefly and retry later.
3. If lock is acquired, recover expired delivering tasks.
4. Query a batch of due notifications.
5. Mark the batch as delivering in the database.
6. Commit the database transaction.
7. Release Redis scheduler lock.
8. Deliver the claimed notifications concurrently with local concurrency limits.
9. Update each notification and insert a notification_jobs record.
```

Redis scheduler lock:

```text
key: notification:scheduler:lock
value: {worker_id}:{uuid_token}
ttl: 5-10 seconds
```

The lock is released with compare-and-delete semantics:

```lua
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
```

The scheduler lock only protects the batch claim phase. It must not be held during external HTTP calls.

Due task query:

```text
status in ('pending', 'retrying')
and next_attempt_at <= now()
order by next_attempt_at asc, created_at asc
limit batch_size
```

Batch claim update:

```text
status = 'delivering'
worker_id = current_worker_id
locked_until = now + delivery_lease_seconds
updated_at = now
```

The update is still guarded by conditions:

```text
where id in (...)
and status in ('pending', 'retrying')
and next_attempt_at <= now()
```

Workers only execute notifications that were successfully updated to `delivering`.

Recommended MVP defaults:

- `batch_size = 20`
- `worker_concurrency = 5`
- `poll_interval_seconds = 2`
- `http_timeout_seconds = 10`
- `delivery_lease_seconds = 60`

## Worker Crash Recovery

`locked_until` is an execution lease timeout for one delivery attempt. It is generated by the system, not provided by callers.

If a worker crashes after claiming a notification, the row may remain stuck:

```text
status = delivering
worker_id = worker-A
locked_until < now()
```

Before each claim cycle, the worker that owns the scheduler lock recovers expired delivering tasks:

```text
delivering -> retrying
next_attempt_at = now
worker_id = null
locked_until = null
last_error = "delivery lease expired"
```

This may cause duplicate delivery if the previous worker sent the HTTP request but crashed before updating the database. That behavior is consistent with at-least-once delivery.

## Delivery Result Handling

Success:

- External HTTP status is 2xx.
- Insert a `notification_jobs` row with `status = succeeded`.
- Update notification to `succeeded`.
- Set `succeeded_at`.

Failure:

- Network error, timeout, or non-2xx response.
- Insert a `notification_jobs` row with `status = failed`.
- Increment `attempt_count`.
- Store `last_error`.

If retry budget remains:

```text
status = retrying
next_attempt_at = now + backoff
worker_id = null
locked_until = null
```

If retry budget is exhausted:

```text
status = failed
failed_at = now
worker_id = null
locked_until = null
```

## Retry Policy

The MVP uses a fixed retry policy. A notification gets one initial delivery attempt plus at most 5 retries:

```text
1st failed attempt: retry after 1 minute
2nd failed attempt: retry after 5 minutes
3rd failed attempt: retry after 15 minutes
4th failed attempt: retry after 1 hour
5th failed attempt: retry after 3 hours
6th failed attempt: failed
```

The first version does not let callers customize retry policy. This keeps system behavior predictable and avoids caller-provided retry settings overloading external providers.

## Provider Adapter Layer

The delivery core only understands standard HTTP requests:

```text
url
method
headers
body
```

Provider adapters are an optional layer above the delivery core:

```text
provider + event_type + payload
  -> adapter
  -> standard HTTP request
  -> delivery core
```

MVP implements direct HTTP notification creation as the main path and includes one small hard-coded provider adapter example.

Example provider request:

```json
{
  "caller": "billing-service",
  "provider": "crm",
  "event_type": "contact_paid",
  "dedup_key": "payment_123_crm_contact_paid",
  "payload": {
    "contact_id": "c_001",
    "payment_id": "payment_123"
  }
}
```

Example adapter output:

```json
{
  "url": "https://crm.example.com/contact/update",
  "method": "POST",
  "headers": {
    "Content-Type": "application/json"
  },
  "body": {
    "contact_id": "c_001",
    "status": "paid",
    "source_payment_id": "payment_123"
  }
}
```

The adapter does not own retry, scheduling, idempotency, or delivery state. It only converts business-shaped input into the standard HTTP request shape.

## API Design

### Create Direct Notification

```http
POST /notifications
```

Request:

```json
{
  "caller": "billing-service",
  "dedup_key": "payment_123_crm_contact_paid",
  "url": "https://crm.example.com/contact/update",
  "method": "POST",
  "headers": {
    "Authorization": "Bearer xxx",
    "Content-Type": "application/json"
  },
  "body": {
    "contact_id": "c_001",
    "status": "paid"
  }
}
```

Response:

```json
{
  "notification_id": "2b5df6a0-1d19-4f4b-a364-9a2ef1c4a001",
  "status": "pending",
  "duplicated": false
}
```

Duplicate response:

```json
{
  "notification_id": "2b5df6a0-1d19-4f4b-a364-9a2ef1c4a001",
  "status": "pending",
  "duplicated": true
}
```

### Create Provider Notification

```http
POST /provider-notifications
```

This endpoint resolves `provider + event_type + payload` into a standard HTTP request, then reuses the same creation path as `POST /notifications`.

### Get Notification

```http
GET /notifications/{id}
```

Returns the current notification state, attempt count, retry budget, next attempt time, and last error.

### Get Notification Jobs

```http
GET /notifications/{id}/jobs
```

Returns delivery attempt history.

### Replay Failed Notification

```http
POST /notifications/{id}/replay
```

Only `failed` notifications can be replayed.

Replay behavior:

- Keep existing `notification_jobs`.
- Reset `attempt_count` to 0.
- Set `status = pending`.
- Set `next_attempt_at = now`.
- Clear `worker_id`, `locked_until`, `failed_at`, and `last_error`.

## Why Redis Scheduler Lock

The MVP uses Redis as a scheduler lock rather than a message queue.

Reasons:

- The database remains the source of truth for notification state and history.
- Workers can poll the database and claim tasks in batches.
- Redis lock prevents multiple workers from claiming the same pending batch.
- The lock scope is small and easy to reason about.
- Task execution remains parallel because the lock is released before HTTP delivery.
- Claim mutual exclusion is not tied to a specific database row-locking feature.

Trade-offs:

- Claiming is briefly serialized.
- Redis is an additional dependency.
- The system must release locks safely with owner tokens.
- The database still needs defensive status checks when claiming tasks.

This is acceptable for the first version because the goal is a reliable and understandable delivery service, not a high-throughput general task platform.

## Future Evolution

If traffic or complexity grows, the system can evolve in stages:

1. Split the global scheduler lock into provider-level or shard-level locks:

   ```text
   notification:scheduler:lock:{provider}
   notification:scheduler:lock:{shard_id}
   ```

2. Add provider-level timeout, retry, rate limit, and circuit breaker settings.
3. Add metrics for pending count, retrying count, failed count, delivery latency, and provider error rate.
4. Add an admin UI for failed notifications and replay.
5. Introduce a message queue if database polling becomes the bottleneck.
6. Use an outbox pattern if API acceptance and asynchronous dispatch are separated later.
7. Move hard-coded provider adapters into versioned configuration once provider count and change frequency justify it.

## Testing Strategy

Unit tests:

- Deduplication fingerprint generation.
- Provider adapter conversion.
- Retry backoff calculation.
- State transition rules.

Integration tests:

- Create notification returns `202 Accepted` and persists a row.
- Duplicate create returns the existing notification.
- Worker claims due notifications and marks them `delivering`.
- 2xx provider response marks notification `succeeded`.
- Non-2xx or timeout creates a failed job and schedules retry.
- Exhausted retry budget leads to `failed`.
- Replay failed notification resets it to `pending`.
- Expired `delivering` notification is recovered.

Concurrency tests:

- Multiple workers attempt claim with Redis scheduler lock.
- Only one worker claims a batch at a time.
- Workers only execute rows successfully marked as `delivering`.

## AI Usage Notes To Include In Final Submission

AI helped with:

- Clarifying the assignment requirements.
- Separating durable acceptance from asynchronous delivery.
- Comparing Celery/message-queue, database polling, and Redis-lock-based designs.
- Identifying at-least-once as the right delivery semantic.
- Surfacing worker crash recovery and idempotency trade-offs.

AI suggestions not adopted:

- A full Celery/RabbitMQ based implementation for the MVP, because it adds infrastructure and outbox complexity beyond the assignment scope.
- Exactly-once delivery, because external HTTP calls cannot provide that guarantee reliably.
- A generic dynamic template engine, because it adds security and complexity risks for the first version.
- Per-request retry policies, because they make system behavior less predictable.

Key human decisions:

- Use Redis scheduler lock to decouple batch claim mutual exclusion from database-specific locking features.
- Keep Redis lock scope limited to batch claim, not HTTP execution.
- Use `notifications` and `notification_jobs` naming.
- Provide both direct HTTP notification creation and one small provider adapter example.
- Keep the system as an engineering-judgment MVP rather than a broad notification platform.
