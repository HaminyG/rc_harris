# AI Usage Notes

AI helped with:

- Understanding the assignment requirements.
- Separating durable acceptance from asynchronous delivery.
- Comparing message queue, database polling, and Redis scheduler lock designs.
- Identifying at-least-once as the realistic delivery semantic.
- Surfacing worker crash recovery, deduplication, and replay concerns.

AI suggestions not adopted:

- A full Celery/RabbitMQ implementation for the MVP, because it adds infrastructure and outbox complexity beyond this assignment's scope.
- Exactly-once delivery, because external HTTP calls cannot reliably guarantee it.
- A dynamic template engine, because it increases security and maintenance risk.
- Per-request retry policies, because they make system behavior less predictable.

Key human decisions:

- Use `notifications` and `notification_jobs` as the core tables.
- Use Redis as a scheduler lock to hold the batch claim phase.
- Release the Redis lock before external HTTP delivery.
- Use `locked_until` as an execution lease timeout for worker crash recovery.
- Keep provider templating as one small adapter example over the direct HTTP request core.
