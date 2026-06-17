# Notification Delivery Service

Internal asynchronous HTTP notification middleware for reliably delivering business-system events to external HTTP providers.

## What It Builds

Business systems call this service instead of calling external providers directly. The API persists a notification and returns `202 Accepted`. Delivery workers later claim due notifications, call external HTTP APIs, retry failures, and record delivery jobs.

## Architecture

```text
Business System -> FastAPI -> notifications DB
                              ^
                              |
                     polling workers + Redis scheduler lock
                              |
                              v
                    External HTTP providers
```

The Redis lock protects only the short batch-claim phase. Workers release it before external HTTP delivery.

## Run Locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
docker compose up -d
cp .env.example .env
uvicorn app.main:app --reload
```

In another terminal:

```bash
source .venv/bin/activate
python -m app.worker
```

## Create A Notification

```bash
curl -X POST http://localhost:8000/notifications \
  -H 'Content-Type: application/json' \
  -d '{
    "caller": "billing-service",
    "dedup_key": "payment_123_crm_contact_paid",
    "url": "https://crm.example.com/contact/update",
    "method": "POST",
    "headers": {"Content-Type": "application/json"},
    "body": {"contact_id": "c_001", "status": "paid"}
  }'
```

## Delivery Semantics

The service provides at-least-once delivery. It can retry when HTTP calls fail, timeout, or return non-2xx. Duplicate delivery is possible if a worker crashes after sending a request but before updating the database.

## Core Trade-Off

The MVP uses a database task table plus Redis scheduler lock instead of Celery/RabbitMQ/Kafka. This keeps the first version small, keeps state queryable, and decouples task claiming from database-specific row locks. The trade-off is that the claim phase is briefly serialized and Redis is an extra dependency.
