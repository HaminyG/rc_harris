# Notification Delivery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a FastAPI-based asynchronous HTTP notification delivery MVP with durable storage, Redis scheduler locking, polling workers, retries, provider adapter example, query APIs, and replay.

**Architecture:** The API layer performs durable accept only: validate, deduplicate, insert a notification, and return `202`. Multiple workers poll due notifications; a Redis scheduler lock serializes only the batch-claim phase, then workers release the lock and deliver HTTP requests concurrently. PostgreSQL stores notification state and delivery job history; Redis stores only the short scheduler lock.

**Tech Stack:** Python 3.11+, FastAPI, SQLAlchemy asyncio, asyncpg, Redis asyncio client, httpx, Pydantic Settings, Alembic-free SQLAlchemy metadata create for MVP, pytest, pytest-asyncio, respx, fakeredis.

---

## File Structure

- `pyproject.toml`: package metadata, dependencies, pytest config, lint/type command targets.
- `.gitignore`: Python, local env, database, and editor ignores.
- `README.md`: assignment-facing design summary, run commands, API examples, engineering trade-offs.
- `AI_USAGE.md`: required AI usage explanation for the assignment.
- `docker-compose.yml`: local Postgres and Redis.
- `.env.example`: local configuration sample.
- `app/__init__.py`: package marker.
- `app/main.py`: FastAPI app factory and router registration.
- `app/config.py`: environment-driven settings.
- `app/models.py`: SQLAlchemy models and enums.
- `app/schemas.py`: request and response Pydantic schemas.
- `app/db.py`: async engine/session creation and schema initialization.
- `app/fingerprint.py`: canonical JSON and dedup fingerprint generation.
- `app/retry.py`: fixed retry schedule logic.
- `app/repository.py`: notification persistence, idempotent create, query, replay, claim, status updates.
- `app/providers.py`: direct request normalization and one CRM provider adapter.
- `app/lock.py`: Redis scheduler lock with owner-token compare-and-delete.
- `app/delivery.py`: single notification HTTP delivery attempt.
- `app/worker.py`: polling worker loop and batch execution.
- `tests/conftest.py`: shared in-memory async test database, session maker, fake Redis, FastAPI client fixtures.
- `tests/helpers.py`: shared test payload builders.
- `tests/test_fingerprint.py`: dedup canonicalization tests.
- `tests/test_retry.py`: retry policy tests.
- `tests/test_repository.py`: idempotent creation, replay, claim, recovery tests.
- `tests/test_api.py`: create/query/jobs/replay/provider endpoint tests.
- `tests/test_lock.py`: Redis lock safety tests.
- `tests/test_delivery.py`: HTTP delivery success/failure tests.
- `tests/test_worker.py`: worker claim and delivery orchestration tests.

## Task 1: Project Scaffold

**Files:**
- Create: `pyproject.toml`
- Create: `.gitignore`
- Create: `.env.example`
- Create: `app/__init__.py`
- Create: `app/config.py`
- Test: `tests/test_config.py`

- [ ] **Step 1: Write the failing config test**

Create `tests/test_config.py`:

```python
from app.config import Settings


def test_settings_defaults_are_mvp_safe():
    settings = Settings()

    assert settings.app_name == "Notification Delivery Service"
    assert settings.database_url.startswith("postgresql+asyncpg://")
    assert settings.redis_url == "redis://localhost:6379/0"
    assert settings.batch_size == 20
    assert settings.worker_concurrency == 5
    assert settings.scheduler_lock_key == "notification:scheduler:lock"
    assert settings.http_timeout_seconds == 10
    assert settings.delivery_lease_seconds == 60
    assert settings.max_retries == 5
```

- [ ] **Step 2: Run the config test and verify it fails**

Run:

```bash
pytest tests/test_config.py -v
```

Expected: FAIL with `ModuleNotFoundError: No module named 'app'`.

- [ ] **Step 3: Add project metadata and dependencies**

Create `pyproject.toml`:

```toml
[build-system]
requires = ["setuptools>=69"]
build-backend = "setuptools.build_meta"

[project]
name = "notification-delivery-service"
version = "0.1.0"
description = "Internal asynchronous HTTP notification delivery MVP"
requires-python = ">=3.11"
dependencies = [
  "fastapi>=0.115.0",
  "uvicorn[standard]>=0.30.0",
  "sqlalchemy[asyncio]>=2.0.30",
  "asyncpg>=0.29.0",
  "redis>=5.0.0",
  "httpx>=0.27.0",
  "pydantic-settings>=2.3.0",
]

[project.optional-dependencies]
dev = [
  "pytest>=8.2.0",
  "pytest-asyncio>=0.23.0",
  "respx>=0.21.0",
  "fakeredis>=2.23.0",
  "aiosqlite>=0.20.0",
  "ruff>=0.5.0",
]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]

[tool.ruff]
line-length = 100
target-version = "py311"
```

Create `.gitignore`:

```gitignore
.DS_Store
.env
.venv/
__pycache__/
*.py[cod]
.pytest_cache/
.ruff_cache/
htmlcov/
.coverage
*.sqlite
*.db
```

Create `.env.example`:

```dotenv
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/notifications
REDIS_URL=redis://localhost:6379/0
BATCH_SIZE=20
WORKER_CONCURRENCY=5
POLL_INTERVAL_SECONDS=2
SCHEDULER_LOCK_TTL_SECONDS=10
HTTP_TIMEOUT_SECONDS=10
DELIVERY_LEASE_SECONDS=60
MAX_RETRIES=5
```

- [ ] **Step 4: Add package and settings implementation**

Create `app/__init__.py`:

```python
"""Notification delivery service package."""
```

Create `app/config.py`:

```python
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "Notification Delivery Service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/notifications"
    redis_url: str = "redis://localhost:6379/0"

    batch_size: int = 20
    worker_concurrency: int = 5
    poll_interval_seconds: float = 2.0
    scheduler_lock_key: str = "notification:scheduler:lock"
    scheduler_lock_ttl_seconds: int = 10
    http_timeout_seconds: float = 10.0
    delivery_lease_seconds: int = 60
    max_retries: int = 5


settings = Settings()
```

- [ ] **Step 5: Run scaffold test**

Run:

```bash
pytest tests/test_config.py -v
```

Expected: PASS.

- [ ] **Step 6: Commit scaffold**

Run:

```bash
git add pyproject.toml .gitignore .env.example app/__init__.py app/config.py tests/test_config.py
git commit -m "chore: scaffold notification service project"
```

## Task 2: Fingerprint And Retry Pure Logic

**Files:**
- Create: `app/fingerprint.py`
- Create: `app/retry.py`
- Test: `tests/test_fingerprint.py`
- Test: `tests/test_retry.py`

- [ ] **Step 1: Write failing fingerprint tests**

Create `tests/test_fingerprint.py`:

```python
from app.fingerprint import canonical_json, build_dedup_fingerprint


def test_canonical_json_sorts_nested_keys():
    left = {"b": 2, "a": {"d": 4, "c": 3}}
    right = {"a": {"c": 3, "d": 4}, "b": 2}

    assert canonical_json(left) == canonical_json(right)


def test_dedup_key_takes_precedence_over_request_content():
    first = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key="payment-1",
        method="POST",
        url="https://crm.example.com/a",
        headers={"Authorization": "old"},
        body={"value": 1},
    )
    second = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key="payment-1",
        method="POST",
        url="https://crm.example.com/b",
        headers={"Authorization": "new"},
        body={"value": 2},
    )

    assert first == second


def test_request_fingerprint_changes_for_different_body_without_dedup_key():
    first = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key=None,
        method="POST",
        url="https://crm.example.com/contact",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c1"},
    )
    second = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key=None,
        method="POST",
        url="https://crm.example.com/contact",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c2"},
    )

    assert first != second
```

- [ ] **Step 2: Write failing retry tests**

Create `tests/test_retry.py`:

```python
from datetime import UTC, datetime, timedelta

from app.retry import RetryDecision, get_retry_delay, next_retry_decision


def test_retry_delays_are_fixed():
    assert get_retry_delay(1) == timedelta(minutes=1)
    assert get_retry_delay(2) == timedelta(minutes=5)
    assert get_retry_delay(3) == timedelta(minutes=15)
    assert get_retry_delay(4) == timedelta(hours=1)
    assert get_retry_delay(5) == timedelta(hours=3)


def test_retry_decision_schedules_until_budget_exhausted():
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)

    retry = next_retry_decision(failed_attempt_count=5, max_retries=5, now=now)
    failed = next_retry_decision(failed_attempt_count=6, max_retries=5, now=now)

    assert retry == RetryDecision(should_retry=True, next_attempt_at=now + timedelta(hours=3))
    assert failed == RetryDecision(should_retry=False, next_attempt_at=None)
```

- [ ] **Step 3: Run pure logic tests and verify they fail**

Run:

```bash
pytest tests/test_fingerprint.py tests/test_retry.py -v
```

Expected: FAIL with imports missing for `app.fingerprint` and `app.retry`.

- [ ] **Step 4: Implement fingerprint logic**

Create `app/fingerprint.py`:

```python
import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> str:
    return json.dumps(value or {}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def build_dedup_fingerprint(
    *,
    caller: str,
    dedup_key: str | None,
    method: str,
    url: str,
    headers: dict[str, Any] | None,
    body: dict[str, Any] | None,
) -> str:
    if dedup_key:
        raw = f"business:{caller}:{dedup_key}"
    else:
        raw = ":".join(
            [
                "request",
                caller,
                method.upper(),
                url,
                canonical_json(headers),
                canonical_json(body),
            ]
        )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
```

- [ ] **Step 5: Implement retry logic**

Create `app/retry.py`:

```python
from dataclasses import dataclass
from datetime import datetime, timedelta


RETRY_DELAYS: tuple[timedelta, ...] = (
    timedelta(minutes=1),
    timedelta(minutes=5),
    timedelta(minutes=15),
    timedelta(hours=1),
    timedelta(hours=3),
)


@dataclass(frozen=True)
class RetryDecision:
    should_retry: bool
    next_attempt_at: datetime | None


def get_retry_delay(failed_attempt_count: int) -> timedelta:
    if failed_attempt_count < 1:
        raise ValueError("failed_attempt_count must be at least 1")
    index = min(failed_attempt_count, len(RETRY_DELAYS)) - 1
    return RETRY_DELAYS[index]


def next_retry_decision(
    *,
    failed_attempt_count: int,
    max_retries: int,
    now: datetime,
) -> RetryDecision:
    if failed_attempt_count > max_retries:
        return RetryDecision(should_retry=False, next_attempt_at=None)
    return RetryDecision(
        should_retry=True,
        next_attempt_at=now + get_retry_delay(failed_attempt_count),
    )
```

- [ ] **Step 6: Run pure logic tests**

Run:

```bash
pytest tests/test_fingerprint.py tests/test_retry.py -v
```

Expected: PASS.

- [ ] **Step 7: Commit pure logic**

Run:

```bash
git add app/fingerprint.py app/retry.py tests/test_fingerprint.py tests/test_retry.py
git commit -m "feat: add fingerprint and retry policy"
```

## Task 3: Database Models And Session Setup

**Files:**
- Create: `app/models.py`
- Create: `app/db.py`
- Modify: `tests/conftest.py`
- Test: `tests/test_models.py`

- [ ] **Step 1: Write failing model metadata test**

Create `tests/test_models.py`:

```python
from app.models import Base, Notification, NotificationJob, NotificationStatus, JobStatus


def test_model_tables_are_named_for_assignment():
    assert Notification.__tablename__ == "notifications"
    assert NotificationJob.__tablename__ == "notification_jobs"
    assert "notifications" in Base.metadata.tables
    assert "notification_jobs" in Base.metadata.tables


def test_status_values_are_stable_strings():
    assert NotificationStatus.PENDING.value == "pending"
    assert NotificationStatus.DELIVERING.value == "delivering"
    assert NotificationStatus.RETRYING.value == "retrying"
    assert NotificationStatus.SUCCEEDED.value == "succeeded"
    assert NotificationStatus.FAILED.value == "failed"
    assert JobStatus.RUNNING.value == "running"
    assert JobStatus.SUCCEEDED.value == "succeeded"
    assert JobStatus.FAILED.value == "failed"
```

- [ ] **Step 2: Run model test and verify it fails**

Run:

```bash
pytest tests/test_models.py -v
```

Expected: FAIL because `app.models` does not exist.

- [ ] **Step 3: Implement SQLAlchemy models**

Create `app/models.py`:

```python
from datetime import datetime
from enum import StrEnum
from uuid import uuid4

from sqlalchemy import JSON, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class NotificationStatus(StrEnum):
    PENDING = "pending"
    DELIVERING = "delivering"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class JobStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Notification(Base):
    __tablename__ = "notifications"
    __table_args__ = (
        UniqueConstraint("caller", "dedup_fingerprint", name="uq_notifications_caller_fingerprint"),
        Index("ix_notifications_due", "status", "next_attempt_at", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    caller: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    provider: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    event_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dedup_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    dedup_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)

    url: Mapped[str] = mapped_column(Text, nullable=False)
    method: Mapped[str] = mapped_column(String(12), nullable=False)
    headers: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    body: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)

    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)

    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )
    succeeded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    jobs: Mapped[list["NotificationJob"]] = relationship(back_populates="notification")


class NotificationJob(Base):
    __tablename__ = "notification_jobs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    notification_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("notifications.id"),
        nullable=False,
        index=True,
    )
    job_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    request_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    request_finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    response_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    response_body_excerpt: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    notification: Mapped[Notification] = relationship(back_populates="jobs")
```

- [ ] **Step 4: Implement async DB helpers**

Create `app/db.py`:

```python
from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.models import Base


def create_engine(database_url: str | None = None) -> AsyncEngine:
    return create_async_engine(database_url or settings.database_url, echo=False)


engine = create_engine()
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


async def init_models(db_engine: AsyncEngine = engine) -> None:
    async with db_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:
        yield session
```

- [ ] **Step 5: Run model tests**

Run:

```bash
pytest tests/test_models.py -v
```

Expected: PASS.

- [ ] **Step 6: Commit models**

Run:

```bash
git add app/models.py app/db.py tests/test_models.py
git commit -m "feat: add notification database models"
```

## Task 4: Repository Persistence And Claiming

**Files:**
- Create: `app/repository.py`
- Modify: `tests/conftest.py`
- Create: `tests/helpers.py`
- Test: `tests/test_repository.py`

- [ ] **Step 1: Add async test database fixture**

Create `tests/conftest.py`:

```python
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.models import Base


@pytest.fixture
async def session_maker():
    engine = create_async_engine(
        "sqlite+aiosqlite://",
        echo=False,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    maker = async_sessionmaker(engine, expire_on_commit=False)
    yield maker
    await engine.dispose()


@pytest.fixture
async def session(session_maker):
    async with session_maker() as db_session:
        yield db_session
```

- [ ] **Step 2: Add shared test helper**

Create `tests/helpers.py`:

```python
from app.repository import NotificationCreate


def sample_create(dedup_key: str | None = "payment-1") -> NotificationCreate:
    return NotificationCreate(
        caller="billing-service",
        provider=None,
        event_type=None,
        dedup_key=dedup_key,
        url="https://crm.example.com/contact/update",
        method="POST",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c_001", "status": "paid"},
    )
```

- [ ] **Step 3: Write failing repository tests**

Create `tests/test_repository.py`:

```python
from datetime import UTC, datetime, timedelta

import pytest

from app.models import NotificationStatus
from app.repository import NotificationRepository
from tests.helpers import sample_create


@pytest.mark.asyncio
async def test_create_is_idempotent_for_same_dedup_key(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)

    first, first_duplicate = await repo.create_notification(sample_create(), now=now, max_retries=5)
    second, second_duplicate = await repo.create_notification(sample_create(), now=now, max_retries=5)

    assert first.id == second.id
    assert first_duplicate is False
    assert second_duplicate is True


@pytest.mark.asyncio
async def test_claim_due_notifications_marks_delivering(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)

    claimed = await repo.claim_due_notifications(
        worker_id="worker-1",
        batch_size=20,
        lease_until=now + timedelta(seconds=60),
        now=now,
    )

    assert [item.id for item in claimed] == [notification.id]
    assert claimed[0].status == NotificationStatus.DELIVERING.value
    assert claimed[0].worker_id == "worker-1"


@pytest.mark.asyncio
async def test_expired_delivering_tasks_are_recovered(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    await repo.claim_due_notifications(
        worker_id="worker-1",
        batch_size=20,
        lease_until=now - timedelta(seconds=1),
        now=now,
    )

    recovered = await repo.recover_expired_delivering(now=now)
    refreshed = await repo.get_notification(notification.id)

    assert recovered == 1
    assert refreshed.status == NotificationStatus.RETRYING.value
    assert refreshed.worker_id is None
    assert refreshed.locked_until is None


@pytest.mark.asyncio
async def test_replay_failed_notification_resets_for_new_attempts(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    await repo.mark_failed(notification.id, attempt_count=6, error="provider down", now=now)

    replayed = await repo.replay_failed(notification.id, now=now + timedelta(minutes=5))

    assert replayed.status == NotificationStatus.PENDING.value
    assert replayed.attempt_count == 0
    assert replayed.next_attempt_at == now + timedelta(minutes=5)
    assert replayed.failed_at is None
```

- [ ] **Step 4: Run repository tests and verify they fail**

Run:

```bash
pytest tests/test_repository.py -v
```

Expected: FAIL because `app.repository` does not exist.

- [ ] **Step 5: Implement repository**

Create `app/repository.py`:

```python
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.fingerprint import build_dedup_fingerprint
from app.models import Notification, NotificationJob, NotificationStatus


@dataclass(frozen=True)
class NotificationCreate:
    caller: str
    provider: str | None
    event_type: str | None
    dedup_key: str | None
    url: str
    method: str
    headers: dict[str, Any]
    body: dict[str, Any]


@dataclass(frozen=True)
class JobResult:
    worker_id: str
    job_no: int
    status: str
    request_started_at: datetime
    request_finished_at: datetime
    duration_ms: int
    response_status: int | None = None
    response_body_excerpt: str | None = None
    error_type: str | None = None
    error_message: str | None = None


class NotificationRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create_notification(
        self,
        data: NotificationCreate,
        *,
        now: datetime,
        max_retries: int,
    ) -> tuple[Notification, bool]:
        fingerprint = build_dedup_fingerprint(
            caller=data.caller,
            dedup_key=data.dedup_key,
            method=data.method,
            url=data.url,
            headers=data.headers,
            body=data.body,
        )
        notification = Notification(
            caller=data.caller,
            provider=data.provider,
            event_type=data.event_type,
            dedup_key=data.dedup_key,
            dedup_fingerprint=fingerprint,
            url=data.url,
            method=data.method.upper(),
            headers=data.headers,
            body=data.body,
            status=NotificationStatus.PENDING.value,
            attempt_count=0,
            max_retries=max_retries,
            next_attempt_at=now,
        )
        self.session.add(notification)
        try:
            await self.session.commit()
            await self.session.refresh(notification)
            return notification, False
        except IntegrityError:
            await self.session.rollback()
            existing = await self.get_by_fingerprint(data.caller, fingerprint)
            return existing, True

    async def get_by_fingerprint(self, caller: str, fingerprint: str) -> Notification:
        result = await self.session.execute(
            select(Notification).where(
                Notification.caller == caller,
                Notification.dedup_fingerprint == fingerprint,
            )
        )
        return result.scalar_one()

    async def get_notification(self, notification_id: str) -> Notification:
        result = await self.session.execute(
            select(Notification)
            .where(Notification.id == notification_id)
            .execution_options(populate_existing=True)
        )
        return result.scalar_one()

    async def list_jobs(self, notification_id: str) -> list[NotificationJob]:
        result = await self.session.execute(
            select(NotificationJob)
            .where(NotificationJob.notification_id == notification_id)
            .order_by(NotificationJob.job_no.asc())
        )
        return list(result.scalars())

    async def recover_expired_delivering(self, *, now: datetime) -> int:
        result = await self.session.execute(
            update(Notification)
            .where(
                Notification.status == NotificationStatus.DELIVERING.value,
                Notification.locked_until < now,
            )
            .values(
                status=NotificationStatus.RETRYING.value,
                next_attempt_at=now,
                worker_id=None,
                locked_until=None,
                last_error="delivery lease expired",
            )
        )
        await self.session.commit()
        return result.rowcount or 0

    async def claim_due_notifications(
        self,
        *,
        worker_id: str,
        batch_size: int,
        lease_until: datetime,
        now: datetime,
    ) -> list[Notification]:
        result = await self.session.execute(
            select(Notification.id)
            .where(
                Notification.status.in_(
                    [NotificationStatus.PENDING.value, NotificationStatus.RETRYING.value]
                ),
                Notification.next_attempt_at <= now,
            )
            .order_by(Notification.next_attempt_at.asc(), Notification.created_at.asc())
            .limit(batch_size)
        )
        ids = [row[0] for row in result.all()]
        if not ids:
            return []

        await self.session.execute(
            update(Notification)
            .where(
                Notification.id.in_(ids),
                Notification.status.in_(
                    [NotificationStatus.PENDING.value, NotificationStatus.RETRYING.value]
                ),
                Notification.next_attempt_at <= now,
            )
            .values(
                status=NotificationStatus.DELIVERING.value,
                worker_id=worker_id,
                locked_until=lease_until,
            )
        )
        await self.session.commit()
        claimed = await self.session.execute(
            select(Notification)
            .where(
                Notification.id.in_(ids),
                Notification.status == NotificationStatus.DELIVERING.value,
                Notification.worker_id == worker_id,
            )
            .order_by(Notification.next_attempt_at.asc(), Notification.created_at.asc())
        )
        return list(claimed.scalars())

    async def add_job(self, notification_id: str, result: JobResult) -> NotificationJob:
        job = NotificationJob(
            notification_id=notification_id,
            job_no=result.job_no,
            worker_id=result.worker_id,
            status=result.status,
            request_started_at=result.request_started_at,
            request_finished_at=result.request_finished_at,
            duration_ms=result.duration_ms,
            response_status=result.response_status,
            response_body_excerpt=result.response_body_excerpt,
            error_type=result.error_type,
            error_message=result.error_message,
        )
        self.session.add(job)
        return job

    async def mark_succeeded(
        self,
        notification_id: str,
        *,
        attempt_count: int,
        now: datetime,
    ) -> Notification:
        notification = await self.get_notification(notification_id)
        notification.status = NotificationStatus.SUCCEEDED.value
        notification.attempt_count = attempt_count
        notification.succeeded_at = now
        notification.worker_id = None
        notification.locked_until = None
        notification.last_error = None
        await self.session.commit()
        await self.session.refresh(notification)
        return notification

    async def mark_retrying(
        self,
        notification_id: str,
        *,
        attempt_count: int,
        next_attempt_at: datetime,
        error: str,
    ) -> Notification:
        notification = await self.get_notification(notification_id)
        notification.status = NotificationStatus.RETRYING.value
        notification.attempt_count = attempt_count
        notification.next_attempt_at = next_attempt_at
        notification.worker_id = None
        notification.locked_until = None
        notification.last_error = error
        await self.session.commit()
        await self.session.refresh(notification)
        return notification

    async def mark_failed(
        self,
        notification_id: str,
        *,
        attempt_count: int,
        error: str,
        now: datetime,
    ) -> Notification:
        notification = await self.get_notification(notification_id)
        notification.status = NotificationStatus.FAILED.value
        notification.attempt_count = attempt_count
        notification.failed_at = now
        notification.worker_id = None
        notification.locked_until = None
        notification.last_error = error
        await self.session.commit()
        await self.session.refresh(notification)
        return notification

    async def replay_failed(self, notification_id: str, *, now: datetime) -> Notification:
        notification = await self.get_notification(notification_id)
        if notification.status != NotificationStatus.FAILED.value:
            raise ValueError("only failed notifications can be replayed")
        notification.status = NotificationStatus.PENDING.value
        notification.attempt_count = 0
        notification.next_attempt_at = now
        notification.worker_id = None
        notification.locked_until = None
        notification.failed_at = None
        notification.last_error = None
        await self.session.commit()
        await self.session.refresh(notification)
        return notification
```

- [ ] **Step 6: Run repository tests**

Run:

```bash
pytest tests/test_repository.py -v
```

Expected: PASS.

- [ ] **Step 7: Commit repository**

Run:

```bash
git add app/repository.py tests/conftest.py tests/helpers.py tests/test_repository.py app/models.py
git commit -m "feat: add notification repository"
```

## Task 5: Redis Scheduler Lock

**Files:**
- Create: `app/lock.py`
- Test: `tests/test_lock.py`

- [ ] **Step 1: Write failing lock tests**

Create `tests/test_lock.py`:

```python
import pytest
from fakeredis.aioredis import FakeRedis

from app.lock import RedisSchedulerLock


@pytest.mark.asyncio
async def test_lock_acquire_blocks_second_owner():
    redis = FakeRedis()
    lock = RedisSchedulerLock(redis, key="notification:scheduler:lock", ttl_seconds=10)

    first = await lock.acquire(worker_id="worker-a")
    second = await lock.acquire(worker_id="worker-b")

    assert first is not None
    assert second is None


@pytest.mark.asyncio
async def test_lock_release_only_deletes_matching_token():
    redis = FakeRedis()
    lock = RedisSchedulerLock(redis, key="notification:scheduler:lock", ttl_seconds=10)
    first = await lock.acquire(worker_id="worker-a")

    wrong_release = await lock.release("worker-b:wrong")
    right_release = await lock.release(first)

    assert wrong_release is False
    assert right_release is True
    assert await redis.get("notification:scheduler:lock") is None
```

- [ ] **Step 2: Run lock tests and verify they fail**

Run:

```bash
pytest tests/test_lock.py -v
```

Expected: FAIL because `app.lock` does not exist.

- [ ] **Step 3: Implement Redis lock**

Create `app/lock.py`:

```python
from uuid import uuid4

from redis.asyncio import Redis


RELEASE_SCRIPT = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
"""


class RedisSchedulerLock:
    def __init__(self, redis: Redis, *, key: str, ttl_seconds: int):
        self.redis = redis
        self.key = key
        self.ttl_seconds = ttl_seconds

    async def acquire(self, *, worker_id: str) -> str | None:
        token = f"{worker_id}:{uuid4()}"
        acquired = await self.redis.set(self.key, token, ex=self.ttl_seconds, nx=True)
        if acquired:
            return token
        return None

    async def release(self, token: str) -> bool:
        result = await self.redis.eval(RELEASE_SCRIPT, 1, self.key, token)
        return result == 1
```

- [ ] **Step 4: Run lock tests**

Run:

```bash
pytest tests/test_lock.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit lock manager**

Run:

```bash
git add app/lock.py tests/test_lock.py
git commit -m "feat: add redis scheduler lock"
```

## Task 6: Provider Adapter And Schemas

**Files:**
- Create: `app/schemas.py`
- Create: `app/providers.py`
- Test: `tests/test_providers.py`

- [ ] **Step 1: Write failing provider tests**

Create `tests/test_providers.py`:

```python
import pytest

from app.providers import ProviderRequest, resolve_provider_request


def test_crm_contact_paid_adapter_outputs_standard_http_request():
    request = ProviderRequest(
        caller="billing-service",
        provider="crm",
        event_type="contact_paid",
        dedup_key="payment_123_crm_contact_paid",
        payload={"contact_id": "c_001", "payment_id": "payment_123"},
    )

    resolved = resolve_provider_request(request)

    assert resolved.url == "https://crm.example.com/contact/update"
    assert resolved.method == "POST"
    assert resolved.headers == {"Content-Type": "application/json"}
    assert resolved.body == {
        "contact_id": "c_001",
        "status": "paid",
        "source_payment_id": "payment_123",
    }


def test_unknown_provider_event_is_rejected():
    request = ProviderRequest(
        caller="billing-service",
        provider="crm",
        event_type="unknown",
        dedup_key=None,
        payload={"contact_id": "c_001"},
    )

    with pytest.raises(ValueError, match="unsupported provider event"):
        resolve_provider_request(request)
```

- [ ] **Step 2: Run provider tests and verify they fail**

Run:

```bash
pytest tests/test_providers.py -v
```

Expected: FAIL because `app.providers` does not exist.

- [ ] **Step 3: Implement API schemas**

Create `app/schemas.py`:

```python
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, HttpUrl


class NotificationCreateRequest(BaseModel):
    caller: str = Field(min_length=1, max_length=128)
    dedup_key: str | None = Field(default=None, max_length=256)
    url: HttpUrl
    method: str = "POST"
    headers: dict[str, Any] = Field(default_factory=dict)
    body: dict[str, Any] = Field(default_factory=dict)


class ProviderNotificationCreateRequest(BaseModel):
    caller: str = Field(min_length=1, max_length=128)
    provider: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=128)
    dedup_key: str | None = Field(default=None, max_length=256)
    payload: dict[str, Any] = Field(default_factory=dict)


class NotificationCreateResponse(BaseModel):
    notification_id: str
    status: str
    duplicated: bool


class NotificationResponse(BaseModel):
    notification_id: str
    caller: str
    provider: str | None
    event_type: str | None
    status: str
    attempt_count: int
    max_retries: int
    next_attempt_at: datetime
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class NotificationJobResponse(BaseModel):
    job_id: str
    notification_id: str
    job_no: int
    worker_id: str
    status: str
    response_status: int | None
    error_type: str | None
    error_message: str | None
    duration_ms: int | None
    created_at: datetime
```

- [ ] **Step 4: Implement provider adapter**

Create `app/providers.py`:

```python
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StandardHttpRequest:
    caller: str
    provider: str | None
    event_type: str | None
    dedup_key: str | None
    url: str
    method: str
    headers: dict[str, Any]
    body: dict[str, Any]


@dataclass(frozen=True)
class ProviderRequest:
    caller: str
    provider: str
    event_type: str
    dedup_key: str | None
    payload: dict[str, Any]


def resolve_provider_request(request: ProviderRequest) -> StandardHttpRequest:
    if request.provider == "crm" and request.event_type == "contact_paid":
        contact_id = request.payload.get("contact_id")
        payment_id = request.payload.get("payment_id")
        if not contact_id or not payment_id:
            raise ValueError("crm contact_paid requires contact_id and payment_id")
        return StandardHttpRequest(
            caller=request.caller,
            provider=request.provider,
            event_type=request.event_type,
            dedup_key=request.dedup_key,
            url="https://crm.example.com/contact/update",
            method="POST",
            headers={"Content-Type": "application/json"},
            body={
                "contact_id": contact_id,
                "status": "paid",
                "source_payment_id": payment_id,
            },
        )
    raise ValueError("unsupported provider event")
```

- [ ] **Step 5: Run provider tests**

Run:

```bash
pytest tests/test_providers.py -v
```

Expected: PASS.

- [ ] **Step 6: Commit provider layer**

Run:

```bash
git add app/schemas.py app/providers.py tests/test_providers.py
git commit -m "feat: add provider adapter"
```

## Task 7: FastAPI Endpoints

**Files:**
- Create: `app/main.py`
- Modify: `app/repository.py`
- Test: `tests/test_api.py`

- [ ] **Step 1: Write failing API tests**

Create `tests/test_api.py`:

```python
from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import create_app
from app.repository import NotificationRepository


@pytest.mark.asyncio
async def test_create_notification_returns_accepted(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/notifications",
            json={
                "caller": "billing-service",
                "dedup_key": "payment_1",
                "url": "https://crm.example.com/contact/update",
                "method": "POST",
                "headers": {"Content-Type": "application/json"},
                "body": {"contact_id": "c_001"},
            },
        )

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "pending"
    assert data["duplicated"] is False


@pytest.mark.asyncio
async def test_duplicate_create_returns_existing_notification(session):
    app = create_app(session_override=session)
    payload = {
        "caller": "billing-service",
        "dedup_key": "payment_1",
        "url": "https://crm.example.com/contact/update",
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": {"contact_id": "c_001"},
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        first = await client.post("/notifications", json=payload)
        second = await client.post("/notifications", json=payload)

    assert first.json()["notification_id"] == second.json()["notification_id"]
    assert second.json()["duplicated"] is True


@pytest.mark.asyncio
async def test_provider_notification_uses_adapter(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/provider-notifications",
            json={
                "caller": "billing-service",
                "provider": "crm",
                "event_type": "contact_paid",
                "dedup_key": "payment_123_crm_contact_paid",
                "payload": {"contact_id": "c_001", "payment_id": "payment_123"},
            },
        )

    assert response.status_code == 202
    assert response.json()["status"] == "pending"


@pytest.mark.asyncio
async def test_get_notification_returns_current_state(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post(
            "/notifications",
            json={
                "caller": "billing-service",
                "dedup_key": "payment_2",
                "url": "https://crm.example.com/contact/update",
                "method": "POST",
                "headers": {"Content-Type": "application/json"},
                "body": {"contact_id": "c_002"},
            },
        )
        notification_id = created.json()["notification_id"]
        fetched = await client.get(f"/notifications/{notification_id}")

    assert fetched.status_code == 200
    assert fetched.json()["notification_id"] == notification_id
    assert fetched.json()["status"] == "pending"


@pytest.mark.asyncio
async def test_get_notification_jobs_returns_history_list(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post(
            "/notifications",
            json={
                "caller": "billing-service",
                "dedup_key": "payment_2_jobs",
                "url": "https://crm.example.com/contact/update",
                "method": "POST",
                "headers": {"Content-Type": "application/json"},
                "body": {"contact_id": "c_002"},
            },
        )
        notification_id = created.json()["notification_id"]
        jobs = await client.get(f"/notifications/{notification_id}/jobs")

    assert jobs.status_code == 200
    assert jobs.json() == []


@pytest.mark.asyncio
async def test_missing_notification_returns_404(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/notifications/00000000-0000-0000-0000-000000000000")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_replay_failed_notification_resets_state(session):
    app = create_app(session_override=session)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post(
            "/notifications",
            json={
                "caller": "billing-service",
                "dedup_key": "payment_3",
                "url": "https://crm.example.com/contact/update",
                "method": "POST",
                "headers": {"Content-Type": "application/json"},
                "body": {"contact_id": "c_003"},
            },
        )
        notification_id = created.json()["notification_id"]

    repo = NotificationRepository(session)
    await repo.mark_failed(notification_id, attempt_count=6, error="provider down", now=repo_now())

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        replayed = await client.post(f"/notifications/{notification_id}/replay")

    assert replayed.status_code == 200
    assert replayed.json()["status"] == "pending"
    assert replayed.json()["attempt_count"] == 0


def repo_now():
    return datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
```

- [ ] **Step 2: Run API tests and verify they fail**

Run:

```bash
pytest tests/test_api.py -v
```

Expected: FAIL because `app.main` does not exist.

- [ ] **Step 3: Add repository mapping helpers**

Modify `app/repository.py` by adding this helper near the imports:

```python
def to_create(data: Any) -> NotificationCreate:
    return NotificationCreate(
        caller=data.caller,
        provider=getattr(data, "provider", None),
        event_type=getattr(data, "event_type", None),
        dedup_key=data.dedup_key,
        url=str(data.url),
        method=data.method.upper(),
        headers=data.headers,
        body=data.body,
    )
```

- [ ] **Step 4: Implement FastAPI app**

Create `app/main.py`:

```python
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, status
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import get_session, init_models
from app.providers import ProviderRequest, resolve_provider_request
from app.repository import NotificationCreate, NotificationRepository, to_create
from app.schemas import (
    NotificationCreateRequest,
    NotificationCreateResponse,
    NotificationJobResponse,
    NotificationResponse,
    ProviderNotificationCreateRequest,
)


def notification_response(notification) -> NotificationResponse:
    return NotificationResponse(
        notification_id=notification.id,
        caller=notification.caller,
        provider=notification.provider,
        event_type=notification.event_type,
        status=notification.status,
        attempt_count=notification.attempt_count,
        max_retries=notification.max_retries,
        next_attempt_at=notification.next_attempt_at,
        last_error=notification.last_error,
        created_at=notification.created_at,
        updated_at=notification.updated_at,
    )


def job_response(job) -> NotificationJobResponse:
    return NotificationJobResponse(
        job_id=job.id,
        notification_id=job.notification_id,
        job_no=job.job_no,
        worker_id=job.worker_id,
        status=job.status,
        response_status=job.response_status,
        error_type=job.error_type,
        error_message=job.error_message,
        duration_ms=job.duration_ms,
        created_at=job.created_at,
    )


def create_app(session_override: AsyncSession | None = None) -> FastAPI:
    app = FastAPI(title=settings.app_name)

    async def session_dependency():
        if session_override is not None:
            yield session_override
            return
        async for session in get_session():
            yield session

    SessionDep = Annotated[AsyncSession, Depends(session_dependency)]

    @app.on_event("startup")
    async def startup() -> None:
        if session_override is None:
            await init_models()

    @app.post(
        "/notifications",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=NotificationCreateResponse,
    )
    async def create_notification(payload: NotificationCreateRequest, session: SessionDep):
        repo = NotificationRepository(session)
        notification, duplicated = await repo.create_notification(
            to_create(payload),
            now=datetime.now(UTC),
            max_retries=settings.max_retries,
        )
        return NotificationCreateResponse(
            notification_id=notification.id,
            status=notification.status,
            duplicated=duplicated,
        )

    @app.post(
        "/provider-notifications",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=NotificationCreateResponse,
    )
    async def create_provider_notification(
        payload: ProviderNotificationCreateRequest,
        session: SessionDep,
    ):
        try:
            resolved = resolve_provider_request(
                ProviderRequest(
                    caller=payload.caller,
                    provider=payload.provider,
                    event_type=payload.event_type,
                    dedup_key=payload.dedup_key,
                    payload=payload.payload,
                )
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        repo = NotificationRepository(session)
        notification, duplicated = await repo.create_notification(
            NotificationCreate(
                caller=resolved.caller,
                provider=resolved.provider,
                event_type=resolved.event_type,
                dedup_key=resolved.dedup_key,
                url=resolved.url,
                method=resolved.method,
                headers=resolved.headers,
                body=resolved.body,
            ),
            now=datetime.now(UTC),
            max_retries=settings.max_retries,
        )
        return NotificationCreateResponse(
            notification_id=notification.id,
            status=notification.status,
            duplicated=duplicated,
        )

    @app.get("/notifications/{notification_id}", response_model=NotificationResponse)
    async def get_notification(notification_id: str, session: SessionDep):
        repo = NotificationRepository(session)
        try:
            notification = await repo.get_notification(notification_id)
        except NoResultFound as exc:
            raise HTTPException(status_code=404, detail="notification not found") from exc
        return notification_response(notification)

    @app.get("/notifications/{notification_id}/jobs", response_model=list[NotificationJobResponse])
    async def get_jobs(notification_id: str, session: SessionDep):
        repo = NotificationRepository(session)
        try:
            await repo.get_notification(notification_id)
        except NoResultFound as exc:
            raise HTTPException(status_code=404, detail="notification not found") from exc
        return [job_response(job) for job in await repo.list_jobs(notification_id)]

    @app.post("/notifications/{notification_id}/replay", response_model=NotificationResponse)
    async def replay(notification_id: str, session: SessionDep):
        repo = NotificationRepository(session)
        try:
            notification = await repo.replay_failed(notification_id, now=datetime.now(UTC))
        except NoResultFound as exc:
            raise HTTPException(status_code=404, detail="notification not found") from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return notification_response(notification)

    return app


app = create_app()
```

- [ ] **Step 5: Run API tests**

Run:

```bash
pytest tests/test_api.py -v
```

Expected: PASS.

- [ ] **Step 6: Commit API**

Run:

```bash
git add app/main.py app/repository.py tests/test_api.py
git commit -m "feat: add notification api endpoints"
```

## Task 8: HTTP Delivery Attempt

**Files:**
- Create: `app/delivery.py`
- Modify: `app/repository.py`
- Test: `tests/test_delivery.py`

- [ ] **Step 1: Write failing delivery tests**

Create `tests/test_delivery.py`:

```python
from datetime import UTC, datetime

import pytest
import respx
from httpx import Response

from app.delivery import deliver_notification
from app.models import NotificationStatus
from app.repository import NotificationRepository
from tests.helpers import sample_create


@pytest.mark.asyncio
@respx.mock
async def test_deliver_success_marks_notification_succeeded(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    respx.post("https://crm.example.com/contact/update").mock(return_value=Response(200, json={"ok": True}))

    updated = await deliver_notification(repo, notification, worker_id="worker-1", timeout_seconds=10)

    assert updated.status == NotificationStatus.SUCCEEDED.value
    assert updated.attempt_count == 1
    jobs = await repo.list_jobs(notification.id)
    assert jobs[0].status == "succeeded"
    assert jobs[0].job_no == 1
    assert jobs[0].response_status == 200


@pytest.mark.asyncio
@respx.mock
async def test_deliver_non_2xx_schedules_retry(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    respx.post("https://crm.example.com/contact/update").mock(return_value=Response(500, text="down"))

    updated = await deliver_notification(repo, notification, worker_id="worker-1", timeout_seconds=10, now=now)

    assert updated.status == NotificationStatus.RETRYING.value
    assert updated.attempt_count == 1
    assert updated.last_error == "HTTP 500 from provider"


@pytest.mark.asyncio
@respx.mock
async def test_deliver_non_2xx_marks_failed_after_retry_budget(session):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    notification.attempt_count = 5
    await session.commit()
    respx.post("https://crm.example.com/contact/update").mock(return_value=Response(500, text="down"))

    updated = await deliver_notification(repo, notification, worker_id="worker-1", timeout_seconds=10, now=now)

    assert updated.status == NotificationStatus.FAILED.value
    assert updated.attempt_count == 6
    assert updated.failed_at is not None
```

- [ ] **Step 2: Run delivery tests and verify they fail**

Run:

```bash
pytest tests/test_delivery.py -v
```

Expected: FAIL because `app.delivery` does not exist.

- [ ] **Step 3: Implement delivery**

Create `app/delivery.py`:

```python
from datetime import UTC, datetime

import httpx

from app.models import JobStatus, Notification
from app.repository import JobResult, NotificationRepository
from app.retry import next_retry_decision


def _excerpt(text: str, limit: int = 1000) -> str:
    return text[:limit]


async def deliver_notification(
    repo: NotificationRepository,
    notification: Notification,
    *,
    worker_id: str,
    timeout_seconds: float,
    now: datetime | None = None,
) -> Notification:
    started = now or datetime.now(UTC)
    job_no = notification.attempt_count + 1
    async with httpx.AsyncClient(timeout=timeout_seconds) as client:
        try:
            response = await client.request(
                notification.method,
                notification.url,
                headers=notification.headers,
                json=notification.body,
            )
            finished = datetime.now(UTC)
            duration_ms = int((finished - started).total_seconds() * 1000)
            if 200 <= response.status_code < 300:
                await repo.add_job(
                    notification.id,
                    JobResult(
                        worker_id=worker_id,
                        job_no=job_no,
                        status=JobStatus.SUCCEEDED.value,
                        request_started_at=started,
                        request_finished_at=finished,
                        duration_ms=duration_ms,
                        response_status=response.status_code,
                        response_body_excerpt=_excerpt(response.text),
                    ),
                )
                return await repo.mark_succeeded(
                    notification.id,
                    attempt_count=job_no,
                    now=finished,
                )
            error = f"HTTP {response.status_code} from provider"
            await repo.add_job(
                notification.id,
                JobResult(
                    worker_id=worker_id,
                    job_no=job_no,
                    status=JobStatus.FAILED.value,
                    request_started_at=started,
                    request_finished_at=finished,
                    duration_ms=duration_ms,
                    response_status=response.status_code,
                    response_body_excerpt=_excerpt(response.text),
                    error_type="http_status",
                    error_message=error,
                ),
            )
            decision = next_retry_decision(
                failed_attempt_count=job_no,
                max_retries=notification.max_retries,
                now=started,
            )
            if decision.should_retry:
                return await repo.mark_retrying(
                    notification.id,
                    attempt_count=job_no,
                    next_attempt_at=decision.next_attempt_at,
                    error=error,
                )
            return await repo.mark_failed(
                notification.id,
                attempt_count=job_no,
                error=error,
                now=finished,
            )
        except httpx.HTTPError as exc:
            finished = datetime.now(UTC)
            duration_ms = int((finished - started).total_seconds() * 1000)
            error = str(exc)
            await repo.add_job(
                notification.id,
                JobResult(
                    worker_id=worker_id,
                    job_no=job_no,
                    status=JobStatus.FAILED.value,
                    request_started_at=started,
                    request_finished_at=finished,
                    duration_ms=duration_ms,
                    error_type=exc.__class__.__name__,
                    error_message=error,
                ),
            )
            decision = next_retry_decision(
                failed_attempt_count=job_no,
                max_retries=notification.max_retries,
                now=started,
            )
            if decision.should_retry:
                return await repo.mark_retrying(
                    notification.id,
                    attempt_count=job_no,
                    next_attempt_at=decision.next_attempt_at,
                    error=error,
                )
            return await repo.mark_failed(
                notification.id,
                attempt_count=job_no,
                error=error,
                now=finished,
            )
```

- [ ] **Step 4: Run delivery tests**

Run:

```bash
pytest tests/test_delivery.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit delivery**

Run:

```bash
git add app/delivery.py app/repository.py tests/test_delivery.py
git commit -m "feat: deliver notification attempts"
```

## Task 9: Worker Loop

**Files:**
- Create: `app/worker.py`
- Test: `tests/test_worker.py`

- [ ] **Step 1: Write failing worker test**

Create `tests/test_worker.py`:

```python
from datetime import UTC, datetime
import pytest
from fakeredis.aioredis import FakeRedis

from app.lock import RedisSchedulerLock
from app.models import NotificationStatus
from app.repository import NotificationRepository
from app.worker import run_worker_once
from tests.helpers import sample_create


@pytest.mark.asyncio
async def test_run_worker_once_claims_and_delivers_batch(session, session_maker, monkeypatch):
    repo = NotificationRepository(session)
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)
    notification, _ = await repo.create_notification(sample_create(), now=now, max_retries=5)
    redis = FakeRedis()
    lock = RedisSchedulerLock(redis, key="notification:scheduler:lock", ttl_seconds=10)

    async def fake_deliver(repo_arg, notification_arg, *, worker_id, timeout_seconds, now=None):
        return await repo_arg.mark_succeeded(
            notification_arg.id,
            attempt_count=notification_arg.attempt_count + 1,
            now=now,
        )

    monkeypatch.setattr("app.worker.deliver_notification", fake_deliver)

    delivered = await run_worker_once(
        repo=repo,
        session_maker=session_maker,
        scheduler_lock=lock,
        worker_id="worker-1",
        batch_size=20,
        worker_concurrency=5,
        http_timeout_seconds=10,
        delivery_lease_seconds=60,
        now=now,
    )

    refreshed = await repo.get_notification(notification.id)
    assert delivered == 1
    assert refreshed.status == NotificationStatus.SUCCEEDED.value
```

- [ ] **Step 2: Run worker test and verify it fails**

Run:

```bash
pytest tests/test_worker.py -v
```

Expected: FAIL because `app.worker` does not exist.

- [ ] **Step 3: Implement worker**

Create `app/worker.py`:

```python
import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import settings
from app.db import SessionLocal, init_models
from app.delivery import deliver_notification
from app.lock import RedisSchedulerLock
from app.repository import NotificationRepository


async def run_worker_once(
    *,
    repo: NotificationRepository,
    session_maker: async_sessionmaker,
    scheduler_lock: RedisSchedulerLock,
    worker_id: str,
    batch_size: int,
    worker_concurrency: int,
    http_timeout_seconds: float,
    delivery_lease_seconds: int,
    now: datetime | None = None,
) -> int:
    current_time = now or datetime.now(UTC)
    token = await scheduler_lock.acquire(worker_id=worker_id)
    if token is None:
        return 0
    try:
        await repo.recover_expired_delivering(now=current_time)
        claimed = await repo.claim_due_notifications(
            worker_id=worker_id,
            batch_size=batch_size,
            lease_until=current_time + timedelta(seconds=delivery_lease_seconds),
            now=current_time,
        )
    finally:
        await scheduler_lock.release(token)

    semaphore = asyncio.Semaphore(worker_concurrency)

    async def deliver_one(notification):
        async with semaphore:
            async with session_maker() as delivery_session:
                delivery_repo = NotificationRepository(delivery_session)
                return await deliver_notification(
                    delivery_repo,
                    notification,
                    worker_id=worker_id,
                    timeout_seconds=http_timeout_seconds,
                    now=current_time,
                )

    await asyncio.gather(*(deliver_one(notification) for notification in claimed))
    return len(claimed)


async def run_forever() -> None:
    await init_models()
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    worker_id = f"worker-{uuid4()}"
    scheduler_lock = RedisSchedulerLock(
        redis,
        key=settings.scheduler_lock_key,
        ttl_seconds=settings.scheduler_lock_ttl_seconds,
    )
    while True:
        async with SessionLocal() as session:
            repo = NotificationRepository(session)
            await run_worker_once(
                repo=repo,
                session_maker=SessionLocal,
                scheduler_lock=scheduler_lock,
                worker_id=worker_id,
                batch_size=settings.batch_size,
                worker_concurrency=settings.worker_concurrency,
                http_timeout_seconds=settings.http_timeout_seconds,
                delivery_lease_seconds=settings.delivery_lease_seconds,
            )
        await asyncio.sleep(settings.poll_interval_seconds)


if __name__ == "__main__":
    asyncio.run(run_forever())
```

- [ ] **Step 4: Run worker tests**

Run:

```bash
pytest tests/test_worker.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit worker**

Run:

```bash
git add app/worker.py tests/test_worker.py
git commit -m "feat: add polling delivery worker"
```

## Task 10: Local Runtime Documentation

**Files:**
- Create: `docker-compose.yml`
- Create: `README.md`
- Create: `AI_USAGE.md`
- Modify: `docs/superpowers/specs/2026-06-17-notification-delivery-design.md` if implementation names changed.

- [ ] **Step 1: Create local infrastructure file**

Create `docker-compose.yml`:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: notifications
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d notifications"]
      interval: 5s
      timeout: 3s
      retries: 10

  redis:
    image: redis:7
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 10
```

- [ ] **Step 2: Create README**

Create `README.md`:

```markdown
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
```

- [ ] **Step 3: Create AI usage document**

Create `AI_USAGE.md`:

```markdown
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
```

- [ ] **Step 4: Run all tests**

Run:

```bash
pytest -v
```

Expected: PASS.

- [ ] **Step 5: Run lint**

Run:

```bash
ruff check app tests
```

Expected: PASS.

- [ ] **Step 6: Commit docs and runtime files**

Run:

```bash
git add docker-compose.yml README.md AI_USAGE.md docs/superpowers/specs/2026-06-17-notification-delivery-design.md
git commit -m "docs: add runtime and ai usage documentation"
```

## Task 11: End-To-End Smoke Test

**Files:**
- No new files required unless smoke test reveals a missing runtime command.

- [ ] **Step 1: Start dependencies**

Run:

```bash
docker compose up -d
```

Expected: Postgres and Redis containers are healthy.

- [ ] **Step 2: Install package**

Run:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Expected: dependencies install successfully.

- [ ] **Step 3: Run test suite**

Run:

```bash
pytest -v
```

Expected: PASS.

- [ ] **Step 4: Start API server**

Run:

```bash
uvicorn app.main:app --reload
```

Expected: server starts on `http://127.0.0.1:8000`.

- [ ] **Step 5: Create sample notification**

Run:

```bash
curl -s -X POST http://localhost:8000/notifications \
  -H 'Content-Type: application/json' \
  -d '{
    "caller": "billing-service",
    "dedup_key": "smoke-test-1",
    "url": "https://httpbin.org/status/200",
    "method": "POST",
    "headers": {"Content-Type": "application/json"},
    "body": {"hello": "world"}
  }'
```

Expected: JSON response with `status` equal to `pending`.

- [ ] **Step 6: Start worker**

Run in another terminal:

```bash
source .venv/bin/activate
python -m app.worker
```

Expected: worker starts without crashing.

- [ ] **Step 7: Query notification**

Run:

```bash
curl -s http://localhost:8000/notifications/<notification_id>
```

Expected: notification eventually becomes `succeeded`.

- [ ] **Step 8: Final commit if smoke test fixes were needed**

If smoke testing required code or doc changes, run:

```bash
git add .
git commit -m "fix: polish smoke test runtime"
```

Expected: working tree is clean except the assignment PDF if it remains intentionally untracked.

## Self-Review Checklist

- Spec coverage:
  - Durable accept: Task 7.
  - `notifications` and `notification_jobs`: Tasks 3 and 4.
  - Redis scheduler lock: Task 5 and Task 9.
  - Batch claim and multi-worker model: Task 4 and Task 9.
  - HTTP delivery: Task 8.
  - Retry policy and at-least-once behavior: Task 2 and Task 8.
  - Provider adapter example: Task 6 and Task 7.
  - Query and replay APIs: Task 7.
  - README and AI usage explanation: Task 10.
- Placeholder scan: no placeholder markers and no "similar to previous task" dependency.
- Type consistency:
  - `NotificationStatus` uses string values matching API responses.
  - Retry budget field name is `max_retries` everywhere.
  - `notification_jobs` uses `job_no` consistently.
  - Redis scheduler lock key is `notification:scheduler:lock`.

## Engineering Review Addendum

### Scope Challenge

The plan is intentionally larger than a toy CRUD service because the assignment is about reliability and engineering judgment. The complete MVP still stays inside one deployable service plus one worker process. It does not introduce Celery, RabbitMQ, Kafka, an admin UI, dynamic templates, or a general task platform.

The plan touches more than 8 files, but most files are small and responsibility-bounded. Reducing file count would create a larger, harder-to-review service file. Keep the current decomposition.

### What Already Exists

- Assignment PDF: defines the required design questions and submission expectations.
- Design spec: `docs/superpowers/specs/2026-06-17-notification-delivery-design.md`, reused as source of truth.
- Implementation plan: this file, now updated by engineering review.

No application code exists yet, so the plan is not rebuilding existing runtime flows.

### NOT In Scope

- Full authentication and authorization: defer to internal network/API gateway deployment boundary for MVP.
- DB migrations: use SQLAlchemy metadata creation for the assignment MVP; real production would add Alembic.
- Provider rate limiting and circuit breaking: important later, not required to prove reliable delivery core.
- Per-provider retry policies: fixed retry policy keeps first version predictable.
- Message queue migration: document future path, do not implement in MVP.
- Admin UI: status and replay APIs are enough for the assignment.
- Exactly-once delivery: not realistic over external HTTP.

### Code Path Coverage Diagram

```text
CODE PATH COVERAGE
==================
[+] app/fingerprint.py
    ├── [★★★ PLANNED] canonical JSON stable ordering
    ├── [★★★ PLANNED] explicit dedup_key precedence
    └── [★★★ PLANNED] request fingerprint changes when body changes

[+] app/retry.py
    ├── [★★★ PLANNED] fixed delay table
    └── [★★★ PLANNED] retry budget exhaustion

[+] app/repository.py
    ├── [★★★ PLANNED] idempotent create via unique fingerprint
    ├── [★★★ PLANNED] claim due notifications
    ├── [★★★ PLANNED] recover expired delivering tasks
    ├── [★★★ PLANNED] replay failed notification
    └── [★★★ PLANNED] fresh reads with populate_existing to avoid stale session state

[+] app/lock.py
    ├── [★★★ PLANNED] acquire blocks second owner
    └── [★★★ PLANNED] compare-and-delete release

[+] app/main.py
    ├── [★★★ PLANNED] create direct notification
    ├── [★★★ PLANNED] duplicate create returns existing notification
    ├── [★★★ PLANNED] create provider notification through adapter
    ├── [★★★ PLANNED] get notification state
    ├── [★★★ PLANNED] get notification jobs history
    ├── [★★★ PLANNED] missing notification returns 404
    └── [★★★ PLANNED] replay failed notification

[+] app/delivery.py
    ├── [★★★ PLANNED] 2xx marks succeeded and increments attempt_count
    ├── [★★★ PLANNED] non-2xx schedules retry
    └── [★★★ PLANNED] retry budget exhausted marks failed

[+] app/worker.py
    ├── [★★★ PLANNED] scheduler lock gates claim phase
    ├── [★★★ PLANNED] worker claims batch and releases lock before delivery
    └── [★★★ PLANNED] each concurrent delivery uses its own AsyncSession

USER FLOW COVERAGE
==================
[+] Business system submit flow
    ├── [★★★ PLANNED] first submit returns 202 pending
    └── [★★★ PLANNED] duplicate submit returns same notification_id

[+] Operator recovery flow
    ├── [★★★ PLANNED] query notification
    ├── [★★★ PLANNED] inspect jobs endpoint exists in API plan
    └── [★★★ PLANNED] replay failed notification

COVERAGE: 26/26 planned paths covered
QUALITY: ★★★ planned coverage throughout
```

### Failure Modes

- API duplicate submit race: unique `(caller, dedup_fingerprint)` handles it; test covers duplicate create.
- Worker crashes during delivery: `locked_until` recovery handles it; repository test covers recovery.
- Worker crashes after inserting job but before updating notification: plan now keeps job insert and notification state update in the same session transaction.
- Concurrent worker delivery updates: plan now uses one `AsyncSession` per concurrent delivery task.
- Redis lock expired before release: compare-and-delete release avoids deleting another worker's lock.
- Missing notification lookup: API now maps `NoResultFound` to 404 instead of leaking 500.
- External HTTP returns non-2xx repeatedly: delivery test now covers final failed state after retry budget is exhausted.

No critical silent failure remains in the plan.

### Performance Review

- DB polling is acceptable for MVP because claim is batched and indexed by `status`, `next_attempt_at`, and `created_at` through `ix_notifications_due`.
- Claim phase is briefly serialized by Redis lock; delivery phase is parallel.
- `worker_concurrency` limits outbound HTTP fan-out.
- If claim serialization becomes a bottleneck, split `notification:scheduler:lock` by provider or shard before adopting a message queue.
- `response_body_excerpt` caps stored response text to avoid unbounded DB growth.

### Parallelization Strategy

| Step | Modules touched | Depends on |
|------|-----------------|------------|
| Scaffold/config | project root, `app/` | — |
| Pure logic | `app/fingerprint.py`, `app/retry.py` | Scaffold |
| Models/repository | `app/models.py`, `app/db.py`, `app/repository.py` | Pure logic |
| Lock | `app/lock.py` | Scaffold |
| Provider/API | `app/providers.py`, `app/schemas.py`, `app/main.py` | Models/repository |
| Delivery/worker | `app/delivery.py`, `app/worker.py` | Models/repository, Lock |
| Docs/smoke | root docs/runtime files | All runtime tasks |

Execution order:

```text
Lane A: Scaffold -> Pure logic -> Models/repository
Lane B: Lock, after Scaffold
Lane C: Provider/API, after Models/repository
Lane D: Delivery/worker, after Models/repository + Lock
Lane E: Docs/smoke, after C + D
```

Parallel opportunity: after Scaffold, Lock can run in parallel with Pure logic/Models work. Most other tasks are sequential because they share `app/repository.py` or depend on the schema.

### Review Decisions Applied

- Fixed `AsyncSession` sharing across concurrent deliveries by adding `session_maker` to worker execution.
- Fixed attempt accounting so successful delivery increments `attempt_count`.
- Removed the plan's temporary incorrect `job_no` implementation and made explicit `job_no` part of repository from the start.
- Made job insert and notification status update commit together through the same delivery repository session.
- Added API 404 behavior and tests for missing notifications.
- Added API replay test.
- Added final failure test when retry budget is exhausted.

## GSTACK REVIEW REPORT

| Review | Trigger | Why | Runs | Status | Findings |
|--------|---------|-----|------|--------|----------|
| CEO Review | `/plan-ceo-review` | Scope & strategy | 0 | — | — |
| Codex Review | `codex review` | Independent 2nd opinion | 0 | — | — |
| Eng Review | `/plan-eng-review` | Architecture & tests (required) | 1 | CLEAR | 7 issues found and fixed, 0 critical gaps |
| Design Review | `/plan-design-review` | UI/UX gaps | 0 | — | backend-only |
| DX Review | `/plan-devex-review` | Developer experience gaps | 0 | — | — |

**VERDICT:** ENG CLEARED — ready to implement.
