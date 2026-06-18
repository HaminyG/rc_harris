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
