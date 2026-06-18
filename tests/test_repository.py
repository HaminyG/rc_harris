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
