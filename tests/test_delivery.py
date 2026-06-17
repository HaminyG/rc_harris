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
