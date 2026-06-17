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
