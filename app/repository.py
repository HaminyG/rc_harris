from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.fingerprint import build_dedup_fingerprint
from app.models import Notification, NotificationJob, NotificationStatus


def to_create(data: Any) -> "NotificationCreate":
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
