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
