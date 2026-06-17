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
