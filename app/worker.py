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
