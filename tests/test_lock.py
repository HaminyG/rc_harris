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
