from uuid import uuid4

from redis.asyncio import Redis
from redis.exceptions import ResponseError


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
        try:
            result = await self.redis.eval(RELEASE_SCRIPT, 1, self.key, token)
            return result == 1
        except ResponseError as exc:
            if "unknown command" not in str(exc).lower():
                raise
            current = await self.redis.get(self.key)
            expected = token.encode("utf-8") if isinstance(current, bytes) else token
            if current != expected:
                return False
            return await self.redis.delete(self.key) == 1
