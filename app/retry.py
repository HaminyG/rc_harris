from dataclasses import dataclass
from datetime import datetime, timedelta


RETRY_DELAYS: tuple[timedelta, ...] = (
    timedelta(minutes=1),
    timedelta(minutes=5),
    timedelta(minutes=15),
    timedelta(hours=1),
    timedelta(hours=3),
)


@dataclass(frozen=True)
class RetryDecision:
    should_retry: bool
    next_attempt_at: datetime | None


def get_retry_delay(failed_attempt_count: int) -> timedelta:
    if failed_attempt_count < 1:
        raise ValueError("failed_attempt_count must be at least 1")
    index = min(failed_attempt_count, len(RETRY_DELAYS)) - 1
    return RETRY_DELAYS[index]


def next_retry_decision(
    *,
    failed_attempt_count: int,
    max_retries: int,
    now: datetime,
) -> RetryDecision:
    if failed_attempt_count > max_retries:
        return RetryDecision(should_retry=False, next_attempt_at=None)
    return RetryDecision(
        should_retry=True,
        next_attempt_at=now + get_retry_delay(failed_attempt_count),
    )
