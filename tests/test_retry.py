from datetime import UTC, datetime, timedelta

from app.retry import RetryDecision, get_retry_delay, next_retry_decision


def test_retry_delays_are_fixed():
    assert get_retry_delay(1) == timedelta(minutes=1)
    assert get_retry_delay(2) == timedelta(minutes=5)
    assert get_retry_delay(3) == timedelta(minutes=15)
    assert get_retry_delay(4) == timedelta(hours=1)
    assert get_retry_delay(5) == timedelta(hours=3)


def test_retry_decision_schedules_until_budget_exhausted():
    now = datetime(2026, 6, 17, 10, 0, tzinfo=UTC)

    retry = next_retry_decision(failed_attempt_count=5, max_retries=5, now=now)
    failed = next_retry_decision(failed_attempt_count=6, max_retries=5, now=now)

    assert retry == RetryDecision(should_retry=True, next_attempt_at=now + timedelta(hours=3))
    assert failed == RetryDecision(should_retry=False, next_attempt_at=None)
