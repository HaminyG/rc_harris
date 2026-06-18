from app.models import Base, JobStatus, Notification, NotificationJob, NotificationStatus


def test_model_tables_are_named_for_assignment():
    assert Notification.__tablename__ == "notifications"
    assert NotificationJob.__tablename__ == "notification_jobs"
    assert "notifications" in Base.metadata.tables
    assert "notification_jobs" in Base.metadata.tables


def test_status_values_are_stable_strings():
    assert NotificationStatus.PENDING.value == "pending"
    assert NotificationStatus.DELIVERING.value == "delivering"
    assert NotificationStatus.RETRYING.value == "retrying"
    assert NotificationStatus.SUCCEEDED.value == "succeeded"
    assert NotificationStatus.FAILED.value == "failed"
    assert JobStatus.RUNNING.value == "running"
    assert JobStatus.SUCCEEDED.value == "succeeded"
    assert JobStatus.FAILED.value == "failed"
