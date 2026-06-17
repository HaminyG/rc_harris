from app.config import Settings


def test_settings_defaults_are_mvp_safe():
    settings = Settings()

    assert settings.app_name == "Notification Delivery Service"
    assert settings.database_url.startswith("postgresql+asyncpg://")
    assert settings.redis_url == "redis://localhost:6379/0"
    assert settings.batch_size == 20
    assert settings.worker_concurrency == 5
    assert settings.scheduler_lock_key == "notification:scheduler:lock"
    assert settings.http_timeout_seconds == 10
    assert settings.delivery_lease_seconds == 60
    assert settings.max_retries == 5
