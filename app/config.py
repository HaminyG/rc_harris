from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "Notification Delivery Service"
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/notifications"
    redis_url: str = "redis://localhost:6379/0"

    batch_size: int = 20
    worker_concurrency: int = 5
    poll_interval_seconds: float = 2.0
    scheduler_lock_key: str = "notification:scheduler:lock"
    scheduler_lock_ttl_seconds: int = 10
    http_timeout_seconds: float = 10.0
    delivery_lease_seconds: int = 60
    max_retries: int = 5


settings = Settings()
