from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, HttpUrl


class NotificationCreateRequest(BaseModel):
    caller: str = Field(min_length=1, max_length=128)
    dedup_key: str | None = Field(default=None, max_length=256)
    url: HttpUrl
    method: str = "POST"
    headers: dict[str, Any] = Field(default_factory=dict)
    body: dict[str, Any] = Field(default_factory=dict)


class ProviderNotificationCreateRequest(BaseModel):
    caller: str = Field(min_length=1, max_length=128)
    provider: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=128)
    dedup_key: str | None = Field(default=None, max_length=256)
    payload: dict[str, Any] = Field(default_factory=dict)


class NotificationCreateResponse(BaseModel):
    notification_id: str
    status: str
    duplicated: bool


class NotificationResponse(BaseModel):
    notification_id: str
    caller: str
    provider: str | None
    event_type: str | None
    status: str
    attempt_count: int
    max_retries: int
    next_attempt_at: datetime
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class NotificationJobResponse(BaseModel):
    job_id: str
    notification_id: str
    job_no: int
    worker_id: str
    status: str
    response_status: int | None
    error_type: str | None
    error_message: str | None
    duration_ms: int | None
    created_at: datetime
