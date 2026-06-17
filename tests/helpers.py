from app.repository import NotificationCreate


def sample_create(dedup_key: str | None = "payment-1") -> NotificationCreate:
    return NotificationCreate(
        caller="billing-service",
        provider=None,
        event_type=None,
        dedup_key=dedup_key,
        url="https://crm.example.com/contact/update",
        method="POST",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c_001", "status": "paid"},
    )
