from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StandardHttpRequest:
    caller: str
    provider: str | None
    event_type: str | None
    dedup_key: str | None
    url: str
    method: str
    headers: dict[str, Any]
    body: dict[str, Any]


@dataclass(frozen=True)
class ProviderRequest:
    caller: str
    provider: str
    event_type: str
    dedup_key: str | None
    payload: dict[str, Any]


def resolve_provider_request(request: ProviderRequest) -> StandardHttpRequest:
    if request.provider == "crm" and request.event_type == "contact_paid":
        contact_id = request.payload.get("contact_id")
        payment_id = request.payload.get("payment_id")
        if not contact_id or not payment_id:
            raise ValueError("crm contact_paid requires contact_id and payment_id")
        return StandardHttpRequest(
            caller=request.caller,
            provider=request.provider,
            event_type=request.event_type,
            dedup_key=request.dedup_key,
            url="https://crm.example.com/contact/update",
            method="POST",
            headers={"Content-Type": "application/json"},
            body={
                "contact_id": contact_id,
                "status": "paid",
                "source_payment_id": payment_id,
            },
        )
    raise ValueError("unsupported provider event")
