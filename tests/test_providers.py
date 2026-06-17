import pytest

from app.providers import ProviderRequest, resolve_provider_request


def test_crm_contact_paid_adapter_outputs_standard_http_request():
    request = ProviderRequest(
        caller="billing-service",
        provider="crm",
        event_type="contact_paid",
        dedup_key="payment_123_crm_contact_paid",
        payload={"contact_id": "c_001", "payment_id": "payment_123"},
    )

    resolved = resolve_provider_request(request)

    assert resolved.url == "https://crm.example.com/contact/update"
    assert resolved.method == "POST"
    assert resolved.headers == {"Content-Type": "application/json"}
    assert resolved.body == {
        "contact_id": "c_001",
        "status": "paid",
        "source_payment_id": "payment_123",
    }


def test_unknown_provider_event_is_rejected():
    request = ProviderRequest(
        caller="billing-service",
        provider="crm",
        event_type="unknown",
        dedup_key=None,
        payload={"contact_id": "c_001"},
    )

    with pytest.raises(ValueError, match="unsupported provider event"):
        resolve_provider_request(request)
