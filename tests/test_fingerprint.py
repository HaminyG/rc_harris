from app.fingerprint import canonical_json, build_dedup_fingerprint


def test_canonical_json_sorts_nested_keys():
    left = {"b": 2, "a": {"d": 4, "c": 3}}
    right = {"a": {"c": 3, "d": 4}, "b": 2}

    assert canonical_json(left) == canonical_json(right)


def test_dedup_key_takes_precedence_over_request_content():
    first = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key="payment-1",
        method="POST",
        url="https://crm.example.com/a",
        headers={"Authorization": "old"},
        body={"value": 1},
    )
    second = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key="payment-1",
        method="POST",
        url="https://crm.example.com/b",
        headers={"Authorization": "new"},
        body={"value": 2},
    )

    assert first == second


def test_request_fingerprint_changes_for_different_body_without_dedup_key():
    first = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key=None,
        method="POST",
        url="https://crm.example.com/contact",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c1"},
    )
    second = build_dedup_fingerprint(
        caller="billing-service",
        dedup_key=None,
        method="POST",
        url="https://crm.example.com/contact",
        headers={"Content-Type": "application/json"},
        body={"contact_id": "c2"},
    )

    assert first != second
