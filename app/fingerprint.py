import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> str:
    return json.dumps(value or {}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def build_dedup_fingerprint(
    *,
    caller: str,
    dedup_key: str | None,
    method: str,
    url: str,
    headers: dict[str, Any] | None,
    body: dict[str, Any] | None,
) -> str:
    if dedup_key:
        raw = f"business:{caller}:{dedup_key}"
    else:
        raw = ":".join(
            [
                "request",
                caller,
                method.upper(),
                url,
                canonical_json(headers),
                canonical_json(body),
            ]
        )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
