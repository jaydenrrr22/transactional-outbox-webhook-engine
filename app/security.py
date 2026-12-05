import hashlib
import hmac
import json
import time


def build_signature_headers(payload: dict, secret_key: str, timestamp: int | None = None) -> dict[str, str]:
    """Generate Stripe-style HMAC-SHA256 signature headers (`t=<unix>,v1=<hex>`)."""
    ts = timestamp if timestamp is not None else int(time.time())
    canonical_body = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    signed_payload = f"{ts}.{canonical_body}".encode("utf-8")
    digest = hmac.new(secret_key.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return {
        "X-Webhook-Timestamp": str(ts),
        "X-Webhook-Signature": f"t={ts},v1={digest}",
    }


def verify_signature(payload: dict, secret_key: str, signature_header: str, tolerance_seconds: int = 300) -> bool:
    """Verify HMAC-SHA256 signature and enforce replay-window tolerance."""
    parts = dict(item.split("=", 1) for item in signature_header.split(",") if "=" in item)
    ts_str = parts.get("t")
    v1 = parts.get("v1")
    if not ts_str or not v1 or not ts_str.isdigit():
        return False

    ts = int(ts_str)
    if abs(int(time.time()) - ts) > tolerance_seconds:
        return False

    expected_header = build_signature_headers(payload, secret_key, timestamp=ts)["X-Webhook-Signature"]
    expected_v1 = expected_header.split("v1=", 1)[1]
    return hmac.compare_digest(v1, expected_v1)