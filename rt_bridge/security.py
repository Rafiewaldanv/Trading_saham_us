from __future__ import annotations

import hashlib
import hmac
import os
import time
from typing import Tuple

HEADER_SIGNATURE = "X-Signature-256"
HEADER_TIMESTAMP = "X-Timestamp"
ANTI_REPLAY_WINDOW_MS = 300_000  # ±5 menit


def get_webhook_secret() -> str:
    """Membaca HMAC secret dari ENV RT_WEBHOOK_SECRET dengan fallback dev lokal."""
    secret = os.getenv("RT_WEBHOOK_SECRET", "").strip()
    return secret if secret else "dev_secret_key_123"


def sign_webhook_request(secret: str, timestamp_ms: int, body: bytes | str) -> str:
    """Menghasilkan header X-Signature-256 ('sha256=<hex>') atas '{ts}.{body}'."""
    body_bytes = body.encode("utf-8") if isinstance(body, str) else body
    signed_input = f"{timestamp_ms}.".encode("utf-8") + body_bytes
    digest = hmac.new(secret.encode("utf-8"), signed_input, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_webhook_request(
    secret: str,
    timestamp_header: str | None,
    signature_header: str | None,
    raw_body: bytes,
    now_ms: int | None = None,
) -> Tuple[bool, str]:
    """Memvalidasi tanda tangan HMAC-SHA256 dan jendela waktu anti-replay ±5 menit."""
    if not timestamp_header or not signature_header:
        return False, "Missing X-Timestamp or X-Signature-256 header"

    try:
        ts_ms = int(timestamp_header.strip())
    except ValueError:
        return False, "Invalid X-Timestamp format"

    current_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if abs(current_ms - ts_ms) > ANTI_REPLAY_WINDOW_MS:
        return False, "Timestamp outside ±5 minute anti-replay window"

    if not signature_header.startswith("sha256="):
        return False, "Invalid signature prefix"

    expected_sig = sign_webhook_request(secret, ts_ms, raw_body)
    if not hmac.compare_digest(expected_sig, signature_header.strip()):
        return False, "HMAC signature mismatch"

    return True, "OK"
