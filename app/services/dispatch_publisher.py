import base64
import hashlib
import hmac
import json
import logging
import time
import uuid

import httpx
import jwt

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import (
    DISPATCH_EXPIRIES_KEY,
    DISPATCH_QUEUE_KEY,
    DISPATCH_RETRIES_KEY,
    get_redis,
)

logger = logging.getLogger("tomato.dispatch")


async def _publish_to_qstash(
    path: str,
    payload: dict,
    delay_seconds: int = 0,
    dedup_id: str | None = None,
) -> None:
    settings = get_settings()
    if not settings.qstash_token or not settings.public_base_url:
        raise RuntimeError(
            "DISPATCH_MODE=qstash requires QSTASH_TOKEN and PUBLIC_BASE_URL to be set."
        )

    destination = f"{settings.public_base_url.rstrip('/')}{path}"
    endpoint = f"{settings.qstash_url.rstrip('/')}/v2/publish/{destination}"

    headers = {
        "Authorization": f"Bearer {settings.qstash_token}",
        "Content-Type": "application/json",
    }
    if delay_seconds > 0:
        headers["Upstash-Delay"] = f"{int(delay_seconds)}s"
    if dedup_id:
        headers["Upstash-Deduplication-Id"] = dedup_id

    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.post(endpoint, headers=headers, json=payload)
        resp.raise_for_status()


async def enqueue_dispatch(
    order_id: uuid.UUID,
    attempt: int = 0,
    delay_seconds: int = 0,
) -> None:
    settings = get_settings()
    payload = {"order_id": str(order_id), "attempt": attempt}

    if settings.dispatch_mode == "qstash":
        dedup = f"dispatch-{order_id}-{attempt}" if attempt == 0 else None
        await _publish_to_qstash(
            path="/api/internal/dispatch/run",
            payload=payload,
            delay_seconds=delay_seconds,
            dedup_id=dedup,
        )
        return

    redis = get_redis()
    serialized = json.dumps({"type": "dispatch", **payload})
    if delay_seconds > 0:
        due_ms = int((time.time() + delay_seconds) * 1000)
        await redis.zadd(DISPATCH_RETRIES_KEY, {serialized: due_ms})
    else:
        await redis.lpush(DISPATCH_QUEUE_KEY, serialized)


async def schedule_offer_expiry(
    offer_id: uuid.UUID,
    order_id: uuid.UUID,
    delay_seconds: int,
) -> None:
    """Schedule the 30-second timeout check for a newly created offer."""
    settings = get_settings()
    due_ms = int((time.time() + delay_seconds) * 1000)

    redis = get_redis()
    await redis.zadd(DISPATCH_EXPIRIES_KEY, {str(offer_id): due_ms})

    if settings.dispatch_mode == "qstash":
        await _publish_to_qstash(
            path="/api/internal/dispatch/expire",
            payload={"offer_id": str(offer_id), "order_id": str(order_id)},
            delay_seconds=delay_seconds,
            dedup_id=f"expire-{offer_id}-{delay_seconds}",
        )


def verify_qstash_signature(signature_header: str | None, raw_body: bytes) -> None:
    """Verify Upstash-Signature JWT using current or next signing key + raw body SHA-256."""
    settings = get_settings()
    if not signature_header:
        raise AppError(401, "MISSING_SIGNATURE", "Missing Upstash-Signature header.")

    candidate_keys = [
        k for k in (settings.qstash_current_signing_key, settings.qstash_next_signing_key) if k
    ]
    if not candidate_keys:
        raise AppError(500, "QSTASH_NOT_CONFIGURED", "QStash signing keys are not configured.")

    claims: dict | None = None
    last_err: Exception | None = None
    for key in candidate_keys:
        try:
            claims = jwt.decode(
                signature_header,
                key,
                algorithms=["HS256"],
                options={"verify_aud": False, "require": ["iss", "exp", "body"]},
            )
            break
        except jwt.PyJWTError as exc:
            last_err = exc

    if claims is None:
        logger.warning("QStash signature verification failed: %s", last_err)
        raise AppError(401, "INVALID_SIGNATURE", "Invalid QStash signature.")

    if claims.get("iss") != "Upstash":
        raise AppError(401, "INVALID_SIGNATURE", "Unexpected signature issuer.")

    expected_b64 = (
        base64.urlsafe_b64encode(hashlib.sha256(raw_body).digest())
        .decode("ascii")
        .rstrip("=")
    )
    actual_b64 = str(claims.get("body", "")).rstrip("=")
    if not hmac.compare_digest(expected_b64, actual_b64):
        raise AppError(401, "INVALID_SIGNATURE", "QStash body digest mismatch.")