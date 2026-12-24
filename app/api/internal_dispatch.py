import json
import uuid

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.services.dispatch_publisher import verify_qstash_signature
from app.services.dispatch_service import dispatch_order, expire_offer

router = APIRouter(prefix="/api/internal/dispatch", include_in_schema=False)


async def _parse_verified_qstash(request: Request) -> dict:
    raw_body = await request.body()
    verify_qstash_signature(request.headers.get("Upstash-Signature"), raw_body)
    try:
        return json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise AppError(400, "INVALID_JSON", "Invalid JSON payload.")


@router.post("/run")
async def internal_run_dispatch(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    payload = await _parse_verified_qstash(request)
    order_id = uuid.UUID(payload["order_id"])
    attempt = int(payload.get("attempt", 0))
    redis = get_redis()
    return await dispatch_order(db, redis, order_id, attempt=attempt)


@router.post("/expire")
async def internal_expire_offer(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    payload = await _parse_verified_qstash(request)
    offer_id = uuid.UUID(payload["offer_id"])
    order_id = uuid.UUID(payload["order_id"]) if payload.get("order_id") else None
    redis = get_redis()
    return await expire_offer(db, redis, offer_id, order_id=order_id)