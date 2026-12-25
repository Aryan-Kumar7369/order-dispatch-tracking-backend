import asyncio
import json
import logging
import time
import uuid

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from redis.exceptions import RedisError
from sqlalchemy import select

from app.core.config import get_settings
from app.core.database import AsyncSessionLocal
from app.core.errors import AppError
from app.core.redis_client import create_pubsub_redis, order_track_channel
from app.core.security import AuthUser, get_current_user
from app.models.entities import Order, Restaurant
from app.services.order_service import assert_can_access_order
from app.services.tracking_service import TERMINAL_STATUSES, build_tracking_snapshot

router = APIRouter(prefix="/api/orders", tags=["Tracking"])
logger = logging.getLogger("tomato.sse")


def _format_sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: uuid.UUID,
    request: Request,
    user: AuthUser = Depends(get_current_user),
):
    """
    Real-time Server-Sent Events stream for live order status, rider coordinates, and ETA.
    Accepts JWT via Authorization: Bearer <token> or ?token=<jwt>.
    Events: snapshot, status, rider_assigned, location, reconnect, close.
    """
    # Short-lived DB read for auth check ONLY — closed before streaming begins!
    async with AsyncSessionLocal() as db:
        res = await db.execute(select(Order).where(Order.id == order_id))
        order = res.scalar_one_or_none()
        if order is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")
        assert_can_access_order(order, user)

    settings = get_settings()
    channel = order_track_channel(str(order_id))

    async def event_generator():
        yield "retry: 3000\n\n"

        pubsub_redis = create_pubsub_redis()
        pubsub = pubsub_redis.pubsub()

        try:
            # 1. Subscribe FIRST so no events are lost between snapshot read and loop start
            await pubsub.subscribe(channel)

            # 2. Fetch fresh snapshot in a short DB session and close immediately
            async with AsyncSessionLocal() as db:
                row_res = await db.execute(
                    select(Order, Restaurant.lat, Restaurant.lng)
                    .join(Restaurant, Order.restaurant_id == Restaurant.id)
                    .where(Order.id == order_id)
                )
                row = row_res.one_or_none()
                if row is None:
                    yield _format_sse("close", {"reason": "order_not_found"})
                    return
                fresh_order, rest_lat, rest_lng = row[0], float(row[1]), float(row[2])
                snapshot = await build_tracking_snapshot(
                    db, pubsub_redis, fresh_order, rest_lat, rest_lng, event_name="snapshot"
                )

            yield _format_sse("snapshot", snapshot)

            if snapshot["status"] in TERMINAL_STATUSES:
                yield _format_sse(
                    "close",
                    {"reason": "terminal_status", "status": snapshot["status"]},
                )
                return

            started_at = time.monotonic()
            last_keepalive = started_at

            # 3. Push loop — get_message waits on local TCP socket (0 Upstash poll commands)
            while True:
                if await request.is_disconnected():
                    break

                now_mono = time.monotonic()
                if now_mono - started_at >= settings.sse_max_seconds:
                    yield _format_sse(
                        "reconnect",
                        {"reason": "stream_window_elapsed", "order_id": str(order_id)},
                    )
                    break

                try:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=1.0,
                    )
                except (asyncio.TimeoutError, TimeoutError):
                    message = None
                except RedisError:
                    logger.warning("Pub/Sub dropped for order %s; requesting reconnect", order_id)
                    yield _format_sse(
                        "reconnect",
                        {"reason": "stream_interrupted", "order_id": str(order_id)},
                    )
                    break

                if message is not None and message.get("type") == "message":
                    try:
                        payload = json.loads(message["data"])
                    except (TypeError, json.JSONDecodeError):
                        continue

                    event_name = str(payload.get("event") or "status")
                    yield _format_sse(event_name, payload)
                    last_keepalive = time.monotonic()

                    if payload.get("status") in TERMINAL_STATUSES:
                        yield _format_sse(
                            "close",
                            {"reason": "terminal_status", "status": payload["status"]},
                        )
                        break
                elif now_mono - last_keepalive >= settings.sse_keepalive_seconds:
                    yield ": keepalive\n\n"
                    last_keepalive = now_mono
        finally:
            for coro in (
                pubsub.unsubscribe(channel),
                pubsub.aclose(),
                pubsub_redis.aclose(),
            ):
                try:
                    await coro
                except Exception:
                    pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )