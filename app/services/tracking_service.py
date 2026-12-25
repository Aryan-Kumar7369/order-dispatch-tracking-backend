import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.redis_client import (
    order_track_channel,
    order_track_meta_key,
    rider_active_orders_key,
    rider_meta_key,
)
from app.models.entities import Order, OrderStatus, Restaurant, Rider
from app.services.eta_service import compute_order_eta

logger = logging.getLogger("tomato.tracking")

TERMINAL_STATUSES = {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}


def _iso_or_none(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _parse_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        return None


async def cache_order_track_meta(
    redis,
    order: Order,
    rest_lat: float,
    rest_lng: float,
) -> None:
    """Store static/slow-changing tracking fields in Redis so 5s pings avoid Postgres."""
    key = order_track_meta_key(str(order.id))
    if order.status.value in TERMINAL_STATUSES:
        await redis.delete(key)
        return

    settings = get_settings()
    await redis.hset(
        key,
        mapping={
            "status": order.status.value,
            "payment_status": order.payment_status.value,
            "rider_id": str(order.rider_id) if order.rider_id else "",
            "rest_lat": str(rest_lat),
            "rest_lng": str(rest_lng),
            "drop_lat": str(order.drop_lat),
            "drop_lng": str(order.drop_lng),
            "accepted_at": _iso_or_none(order.accepted_at) or "",
        },
    )
    await redis.expire(key, settings.tracking_meta_ttl_seconds)


async def get_live_rider_location(
    db: AsyncSession,
    redis,
    rider_id: uuid.UUID | None,
) -> dict[str, Any] | None:
    """Prefer fresh Redis rider:meta hash; fall back to Postgres last_lat/last_lng."""
    if rider_id is None:
        return None

    try:
        meta = await redis.hgetall(rider_meta_key(str(rider_id)))
        if meta and meta.get("lat") and meta.get("lng"):
            updated_ms = meta.get("updated_at")
            updated_iso = (
                datetime.fromtimestamp(int(updated_ms) / 1000.0, tz=timezone.utc).isoformat()
                if updated_ms
                else None
            )
            return {
                "lat": float(meta["lat"]),
                "lng": float(meta["lng"]),
                "updated_at": updated_iso,
            }
    except Exception:
        logger.warning("Redis read failed for rider_meta %s", rider_id, exc_info=True)

    res = await db.execute(
        select(Rider.last_lat, Rider.last_lng, Rider.last_seen_at).where(Rider.id == rider_id)
    )
    row = res.one_or_none()
    if row is None or row[0] is None or row[1] is None:
        return None
    return {
        "lat": float(row[0]),
        "lng": float(row[1]),
        "updated_at": _iso_or_none(row[2]),
    }


async def build_tracking_snapshot(
    db: AsyncSession,
    redis,
    order: Order,
    rest_lat: float,
    rest_lng: float,
    event_name: str = "snapshot",
) -> dict[str, Any]:
    rider_loc = await get_live_rider_location(db, redis, order.rider_id)
    eta_info = compute_order_eta(
        status=order.status,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
        rider_lat=rider_loc["lat"] if rider_loc else None,
        rider_lng=rider_loc["lng"] if rider_loc else None,
        accepted_at=order.accepted_at,
    )
    return {
        "event": event_name,
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "rider_location": rider_loc,
        "restaurant_location": {"lat": rest_lat, "lng": rest_lng},
        "drop_location": {"lat": order.drop_lat, "lng": order.drop_lng},
        "eta_seconds": eta_info["eta_seconds"],
        "distance_km": eta_info["distance_km"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


async def publish_order_event(redis, order_id: str, payload: dict[str, Any]) -> None:
    """Best-effort publish to Redis Pub/Sub channel track:order:{order_id}."""
    try:
        await redis.publish(order_track_channel(order_id), json.dumps(payload))
    except Exception:
        logger.warning("Failed to publish tracking event for order %s", order_id, exc_info=True)


async def publish_status_change(
    db: AsyncSession,
    redis,
    order: Order,
    event_name: str = "status",
) -> None:
    """Update Redis tracking metadata cache and broadcast status/assignment event."""
    try:
        rest_res = await db.execute(
            select(Restaurant.lat, Restaurant.lng).where(Restaurant.id == order.restaurant_id)
        )
        rest_row = rest_res.one_or_none()
        if rest_row is None:
            return
        rest_lat, rest_lng = float(rest_row[0]), float(rest_row[1])

        await cache_order_track_meta(redis, order, rest_lat, rest_lng)
        payload = await build_tracking_snapshot(
            db, redis, order, rest_lat, rest_lng, event_name=event_name
        )
        await publish_order_event(redis, str(order.id), payload)
    except Exception:
        logger.warning("publish_status_change failed for order %s", order.id, exc_info=True)


async def publish_rider_location_updates(
    session_factory,
    redis,
    rider_id: str,
    lat: float,
    lng: float,
    updated_at_ms: int,
) -> int:
    """
    Hot-path fan-out on every 5s rider location ping.
    Reads active orders + track metadata strictly from Redis (0 DB queries on cache hit).
    Returns number of tracking events published.
    """
    published = 0
    try:
        active_order_ids = await redis.smembers(rider_active_orders_key(rider_id))
        if not active_order_ids:
            return 0

        updated_iso = datetime.fromtimestamp(updated_at_ms / 1000.0, tz=timezone.utc).isoformat()
        now = datetime.now(timezone.utc)

        for oid in active_order_ids:
            meta = await redis.hgetall(order_track_meta_key(oid))

            if not meta:
                # Cache miss (e.g., first ping after Redis restart): warm once from Postgres
                async with session_factory() as db:
                    res = await db.execute(
                        select(Order, Restaurant.lat, Restaurant.lng)
                        .join(Restaurant, Order.restaurant_id == Restaurant.id)
                        .where(Order.id == uuid.UUID(oid))
                    )
                    row = res.one_or_none()
                    if row is None:
                        await redis.srem(rider_active_orders_key(rider_id), oid)
                        continue
                    order, rest_lat, rest_lng = row[0], float(row[1]), float(row[2])
                    if order.status.value in TERMINAL_STATUSES or str(order.rider_id) != rider_id:
                        await redis.srem(rider_active_orders_key(rider_id), oid)
                        continue
                    await cache_order_track_meta(redis, order, rest_lat, rest_lng)
                    meta = {
                        "status": order.status.value,
                        "payment_status": order.payment_status.value,
                        "rider_id": str(order.rider_id),
                        "rest_lat": str(rest_lat),
                        "rest_lng": str(rest_lng),
                        "drop_lat": str(order.drop_lat),
                        "drop_lng": str(order.drop_lng),
                        "accepted_at": _iso_or_none(order.accepted_at) or "",
                    }

            if meta.get("status") in TERMINAL_STATUSES or meta.get("rider_id") != rider_id:
                await redis.srem(rider_active_orders_key(rider_id), oid)
                continue

            eta_info = compute_order_eta(
                status=meta["status"],
                rest_lat=float(meta["rest_lat"]),
                rest_lng=float(meta["rest_lng"]),
                drop_lat=float(meta["drop_lat"]),
                drop_lng=float(meta["drop_lng"]),
                rider_lat=lat,
                rider_lng=lng,
                accepted_at=_parse_iso(meta.get("accepted_at")),
                now=now,
            )
            payload = {
                "event": "location",
                "order_id": oid,
                "status": meta["status"],
                "payment_status": meta.get("payment_status", "SUCCEEDED"),
                "rider_id": rider_id,
                "rider_location": {
                    "lat": lat,
                    "lng": lng,
                    "updated_at": updated_iso,
                },
                "restaurant_location": {
                    "lat": float(meta["rest_lat"]),
                    "lng": float(meta["rest_lng"]),
                },
                "drop_location": {
                    "lat": float(meta["drop_lat"]),
                    "lng": float(meta["drop_lng"]),
                },
                "eta_seconds": eta_info["eta_seconds"],
                "distance_km": eta_info["distance_km"],
                "timestamp": now.isoformat(),
            }
            await publish_order_event(redis, oid, payload)
            published += 1
    except Exception:
        logger.warning("Location fan-out failed for rider %s", rider_id, exc_info=True)

    return published


async def compute_eta_for_order(db: AsyncSession, redis, order: Order) -> int | None:
    """Helper used by GET /api/orders/:id so polling and SSE report identical ETAs."""
    rest_res = await db.execute(
        select(Restaurant.lat, Restaurant.lng).where(Restaurant.id == order.restaurant_id)
    )
    rest_row = rest_res.one_or_none()
    if rest_row is None:
        return None
    rider_loc = await get_live_rider_location(db, redis, order.rider_id)
    eta_info = compute_order_eta(
        status=order.status,
        rest_lat=float(rest_row[0]),
        rest_lng=float(rest_row[1]),
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
        rider_lat=rider_loc["lat"] if rider_loc else None,
        rider_lng=rider_loc["lng"] if rider_loc else None,
        accepted_at=order.accepted_at,
    )
    return eta_info["eta_seconds"]