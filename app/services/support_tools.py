import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import rider_online_key
from app.models.entities import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.core.security import AuthUser
from app.schemas.support import DelayReason
from app.services.eta_service import compute_order_eta, estimate_travel
from app.services.order_service import assert_can_access_order
from app.services.tracking_service import get_live_rider_location


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    utc_dt = _ensure_utc(dt)
    return utc_dt.isoformat() if utc_dt is not None else None


async def _load_authorized_order(
    db: AsyncSession,
    order_id: uuid.UUID,
    user: AuthUser,
) -> tuple[Order, float, float]:
    res = await db.execute(
        select(Order, Restaurant.lat, Restaurant.lng)
        .join(Restaurant, Order.restaurant_id == Restaurant.id)
        .where(Order.id == order_id)
    )
    row = res.one_or_none()
    if row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")
    order, rest_lat, rest_lng = row[0], float(row[1]), float(row[2])
    assert_can_access_order(order, user)
    return order, rest_lat, rest_lng


async def tool_get_order_snapshot(
    db: AsyncSession,
    redis,
    user: AuthUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    order, rest_lat, rest_lng = await _load_authorized_order(db, order_id, user)
    rider_loc = await get_live_rider_location(db, redis, order.rider_id)
    eta_info = compute_order_eta(
        status=order.status,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
        rider_lat=rider_loc["lat"] if rider_loc else None,
        rider_lng=rider_loc["lng"] if rider_loc else None,
        accepted_at=_ensure_utc(order.accepted_at),
    )
    return {
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "total": float(order.total),
        "item_count": len(order.items or []),
        "eta_seconds": eta_info["eta_seconds"],
        "distance_km": eta_info["distance_km"],
        "saved_delay_reason": order.delay_reason,
        "timestamps": {
            "placed_at": _iso(order.placed_at),
            "accepted_at": _iso(order.accepted_at),
            "ready_at": _iso(order.ready_at),
            "assigned_at": _iso(order.assigned_at),
            "picked_up_at": _iso(order.picked_up_at),
            "delivered_at": _iso(order.delivered_at),
            "cancelled_at": _iso(order.cancelled_at),
        },
    }


async def tool_get_order_events(
    db: AsyncSession,
    _redis,
    user: AuthUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    order, _rest_lat, _rest_lng = await _load_authorized_order(db, order_id, user)

    ev_res = await db.execute(
        select(OrderEvent)
        .where(OrderEvent.order_id == order.id)
        .order_by(OrderEvent.created_at.asc())
        .limit(30)
    )
    events = [
        {
            "event_type": ev.event_type,
            "actor_role": ev.actor_role,
            "payload": ev.payload,
            "created_at": _iso(ev.created_at),
        }
        for ev in ev_res.scalars().all()
    ]

    offer_res = await db.execute(
        select(DispatchOffer.status, func.count(DispatchOffer.id))
        .where(DispatchOffer.order_id == order.id)
        .group_by(DispatchOffer.status)
    )
    offer_counts = {status.value: int(cnt) for status, cnt in offer_res.all()}

    return {
        "order_id": str(order.id),
        "events": events,
        "offer_counts": {
            "PENDING": offer_counts.get(OfferStatus.PENDING.value, 0),
            "ACCEPTED": offer_counts.get(OfferStatus.ACCEPTED.value, 0),
            "EXPIRED": offer_counts.get(OfferStatus.EXPIRED.value, 0),
            "REJECTED": offer_counts.get(OfferStatus.REJECTED.value, 0),
            "CANCELLED": offer_counts.get(OfferStatus.CANCELLED.value, 0),
        },
    }


async def tool_get_rider_live_status(
    db: AsyncSession,
    redis,
    user: AuthUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    order, _rest_lat, _rest_lng = await _load_authorized_order(db, order_id, user)
    if order.rider_id is None:
        return {"assigned": False, "rider_id": None}

    r_res = await db.execute(select(Rider).where(Rider.id == order.rider_id))
    rider = r_res.scalar_one_or_none()
    if rider is None:
        return {"assigned": False, "rider_id": str(order.rider_id)}

    now = datetime.now(timezone.utc)
    rider_loc = await get_live_rider_location(db, redis, rider.id)

    heartbeat_alive = False
    try:
        heartbeat_alive = (await redis.get(rider_online_key(str(rider.id)))) is not None
    except Exception:
        heartbeat_alive = rider.is_online

    last_seen_dt: datetime | None = None
    if rider_loc and rider_loc.get("updated_at"):
        try:
            last_seen_dt = _ensure_utc(datetime.fromisoformat(rider_loc["updated_at"]))
        except ValueError:
            last_seen_dt = _ensure_utc(rider.last_seen_at)
    else:
        last_seen_dt = _ensure_utc(rider.last_seen_at)

    seconds_since_ping = (
        max(0, int((now - last_seen_dt).total_seconds())) if last_seen_dt else None
    )

    return {
        "assigned": True,
        "rider_id": str(rider.id),
        "is_online": heartbeat_alive,
        "seconds_since_last_ping": seconds_since_ping,
        "last_location": (
            {"lat": rider_loc["lat"], "lng": rider_loc["lng"]} if rider_loc else None
        ),
        "active_orders_count": rider.active_orders_count,
        "capacity": rider.capacity,
    }


async def classify_order_delay(
    db: AsyncSession,
    redis,
    order: Order,
    rest_lat: float,
    rest_lng: float,
    persist: bool = True,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Deterministically classify delay reason from real DB timestamps and live Redis telemetry."""
    settings = get_settings()
    current = _ensure_utc(now) or datetime.now(timezone.utc)

    offer_res = await db.execute(
        select(DispatchOffer.status, func.count(DispatchOffer.id))
        .where(DispatchOffer.order_id == order.id)
        .group_by(DispatchOffer.status)
    )
    offer_counts = {status.value: int(cnt) for status, cnt in offer_res.all()}
    expired_offers = offer_counts.get(OfferStatus.EXPIRED.value, 0)
    pending_offers = offer_counts.get(OfferStatus.PENDING.value, 0)

    placed_at = _ensure_utc(order.placed_at)
    accepted_at = _ensure_utc(order.accepted_at)
    ready_at = _ensure_utc(order.ready_at)
    assigned_at = _ensure_utc(order.assigned_at)
    picked_up_at = _ensure_utc(order.picked_up_at)
    delivered_at = _ensure_utc(order.delivered_at)

    _road_km, expected_transit_sec = estimate_travel(
        rest_lat, rest_lng, order.drop_lat, order.drop_lng
    )
    transit_threshold_sec = max(
        settings.delay_transit_min_seconds,
        int(expected_transit_sec * settings.delay_transit_multiplier),
    )

    reason = DelayReason.ON_TIME
    is_delayed = False
    summary = "Order is progressing within normal time targets."
    evidence: dict[str, Any] = {
        "expired_offers": expired_offers,
        "pending_offers": pending_offers,
        "expected_transit_seconds": expected_transit_sec,
    }

    if order.status == OrderStatus.CANCELLED:
        summary = "Order was cancelled."
        existing = order.delay_reason
        if existing and existing in DelayReason._value2member_map_:
            reason = DelayReason(existing)
        evidence["cancelled_at"] = _iso(order.cancelled_at)

    elif order.status == OrderStatus.DELIVERED:
        prep_sec = (
            int((ready_at - accepted_at).total_seconds())
            if ready_at and accepted_at
            else 0
        )
        transit_sec = (
            int((delivered_at - picked_up_at).total_seconds())
            if delivered_at and picked_up_at
            else 0
        )
        evidence.update({"prep_seconds": prep_sec, "transit_seconds": transit_sec})
        if transit_sec > transit_threshold_sec:
            reason = DelayReason.TRAFFIC_OR_TRANSIT_DELAY
            is_delayed = True
            summary = f"Delivered after longer transit ({transit_sec // 60}m vs {transit_threshold_sec // 60}m SLA)."
        elif expired_offers >= settings.delay_offer_timeout_count:
            reason = DelayReason.DISPATCH_OFFER_TIMEOUTS
            is_delayed = True
            summary = f"Delivered after {expired_offers} rider offer timeouts."
        elif prep_sec > settings.delay_prep_seconds:
            reason = DelayReason.RESTAURANT_PREP_DELAY
            is_delayed = True
            summary = f"Delivered after extended kitchen prep ({prep_sec // 60}m)."
        else:
            summary = "Order was delivered on time."

    elif order.status == OrderStatus.PLACED and order.payment_status != PaymentStatus.SUCCEEDED:
        elapsed = int((current - placed_at).total_seconds()) if placed_at else 0
        evidence["elapsed_since_placed_seconds"] = elapsed
        if elapsed > settings.delay_payment_pending_seconds:
            reason = DelayReason.PAYMENT_PENDING
            is_delayed = True
            summary = f"Waiting on payment confirmation for {elapsed // 60}m."
        else:
            summary = "Order is placed and awaiting payment confirmation."

    elif order.status == OrderStatus.ACCEPTED:
        elapsed = int((current - accepted_at).total_seconds()) if accepted_at else 0
        evidence["elapsed_since_accepted_seconds"] = elapsed
        if elapsed > settings.delay_prep_seconds:
            reason = DelayReason.RESTAURANT_PREP_DELAY
            is_delayed = True
            summary = f"Kitchen preparation has taken {elapsed // 60}m (threshold {settings.delay_prep_seconds // 60}m)."
        else:
            summary = f"Restaurant is preparing the order ({elapsed // 60}m elapsed)."

    elif order.status == OrderStatus.READY and order.rider_id is None:
        elapsed = int((current - ready_at).total_seconds()) if ready_at else 0
        evidence["elapsed_since_ready_seconds"] = elapsed
        if expired_offers >= settings.delay_offer_timeout_count:
            reason = DelayReason.DISPATCH_OFFER_TIMEOUTS
            is_delayed = True
            summary = f"{expired_offers} consecutive rider offers expired unanswered."
        elif elapsed > settings.delay_dispatch_wait_seconds:
            reason = DelayReason.DISPATCH_NO_RIDER_AVAILABLE
            is_delayed = True
            summary = f"Order has been READY for {elapsed // 60}m with no rider assigned yet."
        else:
            summary = "Food is ready and dispatch is matching the nearest free rider."

    elif order.status == OrderStatus.READY and order.rider_id is not None:
        assigned_elapsed = int((current - assigned_at).total_seconds()) if assigned_at else 0
        rider_loc = await get_live_rider_location(db, redis, order.rider_id)
        try:
            is_online = (await redis.get(rider_online_key(str(order.rider_id)))) is not None
        except Exception:
            is_online = True
        last_seen = _ensure_utc(
            datetime.fromisoformat(rider_loc["updated_at"])
            if rider_loc and rider_loc.get("updated_at")
            else None
        )
        ping_age = int((current - last_seen).total_seconds()) if last_seen else None
        evidence.update({
            "elapsed_since_assigned_seconds": assigned_elapsed,
            "rider_online": is_online,
            "seconds_since_last_ping": ping_age,
        })
        if (not is_online) or (ping_age is not None and ping_age > settings.rider_offline_seconds):
            reason = DelayReason.RIDER_OFFLINE_OR_STALLED
            is_delayed = True
            summary = "Assigned rider heartbeat is stale or offline."
        elif assigned_elapsed > settings.delay_pickup_stall_seconds:
            reason = DelayReason.RIDER_OFFLINE_OR_STALLED
            is_delayed = True
            summary = f"Rider has not picked up the order {assigned_elapsed // 60}m after assignment."
        else:
            summary = "Rider is assigned and heading to the restaurant for pickup."

    elif order.status == OrderStatus.PICKED_UP:
        transit_elapsed = int((current - picked_up_at).total_seconds()) if picked_up_at else 0
        rider_loc = await get_live_rider_location(db, redis, order.rider_id)
        is_online = True
        ping_age = None
        if order.rider_id is not None:
            try:
                is_online = (await redis.get(rider_online_key(str(order.rider_id)))) is not None
            except Exception:
                is_online = True
            if rider_loc and rider_loc.get("updated_at"):
                last_seen = _ensure_utc(datetime.fromisoformat(rider_loc["updated_at"]))
                ping_age = int((current - last_seen).total_seconds()) if last_seen else None
        evidence.update({
            "elapsed_since_pickup_seconds": transit_elapsed,
            "transit_threshold_seconds": transit_threshold_sec,
            "rider_online": is_online,
            "seconds_since_last_ping": ping_age,
        })
        if (not is_online) or (ping_age is not None and ping_age > settings.rider_offline_seconds):
            reason = DelayReason.RIDER_OFFLINE_OR_STALLED
            is_delayed = True
            summary = "Rider went offline or stopped sending location pings in transit."
        elif transit_elapsed > transit_threshold_sec:
            reason = DelayReason.TRAFFIC_OR_TRANSIT_DELAY
            is_delayed = True
            summary = f"In transit for {transit_elapsed // 60}m (threshold {transit_threshold_sec // 60}m)."
        else:
            summary = f"Order is on the way ({transit_elapsed // 60}m since pickup)."

    if persist and order.status != OrderStatus.CANCELLED:
        if order.delay_reason != reason.value:
            order.delay_reason = reason.value
            await db.commit()

    return {
        "order_id": str(order.id),
        "status": order.status.value,
        "delay_reason": reason.value,
        "is_delayed": is_delayed,
        "summary": summary,
        "evidence": evidence,
    }


async def tool_classify_delay_reason(
    db: AsyncSession,
    redis,
    user: AuthUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    order, rest_lat, rest_lng = await _load_authorized_order(db, order_id, user)
    return await classify_order_delay(db, redis, order, rest_lat, rest_lng, persist=True)


TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_order_snapshot",
            "description": "Fetch authoritative live status, payment status, ETA seconds, distance, and timestamps for an order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_events",
            "description": "Fetch chronological audit events and dispatch offer counts (pending, accepted, expired).",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_rider_live_status",
            "description": "Fetch assigned rider online heartbeat, ping age in seconds, coordinates, and active load.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "classify_delay_reason",
            "description": "Run the deterministic ops delay classifier and return delay_reason enum, is_delayed flag, and evidence.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
]

TOOL_HANDLERS = {
    "get_order_snapshot": tool_get_order_snapshot,
    "get_order_events": tool_get_order_events,
    "get_rider_live_status": tool_get_rider_live_status,
    "classify_delay_reason": tool_classify_delay_reason,
}