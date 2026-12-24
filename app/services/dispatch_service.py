import logging
import math
import time
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.redis_client import (
    DISPATCH_EXPIRIES_KEY,
    RIDERS_GEO_KEY,
    RIDERS_HEARTBEATS_KEY,
    dispatch_tried_key,
    rider_active_orders_key,
    rider_online_key,
)
from app.core.security import AuthUser
from app.models.entities import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    Restaurant,
    Rider,
    UserRole,
)
from app.services.dispatch_publisher import enqueue_dispatch, schedule_offer_expiry

logger = logging.getLogger("tomato.dispatch")


async def _cleanup_stale_riders(
    db: AsyncSession,
    redis,
    stale_ids: list[str],
) -> None:

    if not stale_ids:
        return
    try:
        await redis.zrem(RIDERS_GEO_KEY, *stale_ids)
        await redis.zrem(RIDERS_HEARTBEATS_KEY, *stale_ids)
    except Exception:
        logger.warning("Failed removing stale riders from Redis", exc_info=True)

    uuids = [uuid.UUID(rid) for rid in stale_ids]
    await db.execute(
        update(Rider).where(Rider.id.in_(uuids)).values(is_online=False)
    )


async def sweep_offline_riders(db: AsyncSession, redis, batch_size: int = 200) -> int:
    
    settings = get_settings()
    cutoff_ms = int((time.time() - settings.rider_offline_seconds) * 1000)
    stale_ids = await redis.zrangebyscore(
        RIDERS_HEARTBEATS_KEY, "-inf", cutoff_ms, start=0, num=batch_size
    )
    if not stale_ids:
        return 0

    await _cleanup_stale_riders(db, redis, stale_ids)
    await db.commit()
    return len(stale_ids)


async def dispatch_order(
    db: AsyncSession,
    redis,
    order_id: uuid.UUID,
    attempt: int = 0,
) -> dict:
    
    settings = get_settings()
    now = datetime.now(timezone.utc)

  
    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        return {"action": "order_not_found", "order_id": str(order_id)}
    if order.status != OrderStatus.READY or order.rider_id is not None:
        return {"action": "not_dispatchable", "status": order.status.value}

   
    pending_res = await db.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.status == OfferStatus.PENDING,
        )
        .with_for_update()
    )
    existing_offer = pending_res.scalar_one_or_none()
    expired_offer_id: str | None = None
    dirty_db = False

    if existing_offer is not None:
        if existing_offer.expires_at > now:
            return {
                "action": "already_pending",
                "offer_id": str(existing_offer.id),
            }
       
        existing_offer.status = OfferStatus.EXPIRED
        existing_offer.responded_at = now
        expired_offer_id = str(existing_offer.id)
        await redis.sadd(dispatch_tried_key(str(order.id)), str(existing_offer.rider_id))
        db.add(
            OrderEvent(
                id=uuid.uuid4(),
                order_id=order.id,
                event_type="OFFER_EXPIRED",
                actor_id=str(existing_offer.rider_id),
                actor_role="system",
                payload={"offer_id": expired_offer_id, "reason": "inline_sweep"},
            )
        )
        await db.flush()
        dirty_db = True


    rest_res = await db.execute(
        select(Restaurant.lat, Restaurant.lng).where(Restaurant.id == order.restaurant_id)
    )
    rest_row = rest_res.one_or_none()
    if rest_row is None:
        if dirty_db:
            await db.commit()
        return {"action": "restaurant_not_found"}
    rest_lat, rest_lng = rest_row


    geo_hits = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=rest_lng,
        latitude=rest_lat,
        radius=settings.dispatch_radius_km,
        unit="km",
        sort="ASC",
        count=50,
        withdist=True,
    )

    candidate_ids: list[str] = [member for member, _dist in geo_hits]
    distance_map: dict[str, float] = {member: float(dist) for member, dist in geo_hits}

    live_ids: list[str] = []
    stale_ids: list[str] = []

    if candidate_ids:
   
        online_flags = await redis.mget([rider_online_key(rid) for rid in candidate_ids])
        for rid, flag in zip(candidate_ids, online_flags):
            if flag is not None:
                live_ids.append(rid)
            else:
                stale_ids.append(rid)

    if stale_ids:
        await _cleanup_stale_riders(db, redis, stale_ids)
        dirty_db = True

    tried_key = dispatch_tried_key(str(order.id))
    tried_ids = set(await redis.smembers(tried_key))
    eligible_ids = [rid for rid in live_ids if rid not in tried_ids]

  
    selected_offer: DispatchOffer | None = None
    if eligible_ids:
        eligible_uuids = [uuid.UUID(rid) for rid in eligible_ids]
        cap_res = await db.execute(
            select(Rider.id)
            .where(
                Rider.id.in_(eligible_uuids),
                Rider.active_orders_count < Rider.capacity,
            )
        )
        has_capacity = {str(r_id) for r_id in cap_res.scalars().all()}

        for rid in eligible_ids:
            if rid not in has_capacity:
                continue

         
            r_res = await db.execute(
                select(Rider)
                .where(Rider.id == uuid.UUID(rid))
                .with_for_update()
            )
            rider = r_res.scalar_one_or_none()
            if rider is None or rider.active_orders_count >= rider.capacity:
                continue

            expires_at = now + timedelta(seconds=settings.offer_ttl_seconds)
            offer = DispatchOffer(
                id=uuid.uuid4(),
                order_id=order.id,
                rider_id=rider.id,
                status=OfferStatus.PENDING,
                expires_at=expires_at,
            )
            db.add(offer)
            db.add(
                OrderEvent(
                    id=uuid.uuid4(),
                    order_id=order.id,
                    event_type="OFFER_CREATED",
                    actor_id=str(rider.id),
                    actor_role="system",
                    payload={
                        "offer_id": str(offer.id),
                        "distance_km": round(distance_map.get(rid, 0.0), 3),
                        "expires_at": expires_at.isoformat(),
                    },
                )
            )
            selected_offer = offer
            dirty_db = True
            break

    if dirty_db:
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            return {"action": "concurrent_offer_exists"}

    if expired_offer_id:
        await redis.zrem(DISPATCH_EXPIRIES_KEY, expired_offer_id)

 
    if selected_offer is not None:
        await redis.sadd(tried_key, str(selected_offer.rider_id))
        await redis.expire(tried_key, 3600)
        try:
            await schedule_offer_expiry(
                offer_id=selected_offer.id,
                order_id=order.id,
                delay_seconds=settings.offer_ttl_seconds,
            )
        except Exception:
            logger.exception("Failed to schedule expiry for offer %s", selected_offer.id)
        return {
            "action": "offer_created",
            "offer_id": str(selected_offer.id),
            "rider_id": str(selected_offer.rider_id),
        }

  
    if tried_ids:
        await redis.delete(tried_key)

    if attempt < settings.dispatch_max_retries:
        retry_delay = min(10 * (attempt + 1), 30)
        try:
            await enqueue_dispatch(
                order_id=order.id,
                attempt=attempt + 1,
                delay_seconds=retry_delay,
            )
        except Exception:
            logger.exception("Failed to schedule dispatch retry for order %s", order.id)
        return {
            "action": "retry_scheduled",
            "attempt": attempt + 1,
            "delay_seconds": retry_delay,
        }

    return {"action": "no_rider_available", "attempts_exhausted": attempt}


async def expire_offer(
    db: AsyncSession,
    redis,
    offer_id: uuid.UUID,
    order_id: uuid.UUID | None = None,
) -> dict:
    
    now = datetime.now(timezone.utc)

    
    if order_id is None:
        lookup = await db.execute(
            select(DispatchOffer.order_id).where(DispatchOffer.id == offer_id)
        )
        order_id = lookup.scalar_one_or_none()
        if order_id is None:
            await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer_id))
            return {"action": "offer_not_found"}

   
    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()

    offer_res = await db.execute(
        select(DispatchOffer)
        .where(DispatchOffer.id == offer_id)
        .with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer_id))
        return {"action": "offer_not_found"}

    if offer.status != OfferStatus.PENDING:
        await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer_id))
        return {"action": "already_handled", "status": offer.status.value}

    if offer.expires_at > now:
        remaining = max(1, math.ceil((offer.expires_at - now).total_seconds()))
        await schedule_offer_expiry(offer.id, order_id, remaining)
        return {"action": "not_expired_yet", "retry_in": remaining}

    offer.status = OfferStatus.EXPIRED
    offer.responded_at = now
    db.add(
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order_id,
            event_type="OFFER_EXPIRED",
            actor_id=str(offer.rider_id),
            actor_role="system",
            payload={"offer_id": str(offer.id)},
        )
    )
    await db.commit()

    await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer.id))
    await redis.sadd(dispatch_tried_key(str(order_id)), str(offer.rider_id))
    await redis.expire(dispatch_tried_key(str(order_id)), 3600)

    if order is not None and order.status == OrderStatus.READY and order.rider_id is None:
        next_result = await dispatch_order(db, redis, order_id, attempt=0)
        return {"action": "expired_and_redispatched", "next": next_result}

    return {"action": "expired_order_closed"}


async def accept_offer(
    db: AsyncSession,
    redis,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    user: AuthUser,
) -> Order:
    
    if user.role != UserRole.ADMIN.value and (
        user.role != UserRole.RIDER.value or user.actor_id != str(rider_id)
    ):
        raise AppError(403, "FORBIDDEN", "You can only accept offers for your own rider profile.")

    
    meta = await db.execute(
        select(DispatchOffer.order_id).where(DispatchOffer.id == offer_id)
    )
    order_id = meta.scalar_one_or_none()
    if order_id is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found.")

    now = datetime.now(timezone.utc)

    # 1. Lock ORDER
    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")

    # 2. Lock OFFER
    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found.")

    if offer.rider_id != rider_id:
        raise AppError(403, "FORBIDDEN", "This offer belongs to a different rider.")

    if offer.status != OfferStatus.PENDING:
        raise AppError(
            409,
            "OFFER_NOT_PENDING",
            f"Offer is no longer pending (status: {offer.status.value}).",
        )

    if offer.expires_at <= now:
        raise AppError(409, "OFFER_EXPIRED", "This offer has expired.")

    if order.status != OrderStatus.READY:
        raise AppError(
            409,
            "INVALID_ORDER_STATE",
            f"Order cannot be accepted in status '{order.status.value}'.",
        )

    if order.rider_id is not None:
        raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order already has a rider assigned.")

    # 3. Lock RIDER
    rider_res = await db.execute(
        select(Rider).where(Rider.id == rider_id).with_for_update()
    )
    rider = rider_res.scalar_one_or_none()
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found.")

    if rider.active_orders_count >= rider.capacity:
       
        offer.status = OfferStatus.REJECTED
        offer.responded_at = now
        db.add(
            OrderEvent(
                id=uuid.uuid4(),
                order_id=order.id,
                event_type="OFFER_REJECTED_CAPACITY",
                actor_id=str(rider.id),
                actor_role=user.role,
                payload={"offer_id": str(offer.id)},
            )
        )
        await db.commit()
        try:
            await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer.id))
            await enqueue_dispatch(order.id, attempt=0)
        except Exception:
            logger.exception("Failed to re-dispatch order %s after capacity reject", order.id)
        raise AppError(409, "RIDER_AT_CAPACITY", "Rider has reached maximum concurrent order capacity.")

    
    offer.status = OfferStatus.ACCEPTED
    offer.responded_at = now
    order.rider_id = rider.id
    order.assigned_at = now
    rider.active_orders_count += 1

    db.add(
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order.id,
            event_type="RIDER_ASSIGNED",
            actor_id=user.actor_id,
            actor_role=user.role,
            payload={"rider_id": str(rider.id), "offer_id": str(offer.id)},
        )
    )

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise AppError(409, "ASSIGNMENT_CONFLICT", "Offer conflicted with a concurrent update.")


    try:
        await redis.sadd(rider_active_orders_key(str(rider.id)), str(order.id))
        await redis.zrem(DISPATCH_EXPIRIES_KEY, str(offer.id))
    except Exception:
        logger.warning("Post-commit Redis sync failed for order %s", order.id, exc_info=True)

    return order