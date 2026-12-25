import time
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.redis_client import (
    RIDERS_GEO_KEY,
    RIDERS_HEARTBEATS_KEY,
    get_redis,
    rider_db_sync_key,
    rider_meta_key,
    rider_online_key,
)
from app.core.security import AuthUser, get_current_user
from app.models.entities import DispatchOffer, OfferStatus, Rider, UserRole
from app.schemas.orders import OrderOut
from app.schemas.riders import (
    LocationPingRequest,
    LocationPingResponse,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.services.dispatch_service import accept_offer
from app.services.order_service import serialize_order

from app.core.database import AsyncSessionLocal
from app.services.tracking_service import (
    compute_eta_for_order,
    publish_rider_location_updates,
    publish_status_change,
)

router = APIRouter(prefix="/api/riders", tags=["Riders"])


def _assert_rider_access(rider_id: uuid.UUID, user: AuthUser) -> None:
    if user.role == UserRole.ADMIN.value:
        return
    if user.role == UserRole.RIDER.value and user.actor_id == str(rider_id):
        return
    raise AppError(403, "FORBIDDEN", "You do not have access to this rider profile.")


@router.post("/{rider_id}/location", response_model=LocationPingResponse)
async def update_rider_location(
    rider_id: uuid.UUID,
    body: LocationPingRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    _assert_rider_access(rider_id, user)
    settings = get_settings()
    redis = get_redis()
    rid = str(rider_id)
    now_epoch = time.time()
    now_ms = int(now_epoch * 1000)

   
    pipe = redis.pipeline(transaction=False)
    
    pipe.geoadd(RIDERS_GEO_KEY, (body.lng, body.lat, rid))
    pipe.setex(rider_online_key(rid), settings.rider_offline_seconds, "1")
    pipe.zadd(RIDERS_HEARTBEATS_KEY, {rid: now_ms})
    pipe.hset(
        rider_meta_key(rid),
        mapping={
            "lat": str(body.lat),
            "lng": str(body.lng),
            "speed_kmh": "" if body.speed_kmh is None else str(body.speed_kmh),
            "heading": "" if body.heading is None else str(body.heading),
            "updated_at": str(now_ms),
        },
    )
    pipe.expire(rider_meta_key(rid), settings.rider_offline_seconds * 2)
    await pipe.execute()

  
    synced_to_db = False
    should_sync = await redis.set(
        rider_db_sync_key(rid),
        "1",
        ex=settings.location_db_sync_seconds,
        nx=True,
    )
    if should_sync:
        res = await db.execute(
            update(Rider)
            .where(Rider.id == rider_id)
            .values(
                is_online=True,
                last_lat=body.lat,
                last_lng=body.lng,
                last_seen_at=datetime.now(timezone.utc),
            )
            .returning(Rider.id)
        )
        if res.scalar_one_or_none() is None:
            raise AppError(404, "RIDER_NOT_FOUND", "Rider not found.")
        await db.commit()
        synced_to_db = True

    await publish_rider_location_updates(
        AsyncSessionLocal, redis, rid, body.lat, body.lng, now_ms
    )
    
    return LocationPingResponse(
        rider_id=rid,
        lat=body.lat,
        lng=body.lng,
        is_online=True,
        offline_after_seconds=settings.rider_offline_seconds,
        synced_to_db=synced_to_db,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def list_rider_offers(
    rider_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    _assert_rider_access(rider_id, user)
    now = datetime.now(timezone.utc)


    res = await db.execute(
        select(DispatchOffer.id, DispatchOffer.order_id)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at > now,
        )
        .order_by(DispatchOffer.created_at.desc())
    )
    offers = [
        RiderOfferItem(offer_id=str(oid), order_id=str(ord_id))
        for oid, ord_id in res.all()
    ]
    return RiderOffersResponse(offers=offers)


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=OrderOut)
async def accept_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    redis = get_redis()
    order = await accept_offer(
        db=db,
        redis=redis,
        rider_id=rider_id,
        offer_id=offer_id,
        user=user,
    )

    await publish_status_change(db, redis, order, event_name="rider_assigned")
    eta_seconds = await compute_eta_for_order(db, redis, order)
    return serialize_order(order, eta_seconds=eta_seconds)
