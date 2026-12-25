import hashlib
import json
import uuid

from fastapi import APIRouter, Depends, Header, status
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.errors import AppError
from app.core.security import AuthUser, get_current_user, require_roles
from app.models.entities import (
    IdempotencyKey,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    UserRole,
)
from app.schemas.orders import (
    CreateOrderRequest,
    OrderOut,
    UpdateOrderStatusRequest,
)
from app.services.order_service import (
    apply_status_transition,
    assert_can_access_order,
    compute_items_and_total,
    serialize_order,
)

import logging
from app.core.redis_client import get_redis, rider_active_orders_key
from app.services.dispatch_publisher import enqueue_dispatch
from app.services.tracking_service import compute_eta_for_order, publish_status_change

logger = logging.getLogger("tomato.orders")

router = APIRouter(prefix="/api/orders", tags=["Orders"])


def _hash_request(body: CreateOrderRequest) -> str:
    canonical = json.dumps(
        body.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def _get_idem_record(
    db: AsyncSession, user_id: uuid.UUID, key: str
) -> IdempotencyKey | None:
    res = await db.execute(
        select(IdempotencyKey).where(
            IdempotencyKey.user_id == user_id,
            IdempotencyKey.key == key,
        )
    )
    return res.scalar_one_or_none()


def _replay_or_conflict(record: IdempotencyKey, req_hash: str) -> JSONResponse:
    if record.request_hash != req_hash:
        raise AppError(
            409,
            "IDEMPOTENCY_KEY_CONFLICT",
            "This Idempotency-Key was already used with a different request payload.",
        )
    return JSONResponse(
        status_code=record.status_code,
        content=record.response_body,
        headers={"X-Idempotency-Replay": "true"},
    )


@router.post("", response_model=OrderOut, status_code=status.HTTP_201_CREATED)
async def create_order(
    body: CreateOrderRequest,
    idempotency_key: str = Header(
        ...,
        alias="Idempotency-Key",
        min_length=1,
        max_length=255,
        description="Unique key per order attempt to prevent duplicate orders on retry.",
    ),
    user: AuthUser = Depends(require_roles(UserRole.CUSTOMER.value, UserRole.ADMIN.value)),
    db: AsyncSession = Depends(get_db),
):
    idem_key = idempotency_key.strip()
    if not idem_key:
        raise AppError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key cannot be blank.")

    user_uuid = uuid.UUID(user.user_id)
    req_hash = _hash_request(body)

    existing = await _get_idem_record(db, user_uuid, idem_key)
    if existing is not None:
        return _replay_or_conflict(existing, req_hash)

    rest_res = await db.execute(
        select(Restaurant.id).where(Restaurant.id == body.restaurant_id)
    )
    if rest_res.scalar_one_or_none() is None:
        raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found.")

    items_json, server_total = compute_items_and_total(body.items)

    order = Order(
        id=uuid.uuid4(),
        customer_id=user_uuid,
        restaurant_id=body.restaurant_id,
        status=OrderStatus.PLACED,
        payment_status=PaymentStatus.PENDING,
        items=items_json,
        total=server_total,
        drop_lat=body.drop_lat,
        drop_lng=body.drop_lng,
    )

    try:
        db.add(order)
        await db.flush()
        await db.refresh(order)

        response_payload = serialize_order(order).model_dump(mode="json")

        db.add(
            OrderEvent(
                id=uuid.uuid4(),
                order_id=order.id,
                event_type="ORDER_PLACED",
                actor_id=user.actor_id,
                actor_role=user.role,
                payload={"total": str(server_total), "item_count": len(items_json)},
            )
        )
        db.add(
            IdempotencyKey(
                user_id=user_uuid,
                key=idem_key,
                request_hash=req_hash,
                status_code=status.HTTP_201_CREATED,
                response_body=response_payload,
            )
        )
        await db.commit()
    except IntegrityError:
        await db.rollback()
        recheck = await _get_idem_record(db, user_uuid, idem_key)
        if recheck is not None:
            return _replay_or_conflict(recheck, req_hash)
        raise

    return JSONResponse(status_code=status.HTTP_201_CREATED, content=response_payload)


@router.get("/{order_id}", response_model=OrderOut)
async def get_order(
    order_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")

    assert_can_access_order(order, user)
    eta_seconds = await compute_eta_for_order(db, get_redis(), order)
    return serialize_order(order, eta_seconds=eta_seconds)


@router.post("/{order_id}/status", response_model=OrderOut)
async def update_order_status(
    order_id: uuid.UUID,
    body: UpdateOrderStatusRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    order, became_ready = await apply_status_transition(
        db=db,
        order_id=order_id,
        target_status=body.status,
        user=user,
    )
    if became_ready:
        
        try:
            await enqueue_dispatch(order.id, attempt=0)
        except Exception:
            logger.exception("Failed to enqueue dispatch for READY order %s", order.id)
            raise AppError(
                503,
                "DISPATCH_QUEUE_UNAVAILABLE",
                "Order is READY, but dispatch queue could not be reached. Please retry.",
            )

    if order.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED) and order.rider_id:
        try:
            await get_redis().srem(
                rider_active_orders_key(str(order.rider_id)), str(order.id)
            )
        except Exception:
            logger.warning("Redis active_orders cleanup failed for %s", order.id)

    
    redis = get_redis()
    await publish_status_change(db, redis, order, event_name="status")
    eta_seconds = await compute_eta_for_order(db, redis, order)
    return serialize_order(order, eta_seconds=eta_seconds)