import uuid
from collections import Counter

from fastapi import APIRouter, Depends, Query
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.errors import AppError
from app.core.redis_client import get_redis
from app.core.security import AuthUser, get_current_user, require_roles
from app.models.entities import Order, OrderStatus, Restaurant, UserRole
from app.schemas.support import (
    DelayReason,
    OpsDelayItem,
    OpsDelaySummaryResponse,
    SupportAskRequest,
    SupportAskResponse,
)
from app.services.order_service import assert_can_access_order
from app.services.support_service import answer_support_question
from app.services.support_tools import classify_order_delay

router = APIRouter(prefix="/api/support", tags=["AI Support & Ops"])


@router.post("/ask", response_model=SupportAskResponse)
async def ask_support(
    body: SupportAskRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Answer order status and delay questions strictly from live order data via tool calls."""
    return await answer_support_question(
        db=db,
        redis=get_redis(),
        user=user,
        question=body.question,
        order_id=body.order_id,
    )


@router.get("/ops/delays", response_model=OpsDelaySummaryResponse)
async def ops_delay_summary(
    include_delivered: bool = Query(default=False),
    limit: int = Query(default=50, ge=1, le=200),
    _admin: AuthUser = Depends(require_roles(UserRole.ADMIN.value)),
    db: AsyncSession = Depends(get_db),
):
    """Classify recent orders for ops visibility and persist orders.delay_reason."""
    stmt = (
        select(Order, Restaurant.lat, Restaurant.lng)
        .join(Restaurant, Order.restaurant_id == Restaurant.id)
        .order_by(desc(Order.placed_at))
        .limit(limit)
    )
    if not include_delivered:
        stmt = stmt.where(
            Order.status.notin_([OrderStatus.DELIVERED, OrderStatus.CANCELLED])
        )

    rows = (await db.execute(stmt)).all()
    redis = get_redis()
    counts: Counter[str] = Counter()
    items: list[OpsDelayItem] = []
    delayed_count = 0

    for order, rest_lat, rest_lng in rows:
        result = await classify_order_delay(
            db, redis, order, float(rest_lat), float(rest_lng), persist=True
        )
        counts[result["delay_reason"]] += 1
        if result["is_delayed"]:
            delayed_count += 1
        items.append(
            OpsDelayItem(
                order_id=result["order_id"],
                status=result["status"],
                delay_reason=DelayReason(result["delay_reason"]),
                is_delayed=result["is_delayed"],
                summary=result["summary"],
                evidence=result["evidence"],
            )
        )

    return OpsDelaySummaryResponse(
        total_checked=len(items),
        delayed_count=delayed_count,
        counts_by_reason=dict(counts),
        orders=items,
    )


@router.post("/ops/orders/{order_id}/classify", response_model=OpsDelayItem)
async def classify_single_order(
    order_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Classify delay reason for a specific order (authorized callers only)."""
    row = (
        await db.execute(
            select(Order, Restaurant.lat, Restaurant.lng)
            .join(Restaurant, Order.restaurant_id == Restaurant.id)
            .where(Order.id == order_id)
        )
    ).one_or_none()
    if row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")

    order, rest_lat, rest_lng = row[0], float(row[1]), float(row[2])
    assert_can_access_order(order, user)
    result = await classify_order_delay(
        db, get_redis(), order, rest_lat, rest_lng, persist=True
    )
    return OpsDelayItem(
        order_id=result["order_id"],
        status=result["status"],
        delay_reason=DelayReason(result["delay_reason"]),
        is_delayed=result["is_delayed"],
        summary=result["summary"],
        evidence=result["evidence"],
    )