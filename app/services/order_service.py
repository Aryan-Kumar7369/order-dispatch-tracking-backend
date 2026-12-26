import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import AuthUser
from app.models.entities import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Rider,
    UserRole,
)
from app.schemas.orders import OrderItem, OrderOut, quantize_money


ALLOWED_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED, OrderStatus.CANCELLED},
    OrderStatus.ACCEPTED: {OrderStatus.READY, OrderStatus.CANCELLED},
    OrderStatus.READY: {OrderStatus.PICKED_UP, OrderStatus.CANCELLED},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED, OrderStatus.CANCELLED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}


TRANSITION_ROLES: dict[tuple[OrderStatus, OrderStatus], set[str]] = {
    (OrderStatus.PLACED, OrderStatus.ACCEPTED): {
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.ACCEPTED, OrderStatus.READY): {
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.READY, OrderStatus.PICKED_UP): {
        UserRole.RIDER.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.PICKED_UP, OrderStatus.DELIVERED): {
        UserRole.RIDER.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.PLACED, OrderStatus.CANCELLED): {
        UserRole.CUSTOMER.value,
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.ACCEPTED, OrderStatus.CANCELLED): {
        UserRole.CUSTOMER.value,
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.READY, OrderStatus.CANCELLED): {
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
    (OrderStatus.PICKED_UP, OrderStatus.CANCELLED): {
        UserRole.ADMIN.value,
    },
}

TARGET_STATUS_ALLOWED_ROLES: dict[OrderStatus, set[str]] = {
    OrderStatus.ACCEPTED: {UserRole.RESTAURANT.value, UserRole.ADMIN.value},
    OrderStatus.READY: {UserRole.RESTAURANT.value, UserRole.ADMIN.value},
    OrderStatus.PICKED_UP: {UserRole.RIDER.value, UserRole.ADMIN.value},
    OrderStatus.DELIVERED: {UserRole.RIDER.value, UserRole.ADMIN.value},
    OrderStatus.CANCELLED: {
        UserRole.CUSTOMER.value,
        UserRole.RESTAURANT.value,
        UserRole.ADMIN.value,
    },
}


def compute_items_and_total(items: list[OrderItem]) -> tuple[list[dict[str, Any]], Decimal]:
    
    serialized_items: list[dict[str, Any]] = []
    total = Decimal("0.00")

    for item in items:
        price = quantize_money(item.unit_price)
        line_total = quantize_money(price * item.quantity)
        total += line_total
        serialized_items.append(
            {
                "name": item.name,
                "quantity": item.quantity,
                "unit_price": str(price),
            }
        )

    return serialized_items, quantize_money(total)


def serialize_order(order: Order, eta_seconds: int | None = None) -> OrderOut:
    return OrderOut(
        id=str(order.id),
        customer_id=str(order.customer_id),
        restaurant_id=str(order.restaurant_id),
        rider_id=str(order.rider_id) if order.rider_id else None,
        status=order.status,
        payment_status=order.payment_status,
        items=order.items or [],
        total=float(quantize_money(order.total)),
        drop_lat=order.drop_lat,
        drop_lng=order.drop_lng,
        delay_reason=order.delay_reason,
        placed_at=order.placed_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        assigned_at=order.assigned_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
        eta_seconds=eta_seconds,
    )


def assert_can_access_order(order: Order, user: AuthUser) -> None:
    
    if user.role == UserRole.ADMIN.value:
        return
    if user.role == UserRole.CUSTOMER.value and str(order.customer_id) == user.user_id:
        return
    if user.role == UserRole.RESTAURANT.value and str(order.restaurant_id) == user.actor_id:
        return
    if (
        user.role == UserRole.RIDER.value
        and order.rider_id is not None
        and str(order.rider_id) == user.actor_id
    ):
        return
    raise AppError(403, "FORBIDDEN", "You do not have access to this order.")


async def _release_rider_slot(db: AsyncSession, rider_id: uuid.UUID) -> None:
    
    res = await db.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    rider = res.scalar_one_or_none()
    if rider is not None and rider.active_orders_count > 0:
        rider.active_orders_count -= 1


async def apply_status_transition(
    db: AsyncSession,
    order_id: uuid.UUID,
    target_status: OrderStatus,
    user: AuthUser,
) -> tuple[Order, bool]:
    
    res = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found.")

    
    assert_can_access_order(order, user)

    
    if (
        target_status == OrderStatus.ACCEPTED
        and order.status == OrderStatus.ACCEPTED
        and order.payment_status == PaymentStatus.SUCCEEDED
        and user.role in (UserRole.RESTAURANT.value, UserRole.ADMIN.value)
    ):
        return order, False

    allowed_roles = TARGET_STATUS_ALLOWED_ROLES.get(target_status, {UserRole.ADMIN.value})
    if user.role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{user.role}' is not allowed to set order status to '{target_status.value}'.",
        )

    
    if target_status not in ALLOWED_TRANSITIONS[order.status]:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from '{order.status.value}' to '{target_status.value}'.",
        )


    allowed_roles = TRANSITION_ROLES[(order.status, target_status)]
    if user.role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{user.role}' cannot move an order from '{order.status.value}' to '{target_status.value}'.",
        )

    
    if (
        target_status == OrderStatus.ACCEPTED
        and order.payment_status != PaymentStatus.SUCCEEDED
    ):
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted before payment succeeds.",
        )

    if target_status == OrderStatus.PICKED_UP and order.rider_id is None:
        raise AppError(
            409,
            "NO_RIDER_ASSIGNED",
            "Order cannot be picked up before a rider is assigned.",
        )

    previous_status = order.status
    now = datetime.now(timezone.utc)
    order.status = target_status
    became_ready = False

    if target_status == OrderStatus.ACCEPTED:
        order.accepted_at = now
    elif target_status == OrderStatus.READY:
        order.ready_at = now
        became_ready = True
    elif target_status == OrderStatus.PICKED_UP:
        order.picked_up_at = now
    elif target_status == OrderStatus.DELIVERED:
        order.delivered_at = now
        if order.rider_id is not None:
            await _release_rider_slot(db, order.rider_id)
            
    elif target_status == OrderStatus.CANCELLED:
        order.cancelled_at = now
        
        offer_res = await db.execute(
            select(DispatchOffer)
            .where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING,
            )
            .with_for_update()
        )
        for offer in offer_res.scalars().all():
            offer.status = OfferStatus.CANCELLED
            offer.responded_at = now

        if order.rider_id is not None:
            await _release_rider_slot(db, order.rider_id)
            

    db.add(
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order.id,
            event_type="STATUS_CHANGED",
            actor_id=user.actor_id,
            actor_role=user.role,
            payload={"from": previous_status.value, "to": target_status.value},
        )
    )

    await db.commit()
    return order, became_ready