import hashlib
import hmac
import json
import time
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.models.entities import (
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    ProcessedWebhookEvent,
)
from app.schemas.orders import PaymentWebhookEvent, quantize_money
from app.core.redis_client import get_redis
from app.services.tracking_service import publish_status_change

router = APIRouter(prefix="/api/payments", tags=["Payments"])


def _verify_signature(
    header_value: str | None,
    raw_body: bytes,
    secret: str,
    tolerance_seconds: int,
) -> None:
    if not header_value:
        raise AppError(401, "INVALID_SIGNATURE", "Missing X-Signature header.")

    ts_raw: str | None = None
    v1_sigs: list[str] = []

    for part in header_value.split(","):
        if "=" not in part:
            continue
        k, v = part.split("=", 1)
        key = k.strip()
        val = v.strip()
        if key == "t":
            ts_raw = val
        elif key == "v1" and val:
            v1_sigs.append(val.lower())

    if not ts_raw or not v1_sigs:
        raise AppError(401, "INVALID_SIGNATURE", "Malformed X-Signature header.")

    try:
        ts_int = int(ts_raw)
    except ValueError:
        raise AppError(401, "INVALID_SIGNATURE", "Invalid signature timestamp.")

    if abs(int(time.time()) - ts_int) > tolerance_seconds:
        raise AppError(401, "SIGNATURE_EXPIRED", "Webhook signature timestamp is too old or too far in the future.")

    
    signed_payload = f"{ts_raw}.".encode("utf-8") + raw_body
    expected_hex = hmac.new(
        secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not any(hmac.compare_digest(expected_hex, sig) for sig in v1_sigs):
        raise AppError(401, "INVALID_SIGNATURE", "Webhook signature verification failed.")


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    settings = get_settings()
    raw_body = await request.body()

    _verify_signature(
        header_value=request.headers.get("X-Signature"),
        raw_body=raw_body,
        secret=settings.payment_webhook_secret,
        tolerance_seconds=settings.webhook_tolerance_seconds,
    )

    try:
        payload_dict = json.loads(raw_body.decode("utf-8"))
        event = PaymentWebhookEvent.model_validate(payload_dict)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        raise AppError(
            400,
            "INVALID_WEBHOOK_PAYLOAD",
            "Webhook JSON payload is invalid.",
            details=str(exc) if isinstance(exc, ValidationError) else None,
        )


    existing = await db.execute(
        select(ProcessedWebhookEvent.event_id).where(
            ProcessedWebhookEvent.event_id == event.id
        )
    )
    if existing.scalar_one_or_none() is not None:
        return {"received": True, "duplicate": True, "event_id": event.id}

  
    order_res = await db.execute(
        select(Order).where(Order.id == event.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order referenced by webhook not found.")

  
    expected_total = quantize_money(order.total)
    received_amount = quantize_money(event.data.amount)
    if received_amount != expected_total:
        raise AppError(
            400,
            "AMOUNT_MISMATCH",
            f"Webhook amount {received_amount} does not match order total {expected_total}.",
        )

    now = datetime.now(timezone.utc)
    try:
        db.add(
            ProcessedWebhookEvent(
                event_id=event.id,
                event_type=event.type,
                order_id=order.id,
                payload=payload_dict,
            )
        )
        await db.flush()

        if event.type == "payment.succeeded":
            if order.payment_status != PaymentStatus.SUCCEEDED:
                order.payment_status = PaymentStatus.SUCCEEDED
                if order.status == OrderStatus.PLACED:
                    order.status = OrderStatus.ACCEPTED
                    order.accepted_at = now
                    db.add(
                        OrderEvent(
                            id=uuid.uuid4(),
                            order_id=order.id,
                            event_type="PAYMENT_SUCCEEDED",
                            actor_id=event.id,
                            actor_role="payment_provider",
                            payload={
                                "amount": str(received_amount),
                                "transition": "PLACED->ACCEPTED",
                            },
                        )
                    )
                elif order.status == OrderStatus.CANCELLED:
                   
                    db.add(
                        OrderEvent(
                            id=uuid.uuid4(),
                            order_id=order.id,
                            event_type="PAYMENT_RECEIVED_AFTER_CANCEL",
                            actor_id=event.id,
                            actor_role="payment_provider",
                            payload={"amount": str(received_amount)},
                        )
                    )
        elif event.type == "payment.failed":
            if order.payment_status != PaymentStatus.SUCCEEDED:
                order.payment_status = PaymentStatus.FAILED
                db.add(
                    OrderEvent(
                        id=uuid.uuid4(),
                        order_id=order.id,
                        event_type="PAYMENT_FAILED",
                        actor_id=event.id,
                        actor_role="payment_provider",
                        payload={"amount": str(received_amount)},
                    )
                )
        else:
            await db.commit()
            if event.type == "payment.succeeded" and order.status == OrderStatus.ACCEPTED:
                await publish_status_change(db, get_redis(), order, event_name="status")
            return {"received": True, "ignored": True, "event_id": event.id, "type": event.type}

        await db.commit()
    except IntegrityError:
        await db.rollback()
        return {"received": True, "duplicate": True, "event_id": event.id}

    return {
        "received": True,
        "duplicate": False,
        "event_id": event.id,
        "order_id": str(order.id),
        "order_status": order.status.value,
        "payment_status": order.payment_status.value,
    }