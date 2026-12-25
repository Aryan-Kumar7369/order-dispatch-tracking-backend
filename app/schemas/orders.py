import uuid
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.entities import OrderStatus, PaymentStatus

TWO_DP = Decimal("0.01")


def quantize_money(raw: Decimal | int | float | str) -> Decimal:
    """Safely convert any numeric/string input into a 2-decimal-place Decimal."""
    if isinstance(raw, bool):
        raise ValueError("Amount cannot be a boolean.")
    try:
        value = Decimal(str(raw))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("Amount must be a valid decimal number.") from exc
    if not value.is_finite():
        raise ValueError("Amount must be finite.")
    return value.quantize(TWO_DP, rounding=ROUND_HALF_UP)


class OrderItem(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    quantity: int = Field(ge=1, le=50)
    unit_price: Decimal = Field(ge=0, le=100000)

    @field_validator("unit_price", mode="before")
    @classmethod
    def _normalize_price(cls, v: Any) -> Decimal:
        return quantize_money(v)


class CreateOrderRequest(BaseModel):
    restaurant_id: uuid.UUID
    items: list[OrderItem] = Field(min_length=1, max_length=100)
    drop_lat: float = Field(ge=-90, le=90)
    drop_lng: float = Field(ge=-180, le=180)


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatus


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: OrderStatus
    payment_status: PaymentStatus
    items: list[dict[str, Any]]
    total: float
    drop_lat: float
    drop_lng: float
    delay_reason: str | None = None

    placed_at: datetime
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None

    delay_reason: str | None = None
    eta_seconds: int | None = None


class PaymentWebhookData(BaseModel):
    order_id: uuid.UUID
    amount: Decimal

    @field_validator("amount", mode="before")
    @classmethod
    def _normalize_amount(cls, v: Any) -> Decimal:
        amount = quantize_money(v)
        if amount < 0:
            raise ValueError("Amount cannot be negative.")
        return amount


class PaymentWebhookEvent(BaseModel):
    id: str = Field(min_length=1, max_length=255)
    type: str = Field(min_length=1, max_length=128)
    data: PaymentWebhookData