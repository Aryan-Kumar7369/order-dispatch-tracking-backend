import enum
import uuid
from typing import Any

from pydantic import BaseModel, Field


class DelayReason(str, enum.Enum):
    ON_TIME = "ON_TIME"
    PAYMENT_PENDING = "PAYMENT_PENDING"
    RESTAURANT_PREP_DELAY = "RESTAURANT_PREP_DELAY"
    DISPATCH_NO_RIDER_AVAILABLE = "DISPATCH_NO_RIDER_AVAILABLE"
    DISPATCH_OFFER_TIMEOUTS = "DISPATCH_OFFER_TIMEOUTS"
    RIDER_OFFLINE_OR_STALLED = "RIDER_OFFLINE_OR_STALLED"
    TRAFFIC_OR_TRANSIT_DELAY = "TRAFFIC_OR_TRANSIT_DELAY"


class SupportAskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    order_id: uuid.UUID | None = None


class ToolCallTrace(BaseModel):
    tool: str
    arguments: dict[str, Any]


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str | None = None
    status: str | None = None
    eta_seconds: int | None = None
    delay_reason: DelayReason | None = None
    is_delayed: bool = False
    tool_calls: list[ToolCallTrace] = Field(default_factory=list)
    evidence: dict[str, Any] = Field(default_factory=dict)
    mode: str
    grounded: bool = True


class OpsDelayItem(BaseModel):
    order_id: str
    status: str
    delay_reason: DelayReason
    is_delayed: bool
    summary: str
    evidence: dict[str, Any] = Field(default_factory=dict)


class OpsDelaySummaryResponse(BaseModel):
    total_checked: int
    delayed_count: int
    counts_by_reason: dict[str, int]
    orders: list[OpsDelayItem]