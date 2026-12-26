import json
import logging
import re
import uuid
from typing import Any

import httpx
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import AuthUser
from app.models.entities import Order, OrderStatus, UserRole
from app.schemas.support import DelayReason, SupportAskResponse, ToolCallTrace
from app.services.support_tools import (
    TOOL_DEFINITIONS,
    TOOL_HANDLERS,
    tool_classify_delay_reason,
    tool_get_order_events,
    tool_get_order_snapshot,
    tool_get_rider_live_status,
)

logger = logging.getLogger("tomato.support")

UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)

SYSTEM_PROMPT = (
    "You are Tomato's delivery support assistant. "
    "You MUST call tools to inspect real order data before answering. "
    "Never invent, guess, or alter an order status, ETA, timestamp, rider location, or delay reason. "
    "Keep answers concise (2-4 sentences) and cite the exact status, ETA (in minutes if present), "
    "and classified delay_reason when explaining delays."
)


async def _resolve_target_order_id(
    db: AsyncSession,
    user: AuthUser,
    explicit_order_id: uuid.UUID | None,
    question: str,
) -> uuid.UUID | None:
    if explicit_order_id is not None:
        return explicit_order_id

    # If the user pasted a UUID inside the question, resolve it (ownership is checked inside every tool!)
    if match := UUID_RE.search(question):
        return uuid.UUID(match.group(0))

    # Otherwise pick the caller's most recent active order (or latest order overall)
    stmt = select(Order.id)
    if user.role == UserRole.CUSTOMER.value:
        stmt = stmt.where(Order.customer_id == uuid.UUID(user.user_id))
    elif user.role == UserRole.RESTAURANT.value:
        stmt = stmt.where(Order.restaurant_id == uuid.UUID(user.actor_id))
    elif user.role == UserRole.RIDER.value:
        stmt = stmt.where(Order.rider_id == uuid.UUID(user.actor_id))
    # admin sees latest across system

    active_stmt = (
        stmt.where(Order.status.notin_([OrderStatus.DELIVERED, OrderStatus.CANCELLED]))
        .order_by(desc(Order.placed_at))
        .limit(1)
    )
    active_id = (await db.execute(active_stmt)).scalar_one_or_none()
    if active_id is not None:
        return active_id

    return (await db.execute(stmt.order_by(desc(Order.placed_at)).limit(1))).scalar_one_or_none()


def _format_eta(eta_seconds: int | None) -> str:
    if eta_seconds is None:
        return "not available"
    if eta_seconds <= 0:
        return "0 minutes (arrived)"
    mins = max(1, round(eta_seconds / 60))
    return f"~{mins} minute{'s' if mins != 1 else ''}"


def _build_deterministic_answer(
    snapshot: dict[str, Any],
    delay: dict[str, Any],
    rider_info: dict[str, Any] | None,
    events_info: dict[str, Any],
) -> str:
    status = snapshot["status"]
    eta_text = _format_eta(snapshot.get("eta_seconds"))
    short_id = snapshot["order_id"][:8]
    parts = [f"Order {short_id} is currently **{status}**."]

    if status not in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
        parts.append(f"Current ETA is {eta_text}.")

    if rider_info and rider_info.get("assigned"):
        online_txt = "online" if rider_info.get("is_online") else "offline"
        ping_age = rider_info.get("seconds_since_last_ping")
        ping_txt = f" (last ping {ping_age}s ago)" if ping_age is not None else ""
        parts.append(f"Your assigned rider is {online_txt}{ping_txt}.")

    offer_expired = events_info.get("offer_counts", {}).get("EXPIRED", 0)
    if offer_expired > 0 and status == OrderStatus.READY.value and not snapshot.get("rider_id"):
        parts.append(f"{offer_expired} dispatch offer(s) have timed out so far while matching a rider.")

    if delay.get("is_delayed"):
        parts.append(f"Delay classification: **{delay['delay_reason']}** — {delay['summary']}")
    else:
        parts.append(delay["summary"])

    return " ".join(parts)


async def _run_deterministic_pipeline(
    db: AsyncSession,
    redis,
    user: AuthUser,
    order_id: uuid.UUID,
) -> SupportAskResponse:
    trace: list[ToolCallTrace] = []
    args = {"order_id": str(order_id)}

    snapshot = await tool_get_order_snapshot(db, redis, user, order_id)
    trace.append(ToolCallTrace(tool="get_order_snapshot", arguments=args))

    events_info = await tool_get_order_events(db, redis, user, order_id)
    trace.append(ToolCallTrace(tool="get_order_events", arguments=args))

    rider_info: dict[str, Any] | None = None
    if snapshot.get("rider_id"):
        rider_info = await tool_get_rider_live_status(db, redis, user, order_id)
        trace.append(ToolCallTrace(tool="get_rider_live_status", arguments=args))

    delay = await tool_classify_delay_reason(db, redis, user, order_id)
    trace.append(ToolCallTrace(tool="classify_delay_reason", arguments=args))

    answer = _build_deterministic_answer(snapshot, delay, rider_info, events_info)
    return SupportAskResponse(
        answer=answer,
        order_id=snapshot["order_id"],
        status=snapshot["status"],
        eta_seconds=snapshot.get("eta_seconds"),
        delay_reason=DelayReason(delay["delay_reason"]),
        is_delayed=bool(delay["is_delayed"]),
        tool_calls=trace,
        evidence={
            "snapshot": snapshot,
            "delay": delay,
            "rider": rider_info,
            "offer_counts": events_info.get("offer_counts", {}),
        },
        mode="deterministic_fallback",
        grounded=True,
    )


async def _run_llm_tool_loop(
    db: AsyncSession,
    redis,
    user: AuthUser,
    order_id: uuid.UUID,
    question: str,
) -> SupportAskResponse | None:
    """
    Bounded OpenAI-compatible tool-calling loop (max 5 rounds).
    Returns None on provider failure so caller falls back cleanly to deterministic mode.
    """
    settings = get_settings()
    if not settings.llm_api_key or not settings.llm_model:
        return None

    endpoint = f"{settings.llm_api_base_url.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {settings.llm_api_key}",
        "Content-Type": "application/json",
    }
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {
            "role": "user",
            "content": f"Order ID: {order_id}\nCustomer question: {question}",
        },
    ]

    trace: list[ToolCallTrace] = []
    tool_outputs: dict[str, dict[str, Any]] = {}
    max_turns = 5

    try:
        async with httpx.AsyncClient(timeout=settings.llm_timeout_seconds) as client:
            final_text: str | None = None
            for turn in range(max_turns):
                is_last_turn = turn == max_turns - 1
                payload: dict[str, Any] = {
                    "model": settings.llm_model,
                    "messages": messages,
                    "tools": TOOL_DEFINITIONS,
                    "tool_choice": "none" if is_last_turn and trace else "auto",
                    "temperature": 0.0,
                }
                if is_last_turn and trace:
                    messages.append({
                        "role": "user",
                        "content": "Summarize your final answer concisely using only the tool results above. Do not call any more tools.",
                    })

                resp = await client.post(endpoint, headers=headers, json=payload)
                if resp.status_code >= 400:
                    logger.warning(
                        "LLM API returned HTTP %s on turn %s: %s",
                        resp.status_code,
                        turn + 1,
                        resp.text[:500],
                    )
                    return None

                data = resp.json()
                msg = data["choices"][0]["message"]
                tool_calls = msg.get("tool_calls") or []

                if not tool_calls:
                    final_text = (msg.get("content") or "").strip()
                    if not final_text:
                        logger.warning(
                            "LLM returned empty content on turn %s (finish_reason=%s)",
                            turn + 1,
                            data["choices"][0].get("finish_reason"),
                        )
                    break

                # Rebuild a clean OpenAI-compatible assistant message (drops Groq 'reasoning' / extra keys)
                clean_tool_calls = [
                    {
                        "id": tc["id"],
                        "type": "function",
                        "function": {
                            "name": tc["function"]["name"],
                            "arguments": tc["function"]["arguments"],
                        },
                    }
                    for tc in tool_calls
                ]
                messages.append({
                    "role": "assistant",
                    "content": msg.get("content") or "",
                    "tool_calls": clean_tool_calls,
                })

                for tc in clean_tool_calls:
                    fn_name = tc["function"]["name"]
                    raw_args = json.loads(tc["function"].get("arguments") or "{}")
                    # Always enforce ownership inside the handler using JWT user (never trust LLM args!)
                    target_oid = uuid.UUID(str(raw_args.get("order_id") or order_id))
                    handler = TOOL_HANDLERS.get(fn_name)
                    if handler is None:
                        result = {"error": f"Unknown tool: {fn_name}"}
                    else:
                        result = await handler(db, redis, user, target_oid)
                        tool_outputs[fn_name] = result
                    trace.append(ToolCallTrace(tool=fn_name, arguments={"order_id": str(target_oid)}))
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc["id"],
                        "name": fn_name,
                        "content": json.dumps(result),
                    })
    except AppError:
        # Never swallow 403/404 ownership or missing-order errors!
        raise
    except Exception:
        logger.warning("LLM tool loop failed; falling back to deterministic mode", exc_info=True)
        return None

    if not final_text or not trace:
        logger.warning(
            "LLM loop exited without usable grounded output (has_text=%s, tool_calls=%s)",
            bool(final_text),
            len(trace),
        )
        return None

    # Guarantee authoritative snapshot & delay classification accompany every response
    snapshot = tool_outputs.get("get_order_snapshot")
    if snapshot is None:
        snapshot = await tool_get_order_snapshot(db, redis, user, order_id)
        trace.append(ToolCallTrace(tool="get_order_snapshot", arguments={"order_id": str(order_id)}))

    delay = tool_outputs.get("classify_delay_reason")
    if delay is None:
        delay = await tool_classify_delay_reason(db, redis, user, order_id)
        trace.append(ToolCallTrace(tool="classify_delay_reason", arguments={"order_id": str(order_id)}))

    return SupportAskResponse(
        answer=final_text,
        order_id=snapshot["order_id"],
        status=snapshot["status"],
        eta_seconds=snapshot.get("eta_seconds"),
        delay_reason=DelayReason(delay["delay_reason"]),
        is_delayed=bool(delay["is_delayed"]),
        tool_calls=trace,
        evidence={
            "snapshot": snapshot,
            "delay": delay,
            "rider": tool_outputs.get("get_rider_live_status"),
        },
        mode="llm_tool_calling",
        grounded=True,
    )


async def answer_support_question(
    db: AsyncSession,
    redis,
    user: AuthUser,
    question: str,
    order_id: uuid.UUID | None = None,
) -> SupportAskResponse:
    target_order_id = await _resolve_target_order_id(db, user, order_id, question)
    if target_order_id is None:
        return SupportAskResponse(
            answer="I couldn't find any orders linked to your account yet, so I can't report an order status.",
            order_id=None,
            status=None,
            eta_seconds=None,
            delay_reason=None,
            is_delayed=False,
            tool_calls=[],
            evidence={},
            mode="deterministic_fallback",
            grounded=True,
        )

    llm_response = await _run_llm_tool_loop(db, redis, user, target_order_id, question)
    if llm_response is not None:
        return llm_response

    return await _run_deterministic_pipeline(db, redis, user, target_order_id)