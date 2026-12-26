# Architecture — Tomato Hyperlocal Delivery Backend

Tomato is a **modular monolith** built with FastAPI for a single-city food delivery platform handling **50,000 orders/day** (~0.6 orders/sec average, 3–25 orders/sec dinner peaks, and 200–400 rider location pings/sec).

This document explains *why* the system is structured the way it is, how data flows through each subsystem, and which guarantees hold under concurrency and failure.

---

## 1. High-Level System Overview

All services run in the same region to keep cross-service round trips single-digit milliseconds.

```mermaid
flowchart LR
    subgraph Clients
        CUST[Customer]
        REST[Restaurant]
        RIDER[Rider]
        OPS[Ops / Admin]
    end

    subgraph Compute["Vercel Serverless (FastAPI)"]
        API[REST API & Auth]
        SSE[SSE Tracking Route]
        INT[Internal Dispatch Callbacks]
        AI[AI Support Service]
    end

    subgraph Data["Data & Messaging"]
        PG[(Neon PostgreSQL\nSource of Truth)]
        RD[(Upstash Redis\nGEO, TTL, Pub/Sub)]
        Q[Upstash QStash\nor Redis Queue]
    end

    LLM[Groq LLM API\nopenai/gpt-oss-120b]

    CUST & REST & RIDER & OPS --> API
    CUST --> SSE
    API --> PG
    API --> RD
    API -->|Enqueue READY job| Q
    Q -->|Signed HTTP POST\n+ 30s delay| INT
    INT --> PG
    INT --> RD
    RD -->|Pub/Sub push| SSE
    AI -->|Caller-scoped\nread-only tools| PG
    AI -->|Live telemetry| RD
    AI <-->|Tool calling| LLM
```

### Why a Modular Monolith?
- At **~25 peak orders/sec**, network hops, distributed transactions, and microservice ops overhead create more failure modes than value.
- Isolating **domain services** (`order_service`, `dispatch_service`, `tracking_service`, `eta_service`, `support_service`) keeps boundaries clean so any hot module (e.g., dispatch or SSE) can be extracted later without rewriting contracts.

---

## 2. Responsibility Split: PostgreSQL vs. Redis vs. QStash

| Store | What Lives Here | Why |
|---|---|---|
| **PostgreSQL (Neon)** | `users`, `restaurants`, `riders`, `orders`, `order_events`, `dispatch_offers`, `idempotency_keys`, `processed_webhook_events` | ACID transactions, `SELECT ... FOR UPDATE` row locks, partial unique indexes, `CHECK` constraints, and exact `Decimal` money math. |
| **Redis (Upstash)** | `riders:geo` (`GEOADD`), `rider:online:{id}` (60s TTL heartbeat), `rider:meta:{id}` (latest coords hash), `rider:active_orders:{id}` (set), `order:track_meta:{id}` (cached coords/status), `track:order:{id}` (Pub/Sub channel), `dispatch:queue` (local mode) | Sub-millisecond writes for 200–400 location pings/sec, native geospatial proximity lookups, TTL-based silent-rider detection, and fire-and-forget live push fan-out. |
| **QStash (Upstash)** | Immediate dispatch jobs (`/api/internal/dispatch/run`) and 30s delayed offer-expiry callbacks (`/api/internal/dispatch/expire`) | Replaces a persistent background worker process on Vercel serverless while preserving retry semantics and cryptographic webhook verification (`Upstash-Signature`). |

> **Connection Pooling Note:** On Vercel (`DB_USE_NULL_POOL=true`), SQLAlchemy uses `NullPool` alongside Neon's pooled (`-pooler`) PgBouncer endpoint so serverless invocations never exhaust connection slots.

---

## 3. Core Flows

### 3.1 Order Lifecycle & Payment Gate

```mermaid
stateDiagram-v2
    [*] --> PLACED: POST /api/orders\n(Idempotency-Key)
    PLACED --> ACCEPTED: payment.succeeded webhook\n(or restaurant after payment)
    ACCEPTED --> READY: restaurant / admin\n(enqueues dispatch)
    READY --> PICKED_UP: assigned rider / admin
    PICKED_UP --> DELIVERED: assigned rider / admin\n(frees rider slot)

    PLACED --> CANCELLED: customer / restaurant / admin
    ACCEPTED --> CANCELLED: customer / restaurant / admin
    READY --> CANCELLED: restaurant / admin\n(cancels offers, frees slot)
    PICKED_UP --> CANCELLED: admin only\n(frees slot)
```

- **Authorization before state checks:** Every status mutation runs in strict order: `404` missing → `403` ownership (`assert_can_access_order`) → `403` role allowed for target status → `409` legal state transition → `409 PAYMENT_REQUIRED`.
- **Idempotent order creation:** Composite PK `(user_id, key)` in `idempotency_keys` plus canonical SHA-256 request body hash. Concurrent duplicates catch `IntegrityError` and replay the winning `201` response with `X-Idempotency-Replay: true`.
- **Webhook safety:** `POST /api/payments/webhook` verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>` against exact raw bytes using `hmac.compare_digest` with a ±300s replay window, checks quantized `Decimal` amount equality, and records `event_id` in `processed_webhook_events` inside the **same DB transaction** as the order transition.

---

### 3.2 Dual-Mode Async Dispatch & Concurrency Locks

Dispatch **never** executes inside `POST /api/orders/{id}/status`.

1. Restaurant marks order `READY` → Postgres commits → `dispatch_publisher.py` enqueues a job:
   - **`DISPATCH_MODE=qstash` (Production/Vercel):** Publishes signed HTTP callbacks to `/api/internal/dispatch/run` and (after creating an offer) schedules `/api/internal/dispatch/expire` with a 30-second delay.
   - **`DISPATCH_MODE=redis` (Local/Container):** Pushes JSON jobs to `dispatch:queue` for a pull-based worker executing the exact same `dispatch_service.py` functions.
2. **Candidate Selection & Silent Rider Eviction:**
   - Queries `GEOSEARCH` on `riders:geo` in expanding radii around the restaurant.
   - Performs a batched `MGET` on `rider:online:{id}` (60s TTL). Because Redis `GEO` sets do not support per-member TTLs, any candidate missing its heartbeat key is skipped immediately and evicted from `riders:geo`.
3. **Defense-in-Depth Concurrency:**
   - **Global lock order** across every mutating transaction:
     `orders` → `dispatch_offers` → `riders` (`SELECT ... FOR UPDATE`)
     This strict hierarchy prevents circular deadlocks when accept, expiry, and cancellation race simultaneously.
   - **Database guardrails** that hold even if application logic is bypassed:
     - `uniq_pending_offer_per_order`: partial unique index on `dispatch_offers (order_id) WHERE status = 'PENDING'`.
     - `uniq_accepted_offer_per_order`: partial unique index on `dispatch_offers (order_id) WHERE status = 'ACCEPTED'`.
     - `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)` on `riders`.
4. **Dynamic Expiry Filtering:**
   - `GET /api/riders/{id}/offers` filters `status = 'PENDING' AND expires_at > NOW()` on read, so expired offers disappear immediately even if the 30s sweeper callback is slightly delayed.

---

### 3.3 Real-Time SSE Tracking & Zero-DB Hot Path

`GET /api/orders/{id}/track` delivers live order status, rider coordinates, and dynamic Haversine ETAs over **Server-Sent Events** without pinning PostgreSQL connections:

1. **Auth first:** Short-lived DB session validates JWT and `assert_can_access_order()`, then **closes immediately**.
2. **Subscribe before snapshot:** Subscribes to Redis Pub/Sub channel `track:order:{order_id}` *before* reading the initial authoritative snapshot from PostgreSQL, guaranteeing zero missed events during connection setup.
3. **Zero-DB 5s ping fan-out:** On every `POST /api/riders/{id}/location`, `tracking_service.py` reads `rider:active_orders:{id}` and `order:track_meta:{id}` strictly from Redis, computes the updated Haversine ETA, and publishes a `location` frame to Pub/Sub.
4. **Proxy & serverless safety:**
   - `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform` flush frames immediately.
   - `: keepalive` comments every `15s` prevent idle proxy disconnects.
   - Sends `retry: 3000` on connect and emits a graceful `event: reconnect` at `240s` (safely under Vercel Hobby's `300s` default cap).

#### Haversine ETA Model
Road distance is approximated as `haversine_km(lat1, lng1, lat2, lng2) × 1.3` at `22 km/h` average urban speed:
- `PICKED_UP`: `travel(rider → customer)`
- `READY` (rider assigned): `travel(rider → restaurant) + 120s pickup buffer + travel(restaurant → customer)`
- `ACCEPTED`: remaining prep estimate + `120s` pickup buffer + `travel(restaurant → customer)`
- `DELIVERED`: `0s`

---

### 3.4 Grounded AI Support & Delay Classification (M7)

`POST /api/support/ask` pairs an OpenAI-compatible tool-calling LLM (**Groq `openai/gpt-oss-120b`**, `temperature=0.0`) with deterministic fallback:

- **4 caller-scoped read-only tools:**
  1. `get_order_snapshot` — live status, payment status, ETA, and timestamps
  2. `get_order_events` — chronological audit trail and offer status counts
  3. `get_rider_live_status` — heartbeat health, ping age, coordinates, and load
  4. `classify_delay_reason` — deterministic SLA classifier
- **Security model:** Authorization is enforced inside Python via `assert_can_access_order(order, user)` using the verified JWT `AuthUser` — **never** delegated to the LLM prompt. Prompt-injection attempts targeting another customer's order ID return `403 FORBIDDEN`.
- **Anti-hallucination guarantees:** Responses are rejected if the LLM skipped tool calls, structured fields (`status`, `eta_seconds`, `delay_reason`, `is_delayed`, `tool_calls`, `evidence`) always come directly from tool outputs, and the deterministic fallback engine guarantees `200 OK` availability even during LLM timeouts or rate limits.
- **Delay taxonomy (`orders.delay_reason`):** `ON_TIME`, `PAYMENT_PENDING`, `RESTAURANT_PREP_DELAY`, `DISPATCH_NO_RIDER_AVAILABLE`, `DISPATCH_OFFER_TIMEOUTS`, `RIDER_OFFLINE_OR_STALLED`, `TRAFFIC_OR_TRANSIT_DELAY`.

---

## 4. Repository Layout

```text
app/
├── api/
│   ├── auth.py               # Register / login (Argon2 + HS256 JWT)
│   ├── eval_hooks.py         # POST /api/eval/actors (gated by ENABLE_EVAL_HOOKS)
│   ├── internal_dispatch.py  # QStash callback targets (/run, /expire)
│   ├── orders.py             # Order creation, retrieval, state transitions
│   ├── payments.py           # HMAC-verified payment webhook
│   ├── riders.py             # Location pings, offer list, atomic accept
│   ├── support.py            # M7 AI support & ops delay summary endpoints
│   └── tracking.py           # SSE live tracking endpoint
├── core/
│   ├── config.py             # Pydantic settings & SLA/ETA thresholds
│   ├── database.py           # Async SQLAlchemy engine (NullPool option)
│   ├── errors.py             # Uniform JSON error envelope & handlers
│   ├── redis_client.py       # Shared pool + dedicated Pub/Sub client + key helpers
│   └── security.py           # JWT signing/verification & role dependencies
├── models/
│   └── entities.py           # SQLAlchemy ORM models, enums, indexes, CHECK constraints
├── schemas/                  # Pydantic request/response contracts
├── services/
│   ├── dispatch_publisher.py # QStash HTTP publisher + Redis queue publisher
│   ├── dispatch_service.py   # Geospatial search, offer creation, expiry, atomic accept
│   ├── eta_service.py        # Pure-math Haversine ETA calculator
│   ├── order_service.py      # State machine, RBAC, serialization
│   ├── support_service.py    # Bounded LLM tool loop + deterministic fallback
│   ├── support_tools.py      # Read-only caller-scoped tools + delay classifier
│   └── tracking_service.py   # Redis metadata cache, snapshots, Pub/Sub fan-out
└── main.py                   # FastAPI app factory, middleware, router registration
tests/
├── conftest.py               # Real Postgres + Redis pytest fixtures
├── test_dispatch_races.py    # G1 concurrent accept/dispatch/capacity/expiry/constraint tests
└── test_support.py           # M7 grounding, IDOR/prompt-injection, delay classifier tests
scripts/
├── simulate_load.py          # G2 200-order / 100-moving-rider async load simulator
└── test_submission.py      # End-to-end live deployment contract verifier
```

