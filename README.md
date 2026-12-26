# Tomato — Hyperlocal Delivery Dispatch & Live Tracking Backend

Production-oriented backend for a single-city food delivery platform handling **50,000 orders/day** (~0.6 orders/sec average, 3–25 orders/sec dinner peaks, 200–400 rider location pings/sec). Built with **FastAPI**, **PostgreSQL (Neon)**, **Redis + QStash (Upstash)**, and grounded **LLM tool calling (Groq)** with deterministic fallback.

- **Live API:** https://order-dispatch-tracking-backend.vercel.app
- **OpenAPI / Swagger Docs:** https://order-dispatch-tracking-backend.vercel.app/docs
- **Health Check:** https://order-dispatch-tracking-backend.vercel.app/health

---

## Architecture

One modular FastAPI monolith deployed on **Vercel** alongside **Neon PostgreSQL** and **Upstash Redis / QStash**. Dispatch **never** runs inside the HTTP request handler.

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> API[FastAPI API & SSE]
    API -->|Orders, Locks, Idempotency, Offers| PG[(PostgreSQL - Neon)]
    API -->|GEO, 60s TTL, Pub/Sub| RD[(Redis - Upstash)]
    API -->|Enqueue READY job| Q[Upstash QStash / Redis Queue]
    Q -->|Signed HTTP / 30s delay| W[Dispatch Service]
    W --> PG
    W --> RD
    RD -->|Live Push| SSE[GET /api/orders/:id/track]
    API -->|Read-only RBAC Tools| AI[Groq LLM + Fallback]
    AI --> PG
    AI --> RD
```

- **PostgreSQL** is the source of truth for orders, state transitions, payments, idempotency keys, dispatch offers, and rider capacity.
- **Redis** handles ephemeral high-frequency state: `GEOADD` rider locations, 60-second online heartbeats, active-order tracking metadata cache, offer expiry ZSET, and Pub/Sub fan-out.
- **Dual-Mode Async Dispatch** (`DISPATCH_MODE`):
  - `qstash` (production on Vercel serverless): publishes immediate dispatch jobs and 30-second delayed offer-expiry callbacks to cryptographically verified internal routes (`/api/internal/dispatch/*` checking `Upstash-Signature`).
  - `redis` (local/container mode): pushes jobs to `dispatch:queue` for a pull-based worker loop (reusing the exact same `dispatch_service.py` logic).

---

## API Contract & Eval Hooks

All `4xx`/`5xx` errors (including validation errors) return one consistent envelope:

```json
{
  "error": {
    "code": "PAYMENT_REQUIRED",
    "message": "Order cannot be accepted before payment succeeds.",
    "details": null,
    "request_id": "a1b2c3d4"
  }
}
```

### Core Endpoints

| Method | Path | Auth / Role | Purpose |
|---|---|---|---|
| `POST` | `/api/auth/register` | Public | Register `customer`, `restaurant`, `rider`, or `admin` (Argon2 + JWT) |
| `POST` | `/api/auth/login` | Public | Authenticate and issue signed HS256 JWT |
| `POST` | `/api/orders` | `customer`, `admin` | Create order (requires `Idempotency-Key` header; server-side `Decimal` total) |
| `GET` | `/api/orders/{order_id}` | Owner / `admin` | Returns order JSON (`id`, `status`, `total`, `eta_seconds`, `delay_reason`) |
| `POST` | `/api/orders/{order_id}/status` | Role-gated | Strict state transition; enqueues async dispatch on `READY` |
| `POST` | `/api/riders/{rider_id}/location` | `rider` (self), `admin` | 5s location ping → Redis `GEO` + 60s TTL + zero-DB SSE fan-out |
| `GET` | `/api/riders/{rider_id}/offers` | `rider` (self), `admin` | Pending unexpired offers: `{"offers": [{"offer_id", "order_id"}]}` |
| `POST` | `/api/riders/{rider_id}/offers/{offer_id}/accept` | `rider` (self), `admin` | Atomic offer acceptance with row locks & capacity check |
| `GET` | `/api/orders/{order_id}/track` | Owner / `admin` | Real-time SSE stream (`Authorization` header or `?token=`) |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Verifies raw-body HMAC-SHA256, idempotent processing, gates acceptance |
| `POST` | `/api/support/ask` | Authenticated | Grounded tool-calling AI assistant + ops delay classification |
| `GET` | `/api/support/ops/delays` | `admin` | Batch-classify active orders and persist `orders.delay_reason` |
| `POST` | `/api/eval/actors` | `ENABLE_EVAL_HOOKS` | Eval hook spawning riders, restaurants, and customers with JWTs |

### Eval Hook Contracts
- **`POST /api/eval/actors`** (returns `404` when `ENABLE_EVAL_HOOKS=false`):
  - Request: `{"riders": n, "restaurants": n, "customers": n, "near": {"lat", "lng"}, "rider_capacity": 2}`
  - Response: `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`
  - Spawned riders start with `is_online=False` and are **not** inserted into Redis `GEO` until they ping `POST /api/riders/{id}/location`, preventing phantom un-pinged riders from intercepting offers.
- **`POST /api/payments/webhook`**:
  - Expects `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` verified against the exact raw bytes using `hmac.compare_digest` with a ±300s replay tolerance window.
  - Configured via `PAYMENT_WEBHOOK_SECRET` (set to `whsec_aiopen_r2_test` in the eval deployment; never hardcoded).

---

## Key Engineering Guarantees

### 1. Order State Machine & Payment Gate
Legal forward flow: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`
- `PLACED → ACCEPTED` before payment returns `409 PAYMENT_REQUIRED`. A verified `payment.succeeded` webhook atomically marks payment succeeded and advances `PLACED → ACCEPTED`; a follow-up `POST /status` with `ACCEPTED` acts as an idempotent `200` no-op.
- Cancellation rules: `PLACED`/`ACCEPTED` (customer, restaurant, admin), `READY` (restaurant, admin — cancels pending offers and frees rider slot), `PICKED_UP` (admin only — frees rider slot). `DELIVERED` and `CANCELLED` are terminal.

### 2. Concurrency & Zero Double-Assignment (Defense in Depth)
- **Global Lock Order:** Every mutating transaction locks PostgreSQL rows in one strict hierarchy (`orders → dispatch_offers → riders`) via `SELECT ... FOR UPDATE`, eliminating circular deadlocks.
- **Database Guardrails:**
  - Partial unique index `uniq_pending_offer_per_order` on `dispatch_offers (order_id) WHERE status = 'PENDING'`.
  - Partial unique index `uniq_accepted_offer_per_order` on `dispatch_offers (order_id) WHERE status = 'ACCEPTED'`.
  - `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)` on `riders`.
- **Silent Rider Eviction:** Redis `GEO` sets lack per-member TTLs, so each ping refreshes `rider:online:{id}` (`SETEX 60s`). Dispatch performs one batched `MGET` across nearby candidates to skip and evict offline riders immediately.

### 3. Idempotency & Webhook Safety
- `POST /api/orders` stores `(user_id, key)` as a composite PK in `idempotency_keys` alongside a canonical SHA-256 request hash; concurrent duplicates catch `IntegrityError` and replay the winner's response with `X-Idempotency-Replay: true`.
- `POST /api/payments/webhook` records `event_id` in `processed_webhook_events` inside the **same DB transaction** as the order update, compares amounts in quantized `Decimal`, and ignores late `payment.failed` events after `payment.succeeded`.

### 4. Realtime SSE Tracking & ETA Formula
Subscribe to `GET /api/orders/{order_id}/track` with `Accept: text/event-stream`:
- Events emitted: `snapshot` (on connect), `status`, `rider_assigned`, `location`, `reconnect` (gracefully sent at 240s, safely under Vercel Hobby's 300s cap alongside `retry: 3000`), and `close` (terminal states).
- `: keepalive` comment emitted every 15s; `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform` prevent proxy buffering.
- **Subscribe-before-snapshot** ensures no missed events, and no PostgreSQL connection is held open while streaming.
- **ETA Formula:** `Haversine(lat1, lng1, lat2, lng2) × 1.3` (road factor) at `22 km/h` average urban speed:
  - `READY` (rider assigned): `travel(rider → restaurant) + 120s pickup buffer + travel(restaurant → customer)`
  - `PICKED_UP`: `travel(rider → customer)`
  - `DELIVERED`: `0s`

### 5. Grounded AI Support & Delay Taxonomy (M7)
- `POST /api/support/ask` uses an OpenAI-compatible tool-calling loop (`openai/gpt-oss-120b` on Groq, `temperature=0.0`) over 4 read-only tools: `get_order_snapshot`, `get_order_events`, `get_rider_live_status`, and `classify_delay_reason`.
- Every tool enforces `assert_can_access_order(order, user)` in Python using the verified JWT — never relying on prompt instructions for authorization.
- Automatically degrades to a deterministic tool-calling engine (`mode: "deterministic_fallback"`) if the LLM provider times out, rate-limits, or has no API key configured.
- Delay enum: `ON_TIME`, `PAYMENT_PENDING`, `RESTAURANT_PREP_DELAY`, `DISPATCH_NO_RIDER_AVAILABLE`, `DISPATCH_OFFER_TIMEOUTS`, `RIDER_OFFLINE_OR_STALLED`, `TRAFFIC_OR_TRANSIT_DELAY`.

---

## Environment Variables

| Variable | Purpose | Production Value / Default |
|---|---|---|
| `DATABASE_URL` | PostgreSQL URL (`postgresql://...`) | Neon `-pooler` URL |
| `DB_USE_NULL_POOL` | Disable client pooling behind PgBouncer/serverless | `true` on Vercel, `false` locally |
| `AUTO_CREATE_TABLES` | Run `create_all` at startup | `false` on Vercel after initial setup |
| `REDIS_URL` | Redis connection (`redis://` or `rediss://`) | Upstash Singapore URL |
| `JWT_SECRET` | HS256 signing key | Strong random hex string |
| `ENABLE_EVAL_HOOKS` | Enable `POST /api/eval/actors` | `true` for evaluation |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook secret | `whsec_aiopen_r2_test` |
| `DISPATCH_MODE` | `qstash` or `redis` | `qstash` on Vercel |
| `PUBLIC_BASE_URL` | Public origin for QStash callbacks | `https://order-dispatch-tracking-backend.vercel.app` |
| `QSTASH_URL`, `QSTASH_TOKEN`, `QSTASH_CURRENT_SIGNING_KEY`, `QSTASH_NEXT_SIGNING_KEY` | Upstash QStash publish & signature verification | From Upstash Console |
| `OFFER_TTL_SECONDS` / `RIDER_OFFLINE_SECONDS` | Offer timeout / silent offline threshold | `30` / `60` |
| `LLM_API_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL` | Optional OpenAI-compatible tool-calling LLM | `https://api.groq.com/openai/v1` / `openai/gpt-oss-120b` |

---

## Local Development, Tests & Simulator

```bash
# 1. Start disposable Postgres 16 + Redis 7
docker compose -f docker-compose.test.yml up -d

# 2. Install dev + runtime deps
pip install -r requirements-dev.txt
cp .env.example .env

# 3. Run API locally
uvicorn app.main:app --reload --port 8000

# 4. Run concurrent dispatch race tests + M7 tests (G1)
pytest -v

# 5. Run live end-to-end submission verification
python scripts/verify_submission.py [https://order-dispatch-tracking-backend.vercel.app](https://order-dispatch-tracking-backend.vercel.app)

# 6. Run the 200-order / 100-moving-rider load simulator locally (G2)
#    (Requires DISPATCH_MODE=redis and a running worker.py process)
python scripts/simulate_load.py --base-url http://localhost:8000 --orders 200 --riders 100
```

