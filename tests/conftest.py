import os

# Configure test environment BEFORE importing app modules
os.environ["DATABASE_URL"] = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql://tomato:tomato_test_password@localhost:5433/tomato_test",
)
os.environ["REDIS_URL"] = os.getenv("TEST_REDIS_URL", "redis://localhost:6380/0")
os.environ["DB_USE_NULL_POOL"] = "true"
os.environ["AUTO_CREATE_TABLES"] = "false"
os.environ["DISPATCH_MODE"] = "redis"
os.environ["ENABLE_EVAL_HOOKS"] = "true"
os.environ["JWT_SECRET"] = "test-jwt-secret-key-for-pytest-only-32bytes"
os.environ["PAYMENT_WEBHOOK_SECRET"] = "whsec_aiopen_r2_test"

import hashlib
import hmac
import json
import time
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.core import redis_client
from app.core.config import get_settings
from app.core.database import Base, engine
from app.main import app


def sign_webhook(body_bytes: bytes, secret: str = "whsec_aiopen_r2_test") -> str:
    t = int(time.time())
    sig = hmac.new(
        secret.encode("utf-8"),
        f"{t}.".encode("utf-8") + body_bytes,
        hashlib.sha256,
    ).hexdigest()
    return f"t={t},v1={sig}"


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_schema():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


@pytest_asyncio.fixture(autouse=True)
async def isolate_redis():
    get_settings.cache_clear()
    await redis_client.close_redis()
    r = redis_client.get_redis()
    await r.flushdb()
    yield
    await redis_client.close_redis()
    get_settings.cache_clear()


@pytest_asyncio.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


async def create_paid_ready_order(
    client: AsyncClient,
    rest_id: str,
    rest_token: str,
    cust_token: str,
    drop_lat: float = 28.680,
    drop_lng: float = 77.465,
) -> str:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Veg Thali", "quantity": 1, "unit_price": 200.00}],
            "drop_lat": drop_lat,
            "drop_lng": drop_lng,
        },
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": str(uuid.uuid4())},
    )
    assert res.status_code == 201, res.text
    order_id = res.json()["id"]

    wh = json.dumps({
        "id": f"evt_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 200.00},
    }).encode("utf-8")
    wh_res = await client.post(
        "/api/payments/webhook",
        content=wh,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(wh)},
    )
    assert wh_res.status_code == 200, wh_res.text

    ready_res = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest_token}"},
    )
    assert ready_res.status_code == 200, ready_res.text
    return order_id