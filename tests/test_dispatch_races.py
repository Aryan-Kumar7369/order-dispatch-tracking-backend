import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from app.core.config import get_settings
from app.core.database import AsyncSessionLocal
from app.core.redis_client import (
    RIDERS_GEO_KEY,
    get_redis,
    order_track_channel,
    rider_online_key,
)
from app.models.entities import DispatchOffer, OfferStatus, Order, Rider
from app.services.dispatch_service import dispatch_order, expire_offer
from app.services.eta_service import compute_order_eta, haversine_km
from tests.conftest import create_paid_ready_order


def test_haversine_and_eta_rules():
    assert haversine_km(28.669, 77.454, 28.669, 77.454) == 0.0
    delivered = compute_order_eta("DELIVERED", 28.669, 77.454, 28.690, 77.475, 28.680, 77.465)
    assert delivered["eta_seconds"] == 0 and delivered["distance_km"] == 0.0

    cancelled = compute_order_eta("CANCELLED", 28.669, 77.454, 28.690, 77.475)
    assert cancelled["eta_seconds"] is None

    far_eta = compute_order_eta("PICKED_UP", 28.669, 77.454, 28.690, 77.475, 28.670, 77.455)
    near_eta = compute_order_eta("PICKED_UP", 28.669, 77.454, 28.690, 77.475, 28.688, 77.473)
    assert near_eta["eta_seconds"] < far_eta["eta_seconds"]


async def test_concurrent_accept_same_offer_single_winner(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 1, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    })).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 28.6691, "lng": 77.4541},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])

    async with AsyncSessionLocal() as db:
        result = await dispatch_order(db, get_redis(), uuid.UUID(order_id))
    assert result["action"] == "offer_created"
    offer_id = result["offer_id"]

    async def try_accept():
        return (await client.post(
            f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )).status_code

    codes = await asyncio.gather(*(try_accept() for _ in range(20)))
    assert codes.count(200) == 1, codes
    assert codes.count(409) == 19, codes

    async with AsyncSessionLocal() as db:
        order = (await db.execute(select(Order).where(Order.id == uuid.UUID(order_id)))).scalar_one()
        r_row = (await db.execute(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))).scalar_one()
        assert str(order.rider_id) == rider["id"]
        assert r_row.active_orders_count == 1


async def test_parallel_dispatch_never_double_offers_same_order(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 5, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    })).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    for idx, r in enumerate(actors["riders"]):
        await client.post(
            f"/api/riders/{r['id']}/location",
            json={"lat": 28.669 + idx * 0.001, "lng": 77.454},
            headers={"Authorization": f"Bearer {r['token']}"},
        )

    order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])

    async def run_one_worker():
        async with AsyncSessionLocal() as db:
            return await dispatch_order(db, get_redis(), uuid.UUID(order_id))

    results = await asyncio.gather(*(run_one_worker() for _ in range(10)))
    created = [res for res in results if res.get("action") == "offer_created"]
    assert len(created) == 1, results

    async with AsyncSessionLocal() as db:
        pending_count = (await db.execute(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.order_id == uuid.UUID(order_id),
                DispatchOffer.status == OfferStatus.PENDING,
            )
        )).scalar_one()
        assert pending_count == 1


async def test_rider_capacity_never_exceeded_under_parallel_accepts(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 1, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    })).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_ids = [
        await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])
        for _ in range(5)
    ]

    # Seed 5 concurrent PENDING offers on distinct orders for the same capacity=2 rider
    offer_ids: list[str] = []
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=30)
    async with AsyncSessionLocal() as db:
        for oid in order_ids:
            offer = DispatchOffer(
                id=uuid.uuid4(),
                order_id=uuid.UUID(oid),
                rider_id=uuid.UUID(rider["id"]),
                status=OfferStatus.PENDING,
                expires_at=expires_at,
            )
            db.add(offer)
            offer_ids.append(str(offer.id))
        await db.commit()

    async def accept_one(offer_id: str):
        return (await client.post(
            f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )).status_code

    codes = await asyncio.gather(*(accept_one(oid) for oid in offer_ids))
    assert codes.count(200) == 2, codes
    assert codes.count(409) == 3, codes

    async with AsyncSessionLocal() as db:
        r_row = (await db.execute(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))).scalar_one()
        accepted_cnt = (await db.execute(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.rider_id == uuid.UUID(rider["id"]),
                DispatchOffer.status == OfferStatus.ACCEPTED,
            )
        )).scalar_one()
        rejected_cnt = (await db.execute(
            select(func.count(DispatchOffer.id)).where(
                DispatchOffer.rider_id == uuid.UUID(rider["id"]),
                DispatchOffer.status == OfferStatus.REJECTED,
            )
        )).scalar_one()
        assert r_row.active_orders_count == 2
        assert accepted_cnt == 2
        assert rejected_cnt == 3


async def test_offer_expiry_rotates_to_next_nearest_rider(client, monkeypatch):
    monkeypatch.setenv("OFFER_TTL_SECONDS", "2")
    get_settings.cache_clear()

    actors = (await client.post("/api/eval/actors", json={
        "riders": 2, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 1,
    })).json()
    r_near, r_far = actors["riders"]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    await client.post(f"/api/riders/{r_near['id']}/location",
                      json={"lat": 28.6691, "lng": 77.4541},
                      headers={"Authorization": f"Bearer {r_near['token']}"})
    await client.post(f"/api/riders/{r_far['id']}/location",
                      json={"lat": 28.690, "lng": 77.470},
                      headers={"Authorization": f"Bearer {r_far['token']}"})

    order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])

    async with AsyncSessionLocal() as db:
        first = await dispatch_order(db, get_redis(), uuid.UUID(order_id))
    assert first["rider_id"] == r_near["id"]

    await asyncio.sleep(2.2)

    # Dynamic read filter hides expired offer even before sweeper runs
    offers_resp = await client.get(
        f"/api/riders/{r_near['id']}/offers",
        headers={"Authorization": f"Bearer {r_near['token']}"},
    )
    assert offers_resp.json()["offers"] == []

    async with AsyncSessionLocal() as db:
        exp = await expire_offer(db, get_redis(), uuid.UUID(first["offer_id"]), uuid.UUID(order_id))
    assert exp["action"] == "expired_and_redispatched"
    assert exp["next"]["rider_id"] == r_far["id"]


async def test_silent_rider_skipped_immediately_after_ttl(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 2, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 1,
    })).json()
    r_near, r_far = actors["riders"]
    rest, cust = actors["restaurants"][0], actors["customers"][0]

    await client.post(f"/api/riders/{r_near['id']}/location",
                      json={"lat": 28.6691, "lng": 77.4541},
                      headers={"Authorization": f"Bearer {r_near['token']}"})
    await client.post(f"/api/riders/{r_far['id']}/location",
                      json={"lat": 28.690, "lng": 77.470},
                      headers={"Authorization": f"Bearer {r_far['token']}"})

    # Simulate 60s silence by deleting r_near's TTL heartbeat key
    redis = get_redis()
    await redis.delete(rider_online_key(r_near["id"]))

    order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])
    async with AsyncSessionLocal() as db:
        res = await dispatch_order(db, redis, uuid.UUID(order_id))

    assert res["rider_id"] == r_far["id"]
    assert await redis.zscore(RIDERS_GEO_KEY, r_near["id"]) is None
    async with AsyncSessionLocal() as db:
        r_row = (await db.execute(select(Rider).where(Rider.id == uuid.UUID(r_near["id"])))).scalar_one()
        assert r_row.is_online is False


async def test_direct_db_constraints_block_illegal_writes(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 2, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 1,
    })).json()
    r1, r2 = actors["riders"]
    rest, cust = actors["restaurants"][0], actors["customers"][0]
    order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])

    # 1. CHECK constraint refuses active_orders_count > capacity
    with pytest.raises(IntegrityError):
        async with AsyncSessionLocal() as db:
            await db.execute(
                update(Rider).where(Rider.id == uuid.UUID(r1["id"])).values(active_orders_count=2)
            )
            await db.commit()

    # 2. Partial unique index refuses two ACCEPTED offers on the same order
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=30)
    async with AsyncSessionLocal() as db:
        db.add(DispatchOffer(
            id=uuid.uuid4(),
            order_id=uuid.UUID(order_id),
            rider_id=uuid.UUID(r1["id"]),
            status=OfferStatus.ACCEPTED,
            expires_at=expires_at,
        ))
        await db.commit()

    with pytest.raises(IntegrityError):
        async with AsyncSessionLocal() as db:
            db.add(DispatchOffer(
                id=uuid.uuid4(),
                order_id=uuid.UUID(order_id),
                rider_id=uuid.UUID(r2["id"]),
                status=OfferStatus.ACCEPTED,
                expires_at=expires_at,
            ))
            await db.commit()


async def test_idempotent_concurrent_orders_and_pubsub_location_fanout(client):
    actors = (await client.post("/api/eval/actors", json={
        "riders": 1, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    })).json()
    rider, rest, cust = actors["riders"][0], actors["restaurants"][0], actors["customers"][0]

    # 10 concurrent identical order requests with same Idempotency-Key -> 1 DB row
    idem_key = f"race-{uuid.uuid4()}"
    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Idli", "quantity": 2, "unit_price": 50.00}],
        "drop_lat": 28.690,
        "drop_lng": 77.475,
    }

    async def place():
        return await client.post(
            "/api/orders",
            json=payload,
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
        )

    responses = await asyncio.gather(*(place() for _ in range(10)))
    assert all(r.status_code == 201 for r in responses)
    unique_ids = {r.json()["id"] for r in responses}
    assert len(unique_ids) == 1
    order_id = next(iter(unique_ids))

    # Subscribe to Pub/Sub and verify live location ping publishes ETA event
    redis = get_redis()
    pubsub = redis.pubsub()
    await pubsub.subscribe(order_track_channel(order_id))
    try:
        # Pay, READY, dispatch, accept
        await client.post(f"/api/riders/{rider['id']}/location",
                          json={"lat": 28.670, "lng": 77.455},
                          headers={"Authorization": f"Bearer {rider['token']}"})
        order_id = await create_paid_ready_order(client, rest["id"], rest["token"], cust["token"])
        await pubsub.subscribe(order_track_channel(order_id))

        async with AsyncSessionLocal() as db:
            offer = await dispatch_order(db, redis, uuid.UUID(order_id))
        await client.post(
            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": 28.680, "lng": 77.465},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )

        seen_location = False
        for _ in range(10):
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            if msg and msg.get("type") == "message":
                data = json.loads(msg["data"])
                if data.get("event") == "location" and data.get("eta_seconds") is not None:
                    seen_location = True
                    break
        assert seen_location, "Did not receive live location event on Redis Pub/Sub!"
    finally:
        await pubsub.unsubscribe()
        await pubsub.aclose()