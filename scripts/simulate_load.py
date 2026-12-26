import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import statistics
import time
import uuid
from dataclasses import dataclass, field

import httpx

CITY_CENTER_LAT = 28.6692
CITY_CENTER_LNG = 77.4538


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lng2 - lng1)
    a = min(1.0, max(0.0, math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2))
    return 6371.0 * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def move_toward(lat: float, lng: float, target_lat: float, target_lng: float, step_km: float) -> tuple[float, float, float]:
    dist = haversine_km(lat, lng, target_lat, target_lng)
    if dist <= step_km or dist < 1e-5:
        return target_lat, target_lng, 0.0
    frac = step_km / dist
    new_lat = lat + (target_lat - lat) * frac
    new_lng = lng + (target_lng - lng) * frac
    return new_lat, new_lng, dist - step_km


def sign_webhook(body_bytes: bytes, secret: str) -> str:
    t = int(time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{t}.".encode("utf-8") + body_bytes, hashlib.sha256).hexdigest()
    return f"t={t},v1={sig}"


@dataclass
class ActiveJob:
    order_id: str
    phase: str  # "to_pickup" | "to_drop"
    rest_lat: float
    rest_lng: float
    drop_lat: float
    drop_lng: float


@dataclass
class Metrics:
    orders_created: int = 0
    orders_paid: int = 0
    orders_ready: int = 0
    orders_assigned: int = 0
    orders_picked_up: int = 0
    orders_delivered: int = 0
    accept_conflicts_409: int = 0
    unexpected_errors: int = 0
    ready_at: dict[str, float] = field(default_factory=dict)
    dispatch_latencies_s: list[float] = field(default_factory=list)
    order_winners: dict[str, list[str]] = field(default_factory=dict)
    rider_max_active: dict[str, int] = field(default_factory=dict)


async def fetch_restaurant_coords(
    client: httpx.AsyncClient, order_id: str, token: str
) -> tuple[float, float]:
    """Read the initial SSE snapshot event to get exact restaurant coordinates, then close."""
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {token}", "Accept": "text/event-stream"},
            timeout=httpx.Timeout(10.0, read=10.0),
        ) as resp:
            if resp.status_code != 200:
                return CITY_CENTER_LAT, CITY_CENTER_LNG
            async for line in resp.aiter_lines():
                if line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1].strip())
                    loc = data.get("restaurant_location")
                    if loc:
                        return float(loc["lat"]), float(loc["lng"])
                    break
    except Exception:
        pass
    return CITY_CENTER_LAT, CITY_CENTER_LNG


async def create_and_ready_order(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    cust: dict,
    rest: dict,
    webhook_secret: str,
    metrics: Metrics,
) -> None:
    async with sem:
        drop_lat = CITY_CENTER_LAT + random.uniform(-0.014, 0.014)
        drop_lng = CITY_CENTER_LNG + random.uniform(-0.014, 0.014)
        price = round(random.uniform(90.0, 450.0), 2)

        try:
            r = await client.post(
                "/api/orders",
                json={
                    "restaurant_id": rest["id"],
                    "items": [{"name": "Combo Meal", "quantity": 1, "unit_price": price}],
                    "drop_lat": drop_lat,
                    "drop_lng": drop_lng,
                },
                headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": str(uuid.uuid4())},
            )
            if r.status_code != 201:
                metrics.unexpected_errors += 1
                return
            order_id = r.json()["id"]
            total = r.json()["total"]
            metrics.orders_created += 1

            wh = json.dumps({
                "id": f"sim_evt_{uuid.uuid4()}",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": total},
            }).encode("utf-8")
            wr = await client.post(
                "/api/payments/webhook",
                content=wh,
                headers={"Content-Type": "application/json", "X-Signature": sign_webhook(wh, webhook_secret)},
            )
            if wr.status_code != 200:
                metrics.unexpected_errors += 1
                return
            metrics.orders_paid += 1

            sr = await client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "READY"},
                headers={"Authorization": f"Bearer {rest['token']}"},
            )
            if sr.status_code != 200:
                metrics.unexpected_errors += 1
                return
            metrics.ready_at[order_id] = time.monotonic()
            metrics.orders_ready += 1
        except Exception:
            metrics.unexpected_errors += 1


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict,
    step_km: float,
    tick_seconds: float,
    stop_event: asyncio.Event,
    metrics: Metrics,
) -> None:
    rid = rider["id"]
    token = rider["token"]
    capacity = int(rider["capacity"])
    headers = {"Authorization": f"Bearer {token}"}

    lat = CITY_CENTER_LAT + random.uniform(-0.012, 0.012)
    lng = CITY_CENTER_LNG + random.uniform(-0.012, 0.012)
    active: list[ActiveJob] = []
    metrics.rider_max_active[rid] = 0

    # Random startup jitter so 100 riders don't stampede on the exact same millisecond
    await asyncio.sleep(random.uniform(0.0, 1.5))

    while not stop_event.is_set() or active:
        try:
            # 1. Move toward current job target (or drift slightly while idle)
            if active:
                job = active[0]
                t_lat, t_lng = (
                    (job.rest_lat, job.rest_lng)
                    if job.phase == "to_pickup"
                    else (job.drop_lat, job.drop_lng)
                )
                lat, lng, remaining = move_toward(lat, lng, t_lat, t_lng, step_km)
            else:
                lat += random.uniform(-0.0005, 0.0005)
                lng += random.uniform(-0.0005, 0.0005)
                remaining = 0.0

            await client.post(
                f"/api/riders/{rid}/location",
                json={"lat": round(lat, 6), "lng": round(lng, 6), "speed_kmh": 24.0},
                headers=headers,
            )

            # 2. Progress any active job that reached pickup/drop waypoint
            for job in list(active):
                t_lat, t_lng = (
                    (job.rest_lat, job.rest_lng)
                    if job.phase == "to_pickup"
                    else (job.drop_lat, job.drop_lng)
                )
                if haversine_km(lat, lng, t_lat, t_lng) <= 0.08 or (job is active[0] and remaining == 0.0):
                    if job.phase == "to_pickup":
                        pr = await client.post(
                            f"/api/orders/{job.order_id}/status",
                            json={"status": "PICKED_UP"},
                            headers=headers,
                        )
                        if pr.status_code == 200:
                            job.phase = "to_drop"
                            metrics.orders_picked_up += 1
                    else:
                        dr = await client.post(
                            f"/api/orders/{job.order_id}/status",
                            json={"status": "DELIVERED"},
                            headers=headers,
                        )
                        if dr.status_code == 200:
                            active.remove(job)
                            metrics.orders_delivered += 1

            # 3. Poll offers if spare capacity exists
            if len(active) < capacity and not stop_event.is_set():
                off_res = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                if off_res.status_code == 200:
                    for off in off_res.json().get("offers", []):
                        if len(active) >= capacity:
                            break
                        acc = await client.post(
                            f"/api/riders/{rid}/offers/{off['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            order_data = acc.json()
                            oid = order_data["id"]
                            metrics.orders_assigned += 1
                            metrics.order_winners.setdefault(oid, []).append(rid)
                            if oid in metrics.ready_at:
                                metrics.dispatch_latencies_s.append(time.monotonic() - metrics.ready_at[oid])

                            r_lat, r_lng = await fetch_restaurant_coords(client, oid, token)
                            active.append(
                                ActiveJob(
                                    order_id=oid,
                                    phase="to_pickup",
                                    rest_lat=r_lat,
                                    rest_lng=r_lng,
                                    drop_lat=float(order_data["drop_lat"]),
                                    drop_lng=float(order_data["drop_lng"]),
                                )
                            )
                            metrics.rider_max_active[rid] = max(
                                metrics.rider_max_active[rid], len(active)
                            )
                        elif acc.status_code == 409:
                            metrics.accept_conflicts_409 += 1
                        else:
                            metrics.unexpected_errors += 1
        except Exception:
            metrics.unexpected_errors += 1

        await asyncio.sleep(tick_seconds)


async def run_simulation(args: argparse.Namespace) -> None:
    metrics = Metrics()
    started = time.monotonic()

    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
    async with httpx.AsyncClient(base_url=args.base_url.rstrip("/"), timeout=25.0, limits=limits) as client:
        print(f"Provisioning {args.riders} riders, {args.restaurants} restaurants, {args.customers} customers...")
        actors_res = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": CITY_CENTER_LAT, "lng": CITY_CENTER_LNG},
                "rider_capacity": args.capacity,
            },
        )
        assert actors_res.status_code == 200, f"Actor setup failed: {actors_res.text}"
        actors = actors_res.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        stop_event = asyncio.Event()
        rider_tasks = [
            asyncio.create_task(
                rider_loop(client, r, args.step_km, args.tick_seconds, stop_event, metrics)
            )
            for r in riders
        ]

        # Give riders one tick to register in Redis GEO before blasting READY orders
        await asyncio.sleep(2.5)

        print(f"Creating & paying {args.orders} orders (concurrency={args.concurrency})...")
        sem = asyncio.Semaphore(args.concurrency)
        await asyncio.gather(
            *(
                create_and_ready_order(
                    client,
                    sem,
                    customers[i % len(customers)],
                    restaurants[i % len(restaurants)],
                    args.webhook_secret,
                    metrics,
                )
                for i in range(args.orders)
            )
        )
        print(f"Orders READY: {metrics.orders_ready}/{args.orders}. Waiting for riders to finish deliveries...")

        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            if metrics.orders_delivered >= metrics.orders_ready and metrics.orders_ready > 0:
                break
            print(
                f"  progress: assigned={metrics.orders_assigned} "
                f"picked_up={metrics.orders_picked_up} delivered={metrics.orders_delivered}/{metrics.orders_ready}"
            )
            await asyncio.sleep(5.0)

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

    elapsed = time.monotonic() - started
    double_assigned = [oid for oid, rids in metrics.order_winners.items() if len(rids) > 1]
    over_capacity = [rid for rid, peak in metrics.rider_max_active.items() if peak > args.capacity]

    lat_sorted = sorted(metrics.dispatch_latencies_s)
    p50 = statistics.median(lat_sorted) if lat_sorted else 0.0
    p95 = lat_sorted[min(len(lat_sorted) - 1, int(0.95 * len(lat_sorted)))] if lat_sorted else 0.0
    pmax = max(lat_sorted) if lat_sorted else 0.0

    print("\n================ TOMATO LOAD SIMULATION REPORT ================")
    print(f"Elapsed time:          {elapsed:.1f}s")
    print(f"Orders created/paid:   {metrics.orders_created} / {metrics.orders_paid}")
    print(f"Orders READY:          {metrics.orders_ready}")
    print(f"Orders assigned:       {metrics.orders_assigned}")
    print(f"Orders picked up:      {metrics.orders_picked_up}")
    print(f"Orders delivered:      {metrics.orders_delivered}")
    print(f"409 accept races:      {metrics.accept_conflicts_409}")
    print(f"Unexpected errors:     {metrics.unexpected_errors}")
    print(f"Dispatch latency p50:  {p50:.2f}s | p95: {p95:.2f}s | max: {pmax:.2f}s")
    print(f"Double-assigned:       {len(double_assigned)} (must be 0)")
    print(f"Over-capacity riders:  {len(over_capacity)} (must be 0)")
    print(f"Peak rider load:       {max(metrics.rider_max_active.values(), default=0)} / {args.capacity}")
    print("===============================================================")

    assert len(double_assigned) == 0, f"DOUBLE ASSIGNMENT DETECTED: {double_assigned}"
    assert len(over_capacity) == 0, f"OVER-CAPACITY DETECTED: {over_capacity}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato G2 Load Simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=100)
    parser.add_argument("--capacity", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=15)
    parser.add_argument("--step-km", type=float, default=0.5)
    parser.add_argument("--tick-seconds", type=float, default=2.0)
    parser.add_argument("--timeout-seconds", type=float, default=180.0)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    asyncio.run(run_simulation(parser.parse_args()))


if __name__ == "__main__":
    main()