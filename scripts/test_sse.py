import hashlib
import hmac
import json
import sys
import threading
import time
import uuid
import httpx

BASE_URL = sys.argv[1].rstrip("/")
WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def sign_webhook(body_bytes: bytes) -> str:
    t = int(time.time())
    sig = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"),
        f"{t}.".encode("utf-8") + body_bytes,
        hashlib.sha256,
    ).hexdigest()
    return f"t={t},v1={sig}"


def read_sse_stream(url: str, token: str, events: list[tuple[str, dict]], ready: threading.Event):
    timeout = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)
    current_event = "message"
    with httpx.Client(timeout=timeout) as stream_client:
        with stream_client.stream(
            "GET",
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": "text/event-stream"},
        ) as resp:
            assert resp.status_code == 200, f"SSE failed: {resp.status_code} {resp.read()}"
            assert "text/event-stream" in resp.headers.get("content-type", "")
            for line in resp.iter_lines():
                if not line or line.startswith(":") or line.startswith("retry:"):
                    continue
                if line.startswith("event:"):
                    current_event = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    payload = json.loads(line.split(":", 1)[1].strip())
                    events.append((current_event, payload))
                    print(f"  [SSE <- {current_event}] status={payload.get('status')} eta={payload.get('eta_seconds')}s")
                    if current_event == "snapshot":
                        ready.set()
                    if current_event == "close":
                        return


with httpx.Client(base_url=BASE_URL, timeout=25.0) as client:
    actors = client.post("/api/eval/actors", json={
        "riders": 1, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    }).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Put rider online near restaurant
    client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 28.670, "lng": 77.455},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Create order
    order_res = client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Butter Naan", "quantity": 2, "unit_price": 60.00}],
            "drop_lat": 28.690,
            "drop_lng": 77.475,
        },
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": str(uuid.uuid4())},
    )
    assert order_res.status_code == 201, order_res.text
    order_id = order_res.json()["id"]

    # Start SSE listener BEFORE payment/dispatch/location updates!
    events: list[tuple[str, dict]] = []
    ready = threading.Event()
    sse_thread = threading.Thread(
        target=read_sse_stream,
        args=(f"{BASE_URL}/api/orders/{order_id}/track", cust["token"], events, ready),
        daemon=True,
    )
    sse_thread.start()
    assert ready.wait(timeout=15.0), "Timed out waiting for initial SSE snapshot!"

    # Pay via webhook -> ACCEPTED
    wh = json.dumps({
        "id": f"evt_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 120.00},
    }).encode("utf-8")
    assert client.post(
        "/api/payments/webhook",
        content=wh,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(wh)},
    ).status_code == 200

    # Mark READY -> async dispatch
    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    ).status_code == 200

    # Poll & accept offer
    offer_id = None
    for _ in range(25):
        offers = client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        ).json()["offers"]
        if offers:
            offer_id = offers[0]["offer_id"]
            break
        time.sleep(0.6)
    assert offer_id, "Rider never received offer!"

    accept_res = client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert accept_res.status_code == 200, accept_res.text

    # Move to PICKED_UP and stream 3 pings moving closer to drop (28.690, 77.475)
    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    ).status_code == 200

    for lat, lng in [(28.675, 77.460), (28.682, 77.467), (28.688, 77.473)]:
        client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": lat, "lng": lng},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        time.sleep(0.5)

    # Mark DELIVERED -> stream closes cleanly!
    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    ).status_code == 200

    sse_thread.join(timeout=10.0)

    event_names = [e[0] for e in events]
    loc_etas = [e[1]["eta_seconds"] for e in events if e[0] == "location" and e[1].get("eta_seconds") is not None]
    assert "snapshot" in event_names, event_names
    assert "rider_assigned" in event_names, event_names
    assert len(loc_etas) >= 3, f"Expected >=3 location events, got {loc_etas}"
    assert loc_etas[-1] < loc_etas[0], f"ETA should drop as rider nears drop-off: {loc_etas}"
    assert "close" in event_names, event_names
    print(f"\n[PASS] Live SSE verified! Events={event_names}, ETAs={loc_etas}")