import concurrent.futures
import hashlib
import hmac
import json
import sys
import threading
import time
import uuid
import httpx

BASE_URL = (
    sys.argv[1].rstrip("/")
    if len(sys.argv) > 1
    else "https://order-dispatch-tracking-backend.vercel.app"
)
WEBHOOK_SECRET = "whsec_aiopen_r2_test"

REQUIRED_OPENAPI_PATHS = {
    "/api/orders",
    "/api/orders/{order_id}",
    "/api/orders/{order_id}/status",
    "/api/riders/{rider_id}/location",
    "/api/riders/{rider_id}/offers",
    "/api/riders/{rider_id}/offers/{offer_id}/accept",
    "/api/orders/{order_id}/track",
    "/api/eval/actors",
    "/api/payments/webhook",
    "/api/support/ask",
}


def sign_webhook(body_bytes: bytes, ts: int | None = None) -> str:
    t = ts if ts is not None else int(time.time())
    sig = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"),
        f"{t}.".encode("utf-8") + body_bytes,
        hashlib.sha256,
    ).hexdigest()
    return f"t={t},v1={sig}"


def assert_uniform_error(resp: httpx.Response, expected_status: int) -> str:
    assert resp.status_code == expected_status, f"Expected {expected_status}, got {resp.status_code}: {resp.text}"
    body = resp.json()
    assert "error" in body, f"Non-uniform error body: {body}"
    err = body["error"]
    for key in ("code", "message", "details", "request_id"):
        assert key in err, f"Missing error.{key}: {body}"
    return err["code"]


def read_sse(url: str, token: str, events: list[tuple[str, dict]], ready: threading.Event):
    timeout = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)
    current_event = "message"
    with httpx.Client(timeout=timeout) as sc:
        with sc.stream(
            "GET",
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": "text/event-stream"},
        ) as resp:
            assert resp.status_code == 200, f"SSE HTTP {resp.status_code}: {resp.read()}"
            assert "text/event-stream" in resp.headers.get("content-type", "")
            for line in resp.iter_lines():
                if not line or line.startswith(":") or line.startswith("retry:"):
                    continue
                if line.startswith("event:"):
                    current_event = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    payload = json.loads(line.split(":", 1)[1].strip())
                    events.append((current_event, payload))
                    if current_event == "snapshot":
                        ready.set()
                    if current_event == "close":
                        return


print(f"Running final submission check against {BASE_URL}\n")

with httpx.Client(base_url=BASE_URL, timeout=30.0) as client:
    # 1. Health & OpenAPI docs contract
    health = client.get("/health")
    assert health.status_code == 200 and health.json().get("database") == "connected", health.text
    docs = client.get("/docs")
    assert docs.status_code == 200, docs.text
    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200, openapi.text
    paths = set(openapi.json().get("paths", {}).keys())
    missing = REQUIRED_OPENAPI_PATHS - paths
    assert not missing, f"Missing OpenAPI paths: {missing}"
    print("[PASS] 1. /health, /docs, and all required OpenAPI paths verified")

    # 2. Uniform error format (404 + 401)
    assert_uniform_error(client.get("/api/does-not-exist"), 404)
    assert_uniform_error(client.get(f"/api/orders/{uuid.uuid4()}"), 401)
    print("[PASS] 2. Uniform JSON error format verified (404 & 401)")

    # 3. Exact eval hook contract
    actors_resp = client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": 28.669, "lng": 77.454},
            "rider_capacity": 2,
        },
    )
    assert actors_resp.status_code == 200, actors_resp.text
    actors = actors_resp.json()
    assert len(actors["riders"]) == 2 and {"id", "token", "capacity"} == set(actors["riders"][0].keys())
    assert len(actors["restaurants"]) == 1 and {"id", "token"} == set(actors["restaurants"][0].keys())
    assert len(actors["customers"]) == 2 and {"id", "token"} == set(actors["customers"][0].keys())
    r_near, r_offline = actors["riders"]
    rest = actors["restaurants"][0]
    cust_a, cust_b = actors["customers"]
    print("[PASS] 3. POST /api/eval/actors exact schema verified")

    # 4. Idempotent order creation & conflict detection
    idem_key = f"final-{uuid.uuid4()}"
    order_payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Paneer Roll", "quantity": 2, "unit_price": 120.50}],
        "drop_lat": 28.695,
        "drop_lng": 77.480,
    }
    c_headers = {"Authorization": f"Bearer {cust_a['token']}", "Idempotency-Key": idem_key}
    o1 = client.post("/api/orders", json=order_payload, headers=c_headers)
    o2 = client.post("/api/orders", json=order_payload, headers=c_headers)
    assert o1.status_code == 201 and o2.status_code == 201, (o1.text, o2.text)
    order_json = o1.json()
    for field in ("id", "status", "total"):
        assert field in order_json, f"Order JSON missing {field}"
    assert order_json["id"] == o2.json()["id"] and order_json["total"] == 241.0
    order_id = order_json["id"]
    assert_uniform_error(
        client.post("/api/orders", json={**order_payload, "drop_lat": 28.71}, headers=c_headers),
        409,
    )
    print("[PASS] 4. Order idempotency, conflict 409, and required JSON fields verified")

    # 5. RBAC & ownership guards + payment gate
    assert_uniform_error(
        client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {cust_b['token']}"}),
        403,
    )
    assert_uniform_error(
        client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {cust_a['token']}"},
        ),
        403,
    )
    assert_uniform_error(
        client.post(
            "/api/support/ask",
            json={"question": "Where is this order?", "order_id": order_id},
            headers={"Authorization": f"Bearer {cust_b['token']}"},
        ),
        403,
    )
    err_code = assert_uniform_error(
        client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        ),
        409,
    )
    assert err_code == "PAYMENT_REQUIRED", err_code
    print("[PASS] 5. RBAC, ownership (403), and unpaid accept gate (409 PAYMENT_REQUIRED) verified")

    # 6. Payment webhook signature, expiry, amount check, and idempotency
    bad_wh = json.dumps({
        "id": f"evt_bad_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 1.00},
    }).encode("utf-8")
    assert_uniform_error(
        client.post(
            "/api/payments/webhook",
            content=bad_wh,
            headers={"Content-Type": "application/json", "X-Signature": "t=1700000000,v1=deadbeef"},
        ),
        401,
    )
    assert_uniform_error(
        client.post(
            "/api/payments/webhook",
            content=bad_wh,
            headers={"Content-Type": "application/json", "X-Signature": sign_webhook(bad_wh, ts=int(time.time()) - 999)},
        ),
        401,
    )
    assert_uniform_error(
        client.post(
            "/api/payments/webhook",
            content=bad_wh,
            headers={"Content-Type": "application/json", "X-Signature": sign_webhook(bad_wh)},
        ),
        400,
    )

    good_wh = json.dumps({
        "id": f"evt_ok_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 241.00},
    }).encode("utf-8")
    sig = sign_webhook(good_wh)
    w1 = client.post("/api/payments/webhook", content=good_wh, headers={"Content-Type": "application/json", "X-Signature": sig})
    w2 = client.post("/api/payments/webhook", content=good_wh, headers={"Content-Type": "application/json", "X-Signature": sig})
    assert w1.status_code == 200 and w1.json()["order_status"] == "ACCEPTED", w1.text
    assert w2.status_code == 200 and w2.json()["duplicate"] is True, w2.text
    print("[PASS] 6. Webhook HMAC, replay tolerance, amount check, and idempotency verified")

    # 7. Start live SSE stream BEFORE rider ping, READY, dispatch, pickup, and delivery
    events: list[tuple[str, dict]] = []
    ready_evt = threading.Event()
    sse_thread = threading.Thread(
        target=read_sse,
        args=(f"{BASE_URL}/api/orders/{order_id}/track", cust_a["token"], events, ready_evt),
        daemon=True,
    )
    sse_thread.start()
    assert ready_evt.wait(timeout=20.0), "Timed out waiting for SSE snapshot"

    # Ping ONLY r_near; leave r_offline un-pinged
    assert client.post(
        f"/api/riders/{r_near['id']}/location",
        json={"lat": 28.6691, "lng": 77.4541},
        headers={"Authorization": f"Bearer {r_near['token']}"},
    ).status_code == 200

    # Mark READY -> async dispatch via QStash
    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    ).status_code == 200

    offer = None
    for _ in range(30):
        resp = client.get(
            f"/api/riders/{r_near['id']}/offers",
            headers={"Authorization": f"Bearer {r_near['token']}"},
        )
        assert resp.status_code == 200, resp.text
        offers = resp.json()["offers"]
        if offers:
            offer = offers[0]
            assert set(offer.keys()) == {"offer_id", "order_id"}, offer
            assert offer["order_id"] == order_id
            break
        time.sleep(0.7)
    assert offer is not None, "Timed out waiting for async offer on r_near"
    assert client.get(
        f"/api/riders/{r_offline['id']}/offers",
        headers={"Authorization": f"Bearer {r_offline['token']}"},
    ).json()["offers"] == []
    print("[PASS] 7. Async QStash dispatch & exact GET /offers shape verified (offline rider skipped)")

    # 8. 5-way concurrent accept race -> exactly 1 winner
    def try_accept(_i: int) -> int:
        with httpx.Client(base_url=BASE_URL, timeout=20.0) as c:
            return c.post(
                f"/api/riders/{r_near['id']}/offers/{offer['offer_id']}/accept",
                headers={"Authorization": f"Bearer {r_near['token']}"},
            ).status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        codes = list(pool.map(try_accept, range(5)))
    assert codes.count(200) == 1 and codes.count(409) == 4, codes
    print("[PASS] 8. 5-way concurrent accept race: 1x 200, 4x 409")

    # 9. PICKED_UP -> moving pings -> M7 AI support -> DELIVERED
    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {r_near['token']}"},
    ).status_code == 200

    for lat, lng in [(28.674, 77.460), (28.692, 77.477)]:
        assert client.post(
            f"/api/riders/{r_near['id']}/location",
            json={"lat": lat, "lng": lng},
            headers={"Authorization": f"Bearer {r_near['token']}"},
        ).status_code == 200
        time.sleep(0.6)

    ask = client.post(
        "/api/support/ask",
        json={"question": "Where is my order and why is it late?", "order_id": order_id},
        headers={"Authorization": f"Bearer {cust_a['token']}"},
    )
    assert ask.status_code == 200, ask.text
    ask_json = ask.json()
    assert ask_json["grounded"] is True and ask_json["status"] == "PICKED_UP"
    assert len(ask_json["tool_calls"]) > 0 and ask_json["delay_reason"] is not None
    print(f"[PASS] 9. M7 AI Support verified (mode={ask_json['mode']}, delay={ask_json['delay_reason']})")

    assert client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {r_near['token']}"},
    ).status_code == 200
    sse_thread.join(timeout=15.0)

    ev_names = [e[0] for e in events]
    transit_etas = [
        e[1]["eta_seconds"]
        for e in events
        if e[0] == "location" and e[1].get("status") == "PICKED_UP" and e[1].get("eta_seconds") is not None
    ]
    assert "snapshot" in ev_names and "rider_assigned" in ev_names and "close" in ev_names, ev_names
    assert len(transit_etas) >= 2 and transit_etas[-1] < transit_etas[0], transit_etas

    final_order = client.get(f"/api/orders/{order_id}", headers={"Authorization": f"Bearer {cust_a['token']}"}).json()
    assert final_order["status"] == "DELIVERED" and final_order["eta_seconds"] == 0
    assert client.get(
        f"/api/riders/{r_near['id']}/offers",
        headers={"Authorization": f"Bearer {r_near['token']}"},
    ).json()["offers"] == []
    print(f"[PASS] 10. SSE live tracking & ETA drop verified (etas={transit_etas}, closed cleanly)")

print("\nALL 10 FINAL SUBMISSION CHECKS PASSED!")