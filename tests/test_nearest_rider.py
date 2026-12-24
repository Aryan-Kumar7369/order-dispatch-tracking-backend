import concurrent.futures
import hashlib
import hmac
import json
import sys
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


def create_paid_ready_order(client: httpx.Client, rest_id: str, rest_tok: str, cust_tok: str) -> str:
    order_res = client.post(
        "/api/orders",
        json={
            "restaurant_id": rest_id,
            "items": [{"name": "Masala Dosa", "quantity": 1, "unit_price": 150.00}],
            "drop_lat": 28.675,
            "drop_lng": 77.460,
        },
        headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": str(uuid.uuid4())},
    )
    assert order_res.status_code == 201, order_res.text
    order_id = order_res.json()["id"]

    wh = json.dumps({
        "id": f"evt_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 150.00},
    }).encode("utf-8")
    assert client.post(
        "/api/payments/webhook",
        content=wh,
        headers={"Content-Type": "application/json", "X-Signature": sign_webhook(wh)},
    ).status_code == 200

    ready_res = client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest_tok}"},
    )
    assert ready_res.status_code == 200, ready_res.text
    return order_id


def wait_for_offer(client: httpx.Client, rider_id: str, rider_tok: str, timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = client.get(
            f"/api/riders/{rider_id}/offers",
            headers={"Authorization": f"Bearer {rider_tok}"},
        )
        assert r.status_code == 200, r.text
        offers = r.json()["offers"]
        if offers:
            return offers[0]
        time.sleep(0.6)
    raise AssertionError(f"Timed out waiting for offer on rider {rider_id}")


with httpx.Client(base_url=BASE_URL, timeout=25.0) as client:
 
    actors = client.post("/api/eval/actors", json={
        "riders": 3, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 1,
    }).json()
    r_near, r_far, r_unpinged = actors["riders"]
    rest_id, rest_tok = actors["restaurants"][0]["id"], actors["restaurants"][0]["token"]
    cust_tok = actors["customers"][0]["token"]

  
    assert client.post(f"/api/riders/{r_near['id']}/location",
                       json={"lat": 28.6691, "lng": 77.4541},
                       headers={"Authorization": f"Bearer {r_near['token']}"}).status_code == 200
    assert client.post(f"/api/riders/{r_far['id']}/location",
                       json={"lat": 28.695, "lng": 77.475},
                       headers={"Authorization": f"Bearer {r_far['token']}"}).status_code == 200
    print("[PASS] Rider locations ingested (r_unpinged kept offline)")

   
    order1 = create_paid_ready_order(client, rest_id, rest_tok, cust_tok)
    offer1 = wait_for_offer(client, r_near["id"], r_near["token"])
    assert offer1["order_id"] == order1 and "offer_id" in offer1
    print("[PASS] Nearest rider received offer:", offer1)

    
    def try_accept(_i: int) -> int:
        with httpx.Client(base_url=BASE_URL, timeout=20.0) as c:
            resp = c.post(
                f"/api/riders/{r_near['id']}/offers/{offer1['offer_id']}/accept",
                headers={"Authorization": f"Bearer {r_near['token']}"},
            )
            return resp.status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        codes = list(pool.map(try_accept, range(10)))
    assert codes.count(200) == 1, f"Expected exactly one 200, got {codes}"
    assert codes.count(409) == 9, f"Expected nine 409s, got {codes}"
    print("[PASS] 10-way concurrent accept race: 1x 200, 9x 409")

    
    order2 = create_paid_ready_order(client, rest_id, rest_tok, cust_tok)
    offer2 = wait_for_offer(client, r_far["id"], r_far["token"])
    assert offer2["order_id"] == order2
    print("[PASS] Full rider skipped — Order 2 offered to r_far")

    
    assert client.post(f"/api/orders/{order1}/status", json={"status": "PICKED_UP"},
                       headers={"Authorization": f"Bearer {r_near['token']}"}).status_code == 200
    assert client.post(f"/api/orders/{order1}/status", json={"status": "DELIVERED"},
                       headers={"Authorization": f"Bearer {r_near['token']}"}).status_code == 200
    
    client.post(f"/api/riders/{r_near['id']}/location",
                json={"lat": 28.6691, "lng": 77.4541},
                headers={"Authorization": f"Bearer {r_near['token']}"})

    print("Waiting up to 40s for offer2 to expire on r_far and rotate to r_near...")
    rotated = wait_for_offer(client, r_near["id"], r_near["token"], timeout=42.0)
    assert rotated["order_id"] == order2
    print("[PASS] 30s offer expired and rotated to r_near:", rotated)
    print("\nALL DAY 3 CHECKS PASSED!")