import hashlib
import hmac
import json
import sys
import time
import uuid
import httpx

BASE_URL = sys.argv[1].rstrip("/")
WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def sign_webhook(body_bytes: bytes, ts: int | None = None) -> str:
    t = ts if ts is not None else int(time.time())
    sig = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"),
        f"{t}.".encode("utf-8") + body_bytes,
        hashlib.sha256,
    ).hexdigest()
    return f"t={t},v1={sig}"


with httpx.Client(base_url=BASE_URL, timeout=20.0) as client:
    actors = client.post("/api/eval/actors", json={
        "riders": 1, "restaurants": 1, "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454}, "rider_capacity": 2,
    })
    assert actors.status_code == 200, actors.text
    data = actors.json()
    rest_id, rest_tok = data["restaurants"][0]["id"], data["restaurants"][0]["token"]
    cust_tok = data["customers"][0]["token"]

    idem_key = f"order-{uuid.uuid4()}"
    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Paneer Roll", "quantity": 2, "unit_price": 120.50}],
        "drop_lat": 28.675,
        "drop_lng": 77.460,
    }
    r1 = client.post("/api/orders", json=payload,
                     headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": idem_key})
    r2 = client.post("/api/orders", json=payload,
                     headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": idem_key})
    assert r1.status_code == 201 and r2.status_code == 201, (r1.text, r2.text)
    assert r1.json()["id"] == r2.json()["id"], "Duplicate order created!"
    assert r1.json()["total"] == 241.0, r1.json()
    order_id = r1.json()["id"]
    print("[PASS] Idempotent create + server-side total =", r1.json()["total"])

    
    bad_payload = {**payload, "drop_lat": 28.700}
    r3 = client.post("/api/orders", json=bad_payload,
                     headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": idem_key})
    assert r3.status_code == 409, r3.text
    print("[PASS] Same Idempotency-Key with different payload -> 409")

    
    r4 = client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"},
                     headers={"Authorization": f"Bearer {rest_tok}"})
    assert r4.status_code == 409 and r4.json()["error"]["code"] == "PAYMENT_REQUIRED", r4.text
    print("[PASS] Unpaid PLACED -> ACCEPTED blocked (409 PAYMENT_REQUIRED)")

   
    wh_body = json.dumps({
        "id": f"evt_{uuid.uuid4()}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 241.00},
    }).encode("utf-8")
    r5 = client.post("/api/payments/webhook", content=wh_body,
                     headers={"Content-Type": "application/json", "X-Signature": "t=9999999999,v1=deadbeef"})
    assert r5.status_code == 401, r5.text
    print("[PASS] Invalid webhook signature rejected (401)")

   
    sig = sign_webhook(wh_body)
    r6 = client.post("/api/payments/webhook", content=wh_body,
                     headers={"Content-Type": "application/json", "X-Signature": sig})
    r7 = client.post("/api/payments/webhook", content=wh_body,
                     headers={"Content-Type": "application/json", "X-Signature": sig})
    assert r6.status_code == 200 and r6.json()["order_status"] == "ACCEPTED", r6.text
    assert r7.status_code == 200 and r7.json()["duplicate"] is True, r7.text
    print("[PASS] Signed webhook accepted order + duplicate replay ignored")

    
    r8 = client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"},
                     headers={"Authorization": f"Bearer {rest_tok}"})
    assert r8.status_code == 200, r8.text
    r9 = client.post(f"/api/orders/{order_id}/status", json={"status": "READY"},
                     headers={"Authorization": f"Bearer {rest_tok}"})
    assert r9.status_code == 200 and r9.json()["status"] == "READY", r9.text
    r10 = client.post(f"/api/orders/{order_id}/status", json={"status": "DELIVERED"},
                      headers={"Authorization": f"Bearer {rest_tok}"})
    assert r10.status_code == 409, r10.text
    print("[PASS] Idempotent ACCEPTED, ACCEPTED -> READY, illegal skip blocked (409)")
    print("\nALL DAY 2 CHECKS PASSED!")