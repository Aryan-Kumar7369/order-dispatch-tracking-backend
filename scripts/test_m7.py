import json
import uuid
import httpx

BASE_URL = "https://order-dispatch-tracking-backend.vercel.app"

with httpx.Client(base_url=BASE_URL, timeout=30.0) as client:
    # 1. Create a real customer and restaurant + fresh JWT tokens
    actors_res = client.post("/api/eval/actors", json={
        "riders": 0,
        "restaurants": 1,
        "customers": 1,
        "near": {"lat": 28.669, "lng": 77.454},
        "rider_capacity": 2,
    })
    assert actors_res.status_code == 200, actors_res.text
    actors = actors_res.json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    # 2. Place a real order owned by that customer
    order_res = client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer Roll", "quantity": 1, "unit_price": 150.0}],
            "drop_lat": 28.680,
            "drop_lng": 77.465,
        },
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": str(uuid.uuid4()),
        },
    )
    assert order_res.status_code == 201, order_res.text
    order_id = order_res.json()["id"]

    # 3. Ask M7 AI Support using the real token + order_id
    ask_res = client.post(
        "/api/support/ask",
        json={
            "question": "Where is my order and why is it late?",
            "order_id": order_id,
        },
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    print(f"Status: {ask_res.status_code}")
    print(json.dumps(ask_res.json(), indent=2))