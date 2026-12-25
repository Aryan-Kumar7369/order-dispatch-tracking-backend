import math
from datetime import datetime, timezone

from app.core.config import get_settings
from app.models.entities import OrderStatus

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two (lat, lng) points in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    a = min(1.0, max(0.0, a))
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return EARTH_RADIUS_KM * c


def estimate_travel(
    lat1: float,
    lng1: float,
    lat2: float,
    lng2: float,
    road_factor: float | None = None,
    avg_speed_kmh: float | None = None,
) -> tuple[float, int]:
    """Return (estimated_road_distance_km, travel_time_seconds)."""
    settings = get_settings()
    factor = road_factor if road_factor is not None else settings.eta_road_factor
    speed = avg_speed_kmh if avg_speed_kmh is not None else settings.eta_avg_speed_kmh

    road_km = haversine_km(lat1, lng1, lat2, lng2) * factor
    if speed <= 0:
        return round(road_km, 3), 0
    seconds = int(round((road_km / speed) * 3600.0))
    return round(road_km, 3), max(0, seconds)


def compute_order_eta(
    status: OrderStatus | str,
    rest_lat: float,
    rest_lng: float,
    drop_lat: float,
    drop_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    accepted_at: datetime | None = None,
    now: datetime | None = None,
) -> dict[str, int | float | None]:
    """
    Compute live ETA (seconds) and remaining road distance (km) based on order stage.
    - DELIVERED: 0s
    - CANCELLED: None
    - PICKED_UP: travel(rider -> customer)
    - READY: travel(rider -> restaurant) + pickup_buffer + travel(restaurant -> customer)
    - ACCEPTED: remaining_prep + pickup_buffer + travel(restaurant -> customer)
    - PLACED: default_prep + pickup_buffer + travel(restaurant -> customer)
    """
    settings = get_settings()
    status_val = status.value if isinstance(status, OrderStatus) else str(status)
    current_time = now or datetime.now(timezone.utc)

    if status_val == OrderStatus.DELIVERED.value:
        return {"eta_seconds": 0, "distance_km": 0.0}
    if status_val == OrderStatus.CANCELLED.value:
        return {"eta_seconds": None, "distance_km": None}

    has_rider_pos = rider_lat is not None and rider_lng is not None

    if status_val == OrderStatus.PICKED_UP.value:
        src_lat = rider_lat if has_rider_pos else rest_lat
        src_lng = rider_lng if has_rider_pos else rest_lng
        dist_km, travel_sec = estimate_travel(src_lat, src_lng, drop_lat, drop_lng)
        return {"eta_seconds": travel_sec, "distance_km": dist_km}

    drop_dist_km, drop_travel_sec = estimate_travel(rest_lat, rest_lng, drop_lat, drop_lng)

    if status_val == OrderStatus.READY.value:
        if has_rider_pos:
            pickup_dist_km, pickup_travel_sec = estimate_travel(
                rider_lat, rider_lng, rest_lat, rest_lng
            )
            return {
                "eta_seconds": pickup_travel_sec + settings.eta_pickup_buffer_seconds + drop_travel_sec,
                "distance_km": round(pickup_dist_km + drop_dist_km, 3),
            }
        return {
            "eta_seconds": settings.eta_dispatch_wait_seconds + settings.eta_pickup_buffer_seconds + drop_travel_sec,
            "distance_km": drop_dist_km,
        }

    if status_val == OrderStatus.ACCEPTED.value:
        if accepted_at is not None:
            elapsed = max(0.0, (current_time - accepted_at).total_seconds())
            prep_remaining = max(60, int(round(settings.eta_default_prep_seconds - elapsed)))
        else:
            prep_remaining = settings.eta_default_prep_seconds
        return {
            "eta_seconds": prep_remaining + settings.eta_pickup_buffer_seconds + drop_travel_sec,
            "distance_km": drop_dist_km,
        }

    # PLACED
    return {
        "eta_seconds": settings.eta_default_prep_seconds + settings.eta_pickup_buffer_seconds + drop_travel_sec,
        "distance_km": drop_dist_km,
    }