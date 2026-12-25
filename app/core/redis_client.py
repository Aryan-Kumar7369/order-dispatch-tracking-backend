import redis.asyncio as aioredis

from app.core.config import get_settings


RIDERS_GEO_KEY = "riders:geo"
RIDERS_HEARTBEATS_KEY = "riders:heartbeats"
DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_RETRIES_KEY = "dispatch:retries"
DISPATCH_EXPIRIES_KEY = "dispatch:offer_expiries"


def rider_online_key(rider_id: str) -> str:
    return f"rider:online:{rider_id}"


def rider_meta_key(rider_id: str) -> str:
    return f"rider:meta:{rider_id}"


def rider_db_sync_key(rider_id: str) -> str:
    return f"rider:db_sync:{rider_id}"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def dispatch_tried_key(order_id: str) -> str:
    return f"dispatch:tried:{order_id}"


def order_track_channel(order_id: str) -> str:
    return f"track:order:{order_id}"


_redis_client: aioredis.Redis | None = None


def get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )
    return _redis_client


async def close_redis() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


def order_track_meta_key(order_id: str) -> str:
    return f"order:track_meta:{order_id}"


def create_pubsub_redis() -> aioredis.Redis:
    settings = get_settings()
    return aioredis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=25,
    )