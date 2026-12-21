from collections.abc import AsyncGenerator
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import NullPool

from app.core.config import get_settings


class Base(DeclarativeBase):
    pass


def _build_async_db_config(raw_url: str) -> tuple[str, dict]:
    parsed = urlparse(raw_url)
    scheme = parsed.scheme
    if scheme in ("postgres", "postgresql"):
        scheme = "postgresql+asyncpg"

    query_pairs = dict(parse_qsl(parsed.query, keep_blank_values=True))
    connect_args: dict = {}

    sslmode = query_pairs.pop("sslmode", None)
    query_pairs.pop("channel_binding", None)  

    hostname = (parsed.hostname or "").lower()
    if sslmode in ("require", "verify-ca", "verify-full") or (
        hostname and hostname not in ("localhost", "127.0.0.1", "postgres", "db")
        and sslmode != "disable"
    ):
        connect_args["ssl"] = "require"

    
    if "-pooler" in hostname or query_pairs.pop("pgbouncer", None) == "true":
        connect_args["statement_cache_size"] = 0

    clean_url = urlunparse(
        parsed._replace(scheme=scheme, query=urlencode(query_pairs))
    )
    return clean_url, connect_args


settings = get_settings()
_db_url, _connect_args = _build_async_db_config(settings.database_url)

engine_kwargs: dict = {
    "connect_args": _connect_args,
    "echo": False,
}
if settings.db_use_null_pool:
    engine_kwargs["poolclass"] = NullPool
else:
    engine_kwargs.update(
        {
            "pool_pre_ping": True,
            "pool_size": 5,
            "max_overflow": 5,
        }
    )

engine = create_async_engine(_db_url, **engine_kwargs)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise