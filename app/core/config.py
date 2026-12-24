from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Delivery API"
    environment: str = "development"

    database_url: str
    db_use_null_pool: bool = False
    auto_create_tables: bool = True

    redis_url: str = "redis://localhost:6379/0"

    dispatch_mode: str = "qstash"  
    dispatch_radius_km: float = 10.0
    dispatch_max_retries: int = 6
    location_db_sync_seconds: int = 15

    public_base_url: str = ""
    qstash_url: str = "https://qstash.upstash.io"
    qstash_token: str = ""
    qstash_current_signing_key: str = ""
    qstash_next_signing_key: str = ""

    jwt_secret: str
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    enable_eval_hooks: bool = False
    payment_webhook_secret: str = "dev_only_secret"
    webhook_tolerance_seconds: int = 300

    offer_ttl_seconds: int = 30
    rider_offline_seconds: int = 60


@lru_cache
def get_settings() -> Settings:
    return Settings()