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

    eta_road_factor: float = 1.3
    eta_avg_speed_kmh: float = 22.0
    eta_pickup_buffer_seconds: int = 120
    eta_dispatch_wait_seconds: int = 180
    eta_default_prep_seconds: int = 900
    sse_keepalive_seconds: int = 15
    sse_max_seconds: int = 240 
    tracking_meta_ttl_seconds: int = 7200

    delay_payment_pending_seconds: int = 300
    delay_prep_seconds: int = 1200           
    delay_dispatch_wait_seconds: int = 120  
    delay_offer_timeout_count: int = 2
    delay_pickup_stall_seconds: int = 600    
    delay_transit_multiplier: float = 1.5        
    delay_transit_min_seconds: int = 600         

    llm_api_base_url: str = "https://api.openai.com/v1"
    llm_api_key: str = ""
    llm_model: str = ""
    llm_timeout_seconds: float = 12.0


@lru_cache
def get_settings() -> Settings:
    return Settings()