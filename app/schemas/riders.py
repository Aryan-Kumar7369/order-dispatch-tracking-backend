from pydantic import BaseModel, Field


class LocationPingRequest(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    speed_kmh: float | None = Field(default=None, ge=0, le=200)
    heading: float | None = Field(default=None, ge=0, le=360)


class LocationPingResponse(BaseModel):
    rider_id: str
    lat: float
    lng: float
    is_online: bool
    offline_after_seconds: int
    synced_to_db: bool


class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]