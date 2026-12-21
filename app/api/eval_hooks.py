import random
import uuid

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.security import UNUSABLE_PASSWORD_MARKER, create_access_token
from app.models.entities import Restaurant, Rider, User, UserRole

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])


class GeoPoint(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=200)
    restaurants: int = Field(default=0, ge=0, le=50)
    customers: int = Field(default=0, ge=0, le=200)
    near: GeoPoint = Field(default_factory=lambda: GeoPoint(lat=28.6692, lng=77.4538))
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActorOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalSimpleActorOut]
    customers: list[EvalSimpleActorOut]


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    body: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
):
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Endpoint not enabled.")

    batch_tag = uuid.uuid4().hex[:8]
    users: list[User] = []
    children: list[Rider | Restaurant] = []
    out_riders: list[EvalRiderOut] = []
    out_restaurants: list[EvalSimpleActorOut] = []
    out_customers: list[EvalSimpleActorOut] = []

    for i in range(body.riders):
        user_id = uuid.uuid4()
        rider_id = uuid.uuid4()
        users.append(
            User(
                id=user_id,
                role=UserRole.RIDER,
                email=f"eval-rider-{batch_tag}-{i}@tomato.test",
                password_hash=UNUSABLE_PASSWORD_MARKER,
            )
        )
        # Keep is_online=False until the rider calls POST /api/riders/:id/location!
        children.append(
            Rider(
                id=rider_id,
                user_id=user_id,
                capacity=body.rider_capacity,
                is_online=False,
            )
        )
        out_riders.append(
            EvalRiderOut(
                id=str(rider_id),
                token=create_access_token(
                    user_id=str(user_id),
                    role=UserRole.RIDER.value,
                    actor_id=str(rider_id),
                ),
                capacity=body.rider_capacity,
            )
        )

    for i in range(body.restaurants):
        user_id = uuid.uuid4()
        rest_id = uuid.uuid4()
        jitter_lat = random.uniform(-0.0025, 0.0025)
        jitter_lng = random.uniform(-0.0025, 0.0025)
        users.append(
            User(
                id=user_id,
                role=UserRole.RESTAURANT,
                email=f"eval-rest-{batch_tag}-{i}@tomato.test",
                password_hash=UNUSABLE_PASSWORD_MARKER,
            )
        )
        children.append(
            Restaurant(
                id=rest_id,
                owner_id=user_id,
                name=f"Eval Kitchen {batch_tag}-{i}",
                lat=body.near.lat + jitter_lat,
                lng=body.near.lng + jitter_lng,
            )
        )
        out_restaurants.append(
            EvalSimpleActorOut(
                id=str(rest_id),
                token=create_access_token(
                    user_id=str(user_id),
                    role=UserRole.RESTAURANT.value,
                    actor_id=str(rest_id),
                ),
            )
        )

    for i in range(body.customers):
        user_id = uuid.uuid4()
        users.append(
            User(
                id=user_id,
                role=UserRole.CUSTOMER,
                email=f"eval-cust-{batch_tag}-{i}@tomato.test",
                password_hash=UNUSABLE_PASSWORD_MARKER,
            )
        )
        out_customers.append(
            EvalSimpleActorOut(
                id=str(user_id),
                token=create_access_token(
                    user_id=str(user_id),
                    role=UserRole.CUSTOMER.value,
                    actor_id=str(user_id),
                ),
            )
        )

    # Flush parents first so Postgres sees every user.id before inserting riders/restaurants
    if users:
        db.add_all(users)
        await db.flush()

    if children:
        db.add_all(children)

    await db.commit()
    return EvalActorsResponse(
        riders=out_riders,
        restaurants=out_restaurants,
        customers=out_customers,
    )