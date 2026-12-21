import uuid
from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, EmailStr, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.errors import AppError
from app.core.security import (
    AuthUser,
    create_access_token,
    get_current_user,
    hash_password,
    verify_password,
)
from app.models.entities import Restaurant, Rider, User, UserRole

router = APIRouter(prefix="/api/auth", tags=["Auth"])


class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    role: UserRole = UserRole.CUSTOMER
    name: str | None = Field(default=None, max_length=255)
    lat: float | None = Field(default=28.6692, ge=-90, le=90)
    lng: float | None = Field(default=77.4538, ge=-180, le=180)
    capacity: int = Field(default=2, ge=1, le=20)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user_id: str
    actor_id: str
    role: str


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(body: RegisterRequest, db: AsyncSession = Depends(get_db)):
    existing = await db.execute(select(User).where(User.email == body.email.lower()))
    if existing.scalar_one_or_none():
        raise AppError(409, "EMAIL_EXISTS", "An account with this email already exists.")

    user = User(
        id=uuid.uuid4(),
        email=body.email.lower(),
        password_hash=hash_password(body.password),
        role=body.role,
    )
    db.add(user)
    await db.flush()

    actor_id = str(user.id)
    if body.role == UserRole.RIDER:
        rider = Rider(id=uuid.uuid4(), user_id=user.id, capacity=body.capacity)
        db.add(rider)
        actor_id = str(rider.id)
    elif body.role == UserRole.RESTAURANT:
        restaurant = Restaurant(
            id=uuid.uuid4(),
            owner_id=user.id,
            name=body.name or "Tomato Partner Kitchen",
            lat=body.lat or 28.6692,
            lng=body.lng or 77.4538,
        )
        db.add(restaurant)
        actor_id = str(restaurant.id)

    await db.commit()
    token = create_access_token(user_id=str(user.id), role=user.role.value, actor_id=actor_id)
    return AuthResponse(
        access_token=token, user_id=str(user.id), actor_id=actor_id, role=user.role.value
    )


@router.post("/login", response_model=AuthResponse)
async def login(body: LoginRequest, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(User).where(User.email == body.email.lower()))
    user = result.scalar_one_or_none()
    if not user or not verify_password(body.password, user.password_hash):
        raise AppError(401, "INVALID_CREDENTIALS", "Incorrect email or password.")

    actor_id = str(user.id)
    if user.role == UserRole.RIDER:
        rider_res = await db.execute(select(Rider.id).where(Rider.user_id == user.id))
        if rid := rider_res.scalar_one_or_none():
            actor_id = str(rid)
    elif user.role == UserRole.RESTAURANT:
        rest_res = await db.execute(
            select(Restaurant.id).where(Restaurant.owner_id == user.id).limit(1)
        )
        if rest_id := rest_res.scalar_one_or_none():
            actor_id = str(rest_id)

    token = create_access_token(user_id=str(user.id), role=user.role.value, actor_id=actor_id)
    return AuthResponse(
        access_token=token, user_id=str(user.id), actor_id=actor_id, role=user.role.value
    )


@router.get("/me")
async def get_me(user: AuthUser = Depends(get_current_user)):
    return {"user_id": user.user_id, "actor_id": user.actor_id, "role": user.role}