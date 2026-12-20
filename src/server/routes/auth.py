from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta

import bcrypt
import jwt
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jwt import PyJWTError
from pydantic import BaseModel, ConfigDict
from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from environment import SECRET_KEY
from lib.database import get_database
from lib.models import RevokedRefreshToken, User

ACCESS_TOKEN_EXPIRES_MINUTES = 30
REFRESH_TOKEN_EXPIRES_DAYS = 7
JWT_ALGORITHM = "HS256"
MAX_BCRYPT_PASSWORD_BYTES = 72

router = APIRouter(prefix="/auth", tags=["auth"])

bearer_scheme = HTTPBearer(auto_error=False)


class RegisterRequest(BaseModel):
    email: str
    password: str


class LoginRequest(BaseModel):
    email: str
    password: str


class RefreshRequest(BaseModel):
    refresh_token: str


class LogoutRequest(BaseModel):
    refresh_token: str | None = None


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"


class MessageResponse(BaseModel):
    message: str


class UserResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    email: str
    created_at: datetime


def hash_password(password: str):
    if not password:
        raise ValueError("Password must not be empty.")
    if len(password.encode("utf-8")) > MAX_BCRYPT_PASSWORD_BYTES:
        raise ValueError(f"Password must be at most {MAX_BCRYPT_PASSWORD_BYTES} bytes.")

    return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")


def verify_password(plain_password: str, hashed_password: str):
    if not plain_password or not hashed_password:
        return False

    try:
        return bcrypt.checkpw(
            plain_password.encode("utf-8"), hashed_password.encode("utf-8")
        )
    except ValueError:
        return False


def _create_token(subject: str, token_type: str, expires_delta: timedelta):
    now = datetime.now(UTC)
    payload = {
        "sub": subject,
        "type": token_type,
        "jti": str(uuid.uuid4()),
        "iat": int(now.timestamp()),
        "exp": int((now + expires_delta).timestamp()),
    }
    return jwt.encode(payload, SECRET_KEY.get_secret_value(), algorithm=JWT_ALGORITHM)


def create_access_token(subject: str):
    return _create_token(
        subject=subject,
        token_type="access",
        expires_delta=timedelta(minutes=ACCESS_TOKEN_EXPIRES_MINUTES),
    )


def create_refresh_token(subject: str):
    return _create_token(
        subject=subject,
        token_type="refresh",
        expires_delta=timedelta(days=REFRESH_TOKEN_EXPIRES_DAYS),
    )


def _revocation_hash(token: str, payload: dict[str, object]) -> str:
    identifier = payload.get("jti")
    if isinstance(identifier, str) and identifier:
        key = json.dumps(
            ["jti", payload.get("sub"), payload.get("type"), identifier],
            separators=(",", ":"),
        )
    else:
        # Legacy tokens may have no jti; the signature spelling is not signed.
        key = "legacy:" + token.rsplit(".", 1)[0]
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def decode_token_payload(
    token: str, expected_type: str, database: Session | None = None
):
    try:
        payload = jwt.decode(
            token, SECRET_KEY.get_secret_value(), algorithms=[JWT_ALGORITHM]
        )
    except PyJWTError as error:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token."
        ) from error

    token_type = str(payload.get("type") or "")
    if token_type != expected_type:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token type."
        )

    subject = str(payload.get("sub") or "")
    if not subject:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Token subject is missing."
        )

    if expected_type == "refresh":
        if database is None:
            raise ValueError(
                "A database session is required to validate refresh tokens."
            )
        token_hash = _revocation_hash(token, payload)
        if database.get(RevokedRefreshToken, token_hash) is not None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Refresh token has been revoked.",
            )

    return payload


def decode_token(token: str, expected_type: str, database: Session | None = None):
    payload = decode_token_payload(token, expected_type, database)
    subject = str(payload.get("sub") or "")
    return subject


def _record_revocation(token: str, payload: dict, database: Session) -> bool:
    expires_at = None
    if payload.get("exp") is not None:
        try:
            expires_at = datetime.fromtimestamp(int(payload["exp"]), tz=UTC)
        except (OverflowError, OSError, TypeError, ValueError):
            # Preserve revocation for a legacy token with an unrepresentable expiry.
            pass

    try:
        database.execute(
            delete(RevokedRefreshToken).where(
                RevokedRefreshToken.expires_at <= datetime.now(UTC)
            )
        )
        database.add(
            RevokedRefreshToken(
                token_hash=_revocation_hash(token, payload),
                expires_at=expires_at,
            )
        )
        database.flush()
        if expires_at is not None and expires_at <= datetime.now(UTC):
            database.rollback()
            return False
        database.commit()
    except IntegrityError:
        database.rollback()
        return False
    return expires_at is None or expires_at > datetime.now(UTC)


def revoke_refresh_token(token: str, database: Session) -> bool:
    try:
        payload = decode_token_payload(
            token, expected_type="refresh", database=database
        )
    except HTTPException:
        return False
    return _record_revocation(token, payload, database)


def _normalize_email(email: str):
    return email.strip().lower()


def _uuid_or_raw(value: str):
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return value


def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    database: Session = Depends(get_database),
):
    if credentials is None or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing authorization token.",
        )

    user_id = decode_token(credentials.credentials, expected_type="access")
    user = database.query(User).filter(User.id == _uuid_or_raw(user_id)).first()
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found."
        )

    return user


@router.post(
    "/register", response_model=UserResponse, status_code=status.HTTP_201_CREATED
)
def register(payload: RegisterRequest, database: Session = Depends(get_database)):
    normalized_email = _normalize_email(payload.email)
    if not normalized_email:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Email must not be empty.",
        )
    if not payload.password:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Password must not be empty.",
        )
    if len(payload.password.encode("utf-8")) > MAX_BCRYPT_PASSWORD_BYTES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Password must be at most {MAX_BCRYPT_PASSWORD_BYTES} bytes.",
        )

    existing_user = database.query(User).filter(User.email == normalized_email).first()
    if existing_user is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="Email is already registered."
        )

    try:
        user = User(email=normalized_email, password=hash_password(payload.password))
        database.add(user)
        database.commit()
    except IntegrityError as error:
        database.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail="Email is already registered."
        ) from error
    database.refresh(user)

    return UserResponse(id=str(user.id), email=user.email, created_at=user.created_at)


@router.post("/login", response_model=TokenResponse)
def login(payload: LoginRequest, database: Session = Depends(get_database)):
    normalized_email = _normalize_email(payload.email)
    user = database.query(User).filter(User.email == normalized_email).first()
    if user is None or not verify_password(payload.password, user.password):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid credentials."
        )

    user_id = str(user.id)
    return TokenResponse(
        access_token=create_access_token(subject=user_id),
        refresh_token=create_refresh_token(subject=user_id),
    )


@router.post("/refresh", response_model=TokenResponse)
def refresh(payload: RefreshRequest, database: Session = Depends(get_database)):
    token_payload = decode_token_payload(
        payload.refresh_token, expected_type="refresh", database=database
    )
    user_id = str(token_payload["sub"])
    user = database.query(User).filter(User.id == _uuid_or_raw(user_id)).first()
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found."
        )

    normalized_user_id = str(user.id)
    if not _record_revocation(payload.refresh_token, token_payload, database):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token has been revoked.",
        )
    return TokenResponse(
        access_token=create_access_token(subject=normalized_user_id),
        refresh_token=create_refresh_token(subject=normalized_user_id),
    )


@router.post("/logout", response_model=MessageResponse)
def logout(
    payload: LogoutRequest | None = None, database: Session = Depends(get_database)
):
    if payload is not None and payload.refresh_token:
        revoke_refresh_token(payload.refresh_token, database)
    return MessageResponse(message="Logged out.")


@router.get("/me", response_model=UserResponse)
def me(current_user: User = Depends(get_current_user)):
    return UserResponse(
        id=str(current_user.id),
        email=current_user.email,
        created_at=current_user.created_at,
    )
