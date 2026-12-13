# -*- coding: utf-8 -*-
"""Tài khoản và phiên độc lập; không lưu token hoặc mật khẩu thuần."""

import hashlib
import hmac
import os
import re
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, field_validator
from .mongodb import DuplicateKeyError, get_database
from .schemas import ActionResponse, AuthenticationResponse, PublicUser, SessionResponse
from .config import CORS_ORIGINS, ENVIRONMENT

router = APIRouter(prefix="/api/auth", tags=["Authentication"])
COOKIE_MAX_AGE_SEC = 400 * 24 * 3600
SESSION_COOKIE = os.getenv("AGRIPULSE_SESSION_COOKIE", "agripulse_session")
if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", SESSION_COOKIE):
    raise RuntimeError("SESSION_COOKIE_NAME_INVALID")


def active_session_filter(now=None):
    return {"$or": [{"persistent": True}, {"expires_at": {"$gt": now or datetime.now(timezone.utc)}}]}


def utc_date(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def cookie_options(request):
    return {"path": "/api", "httponly": True, "samesite": "lax",
        "secure": ENVIRONMENT!='development' or request.url.scheme == "https" or os.getenv("AGRIPULSE_COOKIE_SECURE", "").lower() == "true"}


def clear_session_cookie(request, response):
    response.delete_cookie(SESSION_COOKIE, **cookie_options(request))
    response.headers["Cache-Control"] = "no-store"


def check_origin(request):
    origin = request.headers.get("origin")
    allowed = set(CORS_ORIGINS) | ({str(request.base_url).rstrip("/")} if ENVIRONMENT=='development' else set())
    if (origin is not None and origin not in allowed) or request.headers.get("sec-fetch-site") == "cross-site":
        raise HTTPException(status_code=403, detail="CSRF_ORIGIN_REJECTED")
    if origin is None and request.headers.get("sec-fetch-site") not in ("same-origin", "same-site"):
        raise HTTPException(status_code=403, detail="CSRF_ORIGIN_REQUIRED")


def csrf_for(token, session):
    return hmac.new(token.encode(), ("csrf:" + session["_id"]).encode(), hashlib.sha256).hexdigest()


def invalid_session(request):
    response = Response()
    clear_session_cookie(request, response)
    raise HTTPException(status_code=401, detail="SESSION_INVALID", headers={"Set-Cookie": response.headers["set-cookie"], "Cache-Control": "no-store"})
_LOGIN_ATTEMPTS = {}
_ATTEMPTS_LOCK = threading.Lock()
_PASSWORD_SLOTS = threading.BoundedSemaphore(2)
_BEARER = HTTPBearer(auto_error=False)


class Registration(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str | None = Field(None, min_length=5, max_length=254)
    username: str = Field(..., min_length=3, max_length=64, pattern=r"^[a-zA-Z0-9_.-]+$")
    password: str = Field(..., min_length=12, max_length=128)

    @field_validator("email")
    @classmethod
    def normalize_email(cls, value):
        if value is None:
            return None
        value = value.strip().lower()
        if value.count("@") != 1 or any(c.isspace() for c in value) or "." not in value.split("@")[1]:
            raise ValueError("Email không hợp lệ.")
        return value


class Login(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(..., min_length=1, max_length=254)
    password: str = Field(..., min_length=1, max_length=128)


class ProfileUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    display_name: str = Field(..., max_length=120)
    phone: str = Field("", max_length=32, pattern=r"^[+0-9 ()-]*$")
    district: str = Field("", max_length=120)


def _password_key(password, salt, n, p):
    if not _PASSWORD_SLOTS.acquire(timeout=5):
        raise HTTPException(status_code=429, detail="AUTH_BUSY", headers={"Retry-After": "5"})
    try:
        return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=8, p=p,
            dklen=64, maxmem=64 * 1024 * 1024)
    finally:
        _PASSWORD_SLOTS.release()


def hash_password(password):
    salt = secrets.token_bytes(16)
    key = _password_key(password, salt, 32768, 3)
    return "scrypt$32768$8$3$" + salt.hex() + "$" + key.hex()


def verify_password(password, encoded):
    if not isinstance(encoded, str):
        return False
    try:
        parts = encoded.split("$")
        if len(parts) == 3 and parts[0] == "scrypt":
            _, salt, digest = parts
            n, p = 16384, 1
        elif len(parts) == 6 and parts[:4] == ["scrypt", "32768", "8", "3"]:
            salt, digest = parts[4:]
            n, p = 32768, 3
        else:
            return False
        if len(salt) != 32 or len(digest) != 128:
            return False
        key = _password_key(password, bytes.fromhex(salt), n, p)
        return hmac.compare_digest(key.hex(), digest)
    except (ValueError, TypeError):
        return False


_DUMMY_HASH = hash_password(secrets.token_urlsafe(32))


def public_user(user):
    return {"id": user["_id"], "email": user.get("email"), "username": user["username"],
        "role": user["role"], "profile": user.get("profile", {})}


def require_user(request: Request, response: Response, credentials: HTTPAuthorizationCredentials = Depends(_BEARER)):
    cookie = request.cookies.get(SESSION_COOKIE)
    token = cookie or (credentials.credentials.strip() if credentials and credentials.scheme.lower() == "bearer" else "")
    if len(token) < 32 or len(token) > 128:
        invalid_session(request)
    digest = hashlib.sha256(token.encode()).hexdigest()
    db = get_database()
    session = db.sessions.find_one({"token_hash": digest, **active_session_filter()})
    user = db.users.find_one({"_id": session["user_id"], "active": True}) if session else None
    request.state.monitor_qa = bool(user and user.get('is_test'))
    if not user or session.get("auth_version", 0) != user.get("auth_version", 0):
        invalid_session(request)
    if cookie and request.headers.get("x-session-user") and request.headers["x-session-user"] != user["_id"]:
        raise HTTPException(status_code=409, detail="SESSION_CHANGED")
    if cookie and request.method not in ("GET", "HEAD", "OPTIONS"):
        check_origin(request)
        if not hmac.compare_digest(request.headers.get("x-csrf-token", ""), csrf_for(token, session)):
            raise HTTPException(status_code=403, detail="CSRF_TOKEN_INVALID")
    if cookie and request.method in ("GET", "HEAD"):
        response.set_cookie(SESSION_COOKIE, token, max_age=COOKIE_MAX_AGE_SEC, **cookie_options(request))
    response.headers["Cache-Control"] = "no-store"
    return user, session


def require_admin(identity=Depends(require_user)):
    user, _ = identity
    if user["role"] != "ADMIN":
        raise HTTPException(status_code=403, detail="Yêu cầu quyền ADMIN.")
    return user["username"]


def throttle_login(request):
    key = hashlib.sha256((request.client.host if request.client else "unknown").encode()).hexdigest()
    now = time.monotonic()
    with _ATTEMPTS_LOCK:
        for expired in [k for k, values in _LOGIN_ATTEMPTS.items() if values[0] + 60 <= now]:
            del _LOGIN_ATTEMPTS[expired]
        if key not in _LOGIN_ATTEMPTS:
            if len(_LOGIN_ATTEMPTS) >= 10000:
                raise HTTPException(status_code=429, detail="Vui lòng thử lại sau.", headers={"Retry-After": "60"})
            _LOGIN_ATTEMPTS[key] = [now, 0]
        state = _LOGIN_ATTEMPTS[key]
        state[1] += 1
        if state[1] > 10:
            raise HTTPException(status_code=429, detail="Quá nhiều yêu cầu đăng nhập.", headers={"Retry-After": "60"})


def authenticate(body, request, response, admin_only=False):
    web = request.headers.get("x-agripulse-client") == "web"
    if web or request.headers.get("origin") or request.headers.get("sec-fetch-site") or request.cookies.get(SESSION_COOKIE):
        check_origin(request)
        if not web:
            raise HTTPException(status_code=403, detail="CSRF_CLIENT_REQUIRED")
    throttle_login(request)
    db = get_database()
    identifier = body.username.strip().lower()
    user = db.users.find_one({"$or": [{"username": identifier}, {"email": identifier}]})
    request.state.monitor_qa = bool(user and user.get('is_test'))
    valid = verify_password(body.password, user["password_hash"] if user else _DUMMY_HASH)
    if not valid or not user or not user["active"] or (admin_only and user["role"] != "ADMIN"):
        raise HTTPException(status_code=401, detail="Sai thông tin đăng nhập.")
    now = datetime.now(timezone.utc)
    token = secrets.token_urlsafe(32)
    session_id = str(uuid4())
    db.sessions.insert_one({"_id": session_id, "user_id": user["_id"],
        "token_hash": hashlib.sha256(token.encode()).hexdigest(),
        "auth_version": user.get("auth_version", 0),
        "created_at": now, "last_activity_at": now, "persistent": True})
    if web:
        old = request.cookies.get(SESSION_COOKIE)
        if old:
            db.sessions.delete_one({"token_hash": hashlib.sha256(old.encode()).hexdigest()})
        response.set_cookie(SESSION_COOKIE, token, max_age=COOKIE_MAX_AGE_SEC, **cookie_options(request))
    db.audit_logs.insert_one({"user_id": user["_id"], "action": "LOGIN", "created_at": now})
    response.headers["Cache-Control"] = "no-store"
    return {"access_token": None if web else token, "token_type": "cookie" if web else "bearer", "username": user["username"],
        "expires_in_sec": COOKIE_MAX_AGE_SEC, "user": public_user(user)}


@router.post("/register", status_code=201, response_model=PublicUser)
def register(body: Registration, request: Request, response: Response):
    throttle_login(request)
    now = datetime.now(timezone.utc)
    user = {"_id": str(uuid4()), "username": body.username.lower(),
        "password_hash": hash_password(body.password), "role": "USER", "active": True,
        "profile": {}, "created_at": now, "updated_at": now}
    if body.email:
        user["email"] = body.email
    try:
        get_database().users.insert_one(user)
    except DuplicateKeyError:
        raise HTTPException(status_code=409, detail="Thông tin tài khoản đã được sử dụng.")
    get_database().audit_logs.insert_one({"user_id": user["_id"], "action": "REGISTER", "created_at": now})
    response.headers["Cache-Control"] = "no-store"
    return public_user(user)


@router.post("/login", response_model=AuthenticationResponse)
def login(body: Login, request: Request, response: Response):
    return authenticate(body, request, response)


@router.get("/me", response_model=PublicUser)
def get_profile(response: Response, identity=Depends(require_user)):
    response.headers["Cache-Control"] = "no-store"
    return public_user(identity[0])


@router.get("/session")
def current_session(request: Request, response: Response, identity=Depends(require_user)):
    user, session = identity
    token = request.cookies.get(SESSION_COOKIE, "")
    response.headers["Cache-Control"] = "no-store"
    return {"user": public_user(user), "csrf_token": csrf_for(token, session) if token else None,
        "expires_at": None if session.get("persistent") else utc_date(session["expires_at"]), "absolute_expires_at": None}


@router.post("/activity")
def session_activity(identity=Depends(require_user)):
    return {"expires_at": None, "absolute_expires_at": None}


@router.patch("/me", response_model=PublicUser)
def update_profile(body: ProfileUpdate, response: Response, identity=Depends(require_user)):
    user, _ = identity
    db = get_database()
    profile = body.model_dump()
    result = db.users.update_one({"_id": user["_id"], "active": True},
        {"$set": {"profile": profile, "updated_at": datetime.now(timezone.utc)}})
    if not result.matched_count:
        raise HTTPException(status_code=401, detail="ACCOUNT_UNAVAILABLE")
    db.audit_logs.insert_one({"user_id": user["_id"], "action": "PROFILE_UPDATE", "created_at": datetime.now(timezone.utc)})
    response.headers["Cache-Control"] = "no-store"
    return public_user({**user, "profile": profile})


@router.post("/logout", response_model=ActionResponse, response_model_exclude_none=True)
def logout(request: Request, response: Response, identity=Depends(require_user)):
    user, session = identity
    get_database().sessions.delete_one({"_id": session["_id"], "user_id": user["_id"]})
    get_database().audit_logs.insert_one({"user_id": user["_id"], "action": "LOGOUT", "created_at": datetime.now(timezone.utc)})
    clear_session_cookie(request, response)
    return {"status": "LOGGED_OUT"}


@router.get("/sessions", response_model=list[SessionResponse])
def list_sessions(identity=Depends(require_user)):
    user, current = identity
    rows = get_database().sessions.find({"user_id": user["_id"], **active_session_filter()},
        {"_id": 1, "created_at": 1, "expires_at": 1, "persistent": 1}).sort("created_at", -1).limit(100)
    return [{"id": row["_id"], "created_at": utc_date(row["created_at"]), "expires_at": None if row.get("persistent") else utc_date(row["expires_at"]),
        "current": row["_id"] == current["_id"]} for row in rows]


@router.delete("/sessions/{session_id}", response_model=ActionResponse, response_model_exclude_none=True)
def revoke_session(session_id: str, request: Request, response: Response, identity=Depends(require_user)):
    result = get_database().sessions.delete_one({"_id": session_id, "user_id": identity[0]["_id"]})
    if not result.deleted_count:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiên.")
    if session_id == identity[1]["_id"]:
        clear_session_cookie(request, response)
    return {"status": "REVOKED"}



class PasswordChange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    current_password: str = Field(..., min_length=1, max_length=128)
    new_password: str = Field(..., min_length=12, max_length=128)


@router.post("/change-password", response_model=ActionResponse, response_model_exclude_none=True)
def change_password(body: PasswordChange, request: Request, response: Response, identity=Depends(require_user)):
    throttle_login(request)
    user, _ = identity
    if not verify_password(body.current_password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="CURRENT_PASSWORD_INVALID")
    if body.current_password == body.new_password:
        raise HTTPException(status_code=422, detail="PASSWORD_UNCHANGED")
    now = datetime.now(timezone.utc)
    db = get_database()
    result = db.users.update_one({"_id": user["_id"], "active": True,
        "password_hash": user["password_hash"]},
        {"$set": {"password_hash": hash_password(body.new_password), "updated_at": now},
            "$inc": {"auth_version": 1}})
    if not result.matched_count:
        raise HTTPException(status_code=409, detail="ACCOUNT_CHANGED")
    db.sessions.delete_many({"user_id": user["_id"]})
    clear_session_cookie(request, response)
    db.audit_logs.insert_one({"user_id": user["_id"], "action": "PASSWORD_CHANGE", "created_at": now})
    return {"status": "PASSWORD_CHANGED", "reauthentication_required": True}


@router.post("/logout-all", response_model=ActionResponse, response_model_exclude_none=True)
def logout_all(request: Request, response: Response, identity=Depends(require_user)):
    user, _ = identity
    db = get_database()
    db.users.update_one({"_id": user["_id"]}, {"$inc": {"auth_version": 1}})
    db.sessions.delete_many({"user_id": user["_id"]})
    clear_session_cookie(request, response)
    db.audit_logs.insert_one({"user_id": user["_id"], "action": "LOGOUT_ALL",
        "created_at": datetime.now(timezone.utc)})
    return {"status": "ALL_SESSIONS_REVOKED"}


def bootstrap_admin():
    # Chỉ dùng khi chủ sở hữu chủ động bật cấu hình; không có mật khẩu mặc định.
    if os.getenv("AGRIPULSE_BOOTSTRAP_ADMIN", "").lower() != "true":
        return None
    try:
        payload = Registration(
            email=os.environ.get("AGRIPULSE_BOOTSTRAP_ADMIN_EMAIL") or None,
            username=os.environ.get("AGRIPULSE_BOOTSTRAP_ADMIN_USERNAME", ""),
            password=os.environ.get("AGRIPULSE_BOOTSTRAP_ADMIN_PASSWORD", ""),
        )
    except ValueError:
        raise RuntimeError("ADMIN_BOOTSTRAP_CONFIG_INVALID") from None
    db = get_database()
    if db.users.find_one({"role": "ADMIN"}, {"_id": 1}):
        return None
    now = datetime.now(timezone.utc)
    user = {"_id": "bootstrap-admin", "username": payload.username.lower(),
        "password_hash": hash_password(payload.password), "role": "ADMIN", "active": True,
        "profile": {}, "created_at": now, "updated_at": now}
    if payload.email:
        user["email"] = payload.email
    # ID cố định và $setOnInsert bảo vệ khi hai worker khởi động cùng lúc.
    result = db.users.update_one({"_id": user["_id"]}, {"$setOnInsert": user}, upsert=True)
    if result.upserted_id:
        db.audit_logs.insert_one({"user_id": user["_id"], "action": "BOOTSTRAP_ADMIN", "created_at": now})
    return result.upserted_id
