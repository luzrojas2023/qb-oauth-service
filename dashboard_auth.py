"""Private report-center access using separate Supabase email/password accounts."""

import hashlib
import os
import secrets
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

import requests
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field, SecretStr
from starlette.concurrency import run_in_threadpool

router = APIRouter(tags=["report-center-login"])
ASSETS = Path(__file__).parent / "reports" / "dashboard_assets"
ALLOWED_EMAILS = frozenset({"lrojas@irtaero.com", "crivera@irtaero.com"})
PUBLIC_PATHS = frozenset({
    "/health", "/db-health", "/login", "/auth/login", "/auth/logout",
    "/reports/dashboard/assets/dashboard.css",
    "/reports/dashboard/assets/login.js",
    "/reports/dashboard/assets/irt-logo.png",
})
MAX_SESSION_SECONDS = 3600


@dataclass(frozen=True)
class AuthSettings:
    supabase_url: str
    api_key: str = field(repr=False)
    base_url: str

    @classmethod
    def from_env(cls):
        return cls(
            supabase_url=os.getenv("SUPABASE_URL", "").strip().rstrip("/"),
            api_key=os.getenv("SUPABASE_PUBLISHABLE_KEY", "").strip(),
            base_url=os.getenv("DASHBOARD_BASE_URL", "").strip().rstrip("/"),
        )

    @property
    def configured(self):
        provider = urlsplit(self.supabase_url)
        base = urlsplit(self.base_url)
        return bool(
            provider.scheme == "https" and provider.hostname and self.api_key
            and not provider.path and not provider.query and not provider.fragment
            and not provider.username and not provider.password
            and base.hostname and not base.username and not base.password
            and not base.path and not base.query and not base.fragment
            and (base.scheme == "https" or (base.scheme == "http" and base.hostname in {"127.0.0.1", "localhost"}))
        )

    @property
    def secure_cookie(self):
        return urlsplit(self.base_url).scheme != "http"

    @property
    def access_cookie(self):
        return "__Host-irt_reports" if self.secure_cookie else "irt_reports"

    @property
    def csrf_cookie(self):
        return "__Host-irt_reports_csrf" if self.secure_cookie else "irt_reports_csrf"


class AuthUnavailable(Exception):
    pass


class LoginLimiter:
    """Bound local password attempts; Supabase also enforces Auth rate limits."""

    def __init__(self):
        self.attempts = defaultdict(deque)
        self.lock = threading.Lock()

    def allow(self, client_ip):
        now = time.monotonic()
        with self.lock:
            for key in list(self.attempts):
                while self.attempts[key] and now - self.attempts[key][0] >= 900:
                    self.attempts[key].popleft()
                if not self.attempts[key]:
                    del self.attempts[key]
            if client_ip not in self.attempts and len(self.attempts) >= 10000:
                return False
            attempts = self.attempts[client_ip]
            if len(attempts) >= 10:
                return False
            attempts.append(now)
            return True


def verified_user(settings, token):
    """Verify identity with Supabase; never trust a decoded client JWT alone."""
    if not token or len(token) > 8192:
        return None
    try:
        response = requests.get(
            settings.supabase_url + "/auth/v1/user",
            headers={"apikey": settings.api_key, "Authorization": f"Bearer {token}"},
            timeout=15,
        )
        if response.status_code in (401, 403):
            return None
        if response.status_code != 200:
            raise AuthUnavailable()
        user = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise AuthUnavailable() from exc
    if not isinstance(user, dict) or not user.get("id") or not user.get("email_confirmed_at"):
        return None
    email = str(user.get("email", "")).casefold()
    if email not in ALLOWED_EMAILS:
        return None
    return {"id": str(user["id"]), "email": email}


class ReportAccessMiddleware:
    def __init__(self, app, settings):
        self.app = app
        self.settings = settings

    async def __call__(self, scope, receive, send):
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 4401})
            return
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope)
        path = scope.get("path", "")
        if path in PUBLIC_PATHS:
            await self.app(scope, receive, send)
            return

        # Preserve the existing AvSight service integration. Its API key may
        # access invoice-update routes, but never the report-center routes.
        if path.startswith("/updates/invoices/"):
            expected = os.getenv("APP_API_KEY", "")
            supplied = request.headers.get("x-api-key", "")
            if expected and supplied and secrets.compare_digest(expected, supplied):
                await self.app(scope, receive, send)
                return

        user = None
        unavailable = False
        if self.settings.configured:
            try:
                user = await run_in_threadpool(verified_user, self.settings, request.cookies.get(self.settings.access_cookie, ""))
            except AuthUnavailable:
                unavailable = True
        if user:
            scope.setdefault("state", {})["dashboard_user"] = user
            # Financial responses and cookies must never be shared by caches.
            async def no_cache_send(message):
                if message["type"] == "http.response.start":
                    message = dict(message)
                    message["headers"] = [(key, value) for key, value in message.get("headers", []) if key.lower() != b"cache-control"] + [(b"cache-control", b"no-store")]
                await send(message)
            await self.app(scope, receive, no_cache_send)
            return

        headers = {"Cache-Control": "no-store"}
        if unavailable:
            response = JSONResponse({"error": "sign_in_unavailable", "message": "Sign-in is temporarily unavailable. Please try again."}, status_code=503, headers=headers)
        elif path in {"/", "/reports/dashboard", "/reports/dashboard/", "/connect", "/docs", "/redoc"} or "text/html" in request.headers.get("accept", ""):
            response = RedirectResponse("/login", status_code=303, headers=headers)
        elif not self.settings.configured:
            response = JSONResponse({"error": "sign_in_not_configured", "message": "Account sign-in must be configured before reports can be accessed."}, status_code=503, headers=headers)
        else:
            response = JSONResponse({"error": "sign_in_required", "message": "Sign in to access reports."}, status_code=401, headers=headers)
        await response(scope, receive, send)


def configure_auth(app, settings=None):
    settings = settings or AuthSettings.from_env()
    app.state.dashboard_auth = settings
    app.state.login_limiter = LoginLimiter()
    app.include_router(router)
    app.add_middleware(ReportAccessMiddleware, settings=settings)


def same_origin(request, settings):
    return request.headers.get("origin", "") == settings.base_url


def login_page(settings):
    message = "Sign in with your dashboard email and password."
    if not settings.configured:
        message = "Dashboard sign-in setup is required. Contact your administrator before accessing reports."
    html = (ASSETS / "login.html").read_text(encoding="utf-8")
    html = html.replace("{{MESSAGE}}", message).replace("{{DISABLED}}", "" if settings.configured else "disabled")
    for filename in ("dashboard.css", "login.js", "irt-logo.png"):
        version = hashlib.sha256((ASSETS / filename).read_bytes()).hexdigest()[:12]
        url = f"/reports/dashboard/assets/{filename}"
        html = html.replace(url, f"{url}?v={version}")
    return HTMLResponse(html, status_code=200 if settings.configured else 503, headers={"Cache-Control": "no-store"})


@router.get("/login", include_in_schema=False)
def login(request: Request):
    return login_page(request.app.state.dashboard_auth)


class LoginRequest(BaseModel):
    email: str = Field(min_length=1, max_length=254)
    password: SecretStr = Field(min_length=1, max_length=1024)


@router.post("/auth/login", include_in_schema=False)
def sign_in(request: Request, credentials: LoginRequest):
    settings = request.app.state.dashboard_auth
    headers = {"Cache-Control": "no-store"}
    if not settings.configured:
        return JSONResponse({"message": "Dashboard sign-in has not been configured."}, status_code=503, headers=headers)
    if not same_origin(request, settings):
        return JSONResponse({"message": "Please sign in from the dashboard sign-in page."}, status_code=403, headers=headers)
    client_ip = request.client.host if request.client else "unknown"
    if not request.app.state.login_limiter.allow(client_ip):
        return JSONResponse({"message": "Too many sign-in attempts. Please try again in 15 minutes."}, status_code=429, headers={**headers, "Retry-After": "900"})
    email = credentials.email.strip().casefold()
    denied = {"message": "The email or password is incorrect, or this account does not have access."}
    if email not in ALLOWED_EMAILS:
        return JSONResponse(denied, status_code=401, headers=headers)
    try:
        response = requests.post(
            settings.supabase_url + "/auth/v1/token",
            params={"grant_type": "password"},
            headers={"apikey": settings.api_key, "Content-Type": "application/json"},
            json={"email": email, "password": credentials.password.get_secret_value()},
            timeout=15,
        )
        if response.status_code == 429:
            return JSONResponse({"message": "Too many sign-in attempts. Please try again later."}, status_code=429, headers=headers)
        if response.status_code in (400, 401, 403, 422):
            return JSONResponse(denied, status_code=401, headers=headers)
        if response.status_code != 200:
            raise AuthUnavailable()
        payload = response.json()
        if not isinstance(payload, dict):
            raise AuthUnavailable()
        token = payload.get("access_token", "")
        user = verified_user(settings, token)
        if not user or user["email"] != email:
            return JSONResponse(denied, status_code=401, headers=headers)
        lifetime = min(MAX_SESSION_SECONDS, int(payload.get("expires_in", 0)))
        if lifetime <= 0:
            raise AuthUnavailable()
    except (requests.RequestException, ValueError, TypeError, AuthUnavailable):
        return JSONResponse({"message": "Sign-in is temporarily unavailable. Please try again."}, status_code=503, headers=headers)
    result = JSONResponse({"signed_in": True}, headers=headers)
    result.set_cookie(settings.access_cookie, token, max_age=lifetime, secure=settings.secure_cookie, httponly=True, samesite="lax", path="/")
    result.set_cookie(settings.csrf_cookie, secrets.token_urlsafe(32), max_age=lifetime, secure=settings.secure_cookie, httponly=True, samesite="strict", path="/")
    return result


@router.get("/auth/me", include_in_schema=False)
def identity(request: Request):
    settings = request.app.state.dashboard_auth
    return JSONResponse({"email": request.state.dashboard_user["email"], "csrf_token": request.cookies.get(settings.csrf_cookie, "")}, headers={"Cache-Control": "no-store"})


@router.post("/auth/logout", include_in_schema=False)
def sign_out(request: Request):
    settings = request.app.state.dashboard_auth
    csrf_cookie = request.cookies.get(settings.csrf_cookie, "")
    csrf_header = request.headers.get("x-csrf-token", "")
    if not settings.configured or not same_origin(request, settings) or not csrf_cookie or not csrf_header or not secrets.compare_digest(csrf_cookie, csrf_header):
        return JSONResponse({"message": "Invalid sign-out request."}, status_code=403)
    token = request.cookies.get(settings.access_cookie, "")
    if token:
        try:
            requests.post(settings.supabase_url + "/auth/v1/logout", params={"scope": "local"}, headers={"apikey": settings.api_key, "Authorization": f"Bearer {token}"}, timeout=15)
        except requests.RequestException:
            pass  # Always remove the local browser credentials.
    result = JSONResponse({"signed_out": True}, headers={"Cache-Control": "no-store"})
    result.delete_cookie(settings.access_cookie, path="/", secure=settings.secure_cookie, httponly=True, samesite="lax")
    result.delete_cookie(settings.csrf_cookie, path="/", secure=settings.secure_cookie, httponly=True, samesite="strict")
    return result
