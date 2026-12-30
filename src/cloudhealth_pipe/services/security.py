"""JWT & API-key authentication, permitted-use RBAC, and Redis/in-memory rate limiting."""

import logging
import math
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol

import jwt
from fastapi import HTTPException, status
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

RoleName = Literal["admin", "ingestor", "clinician", "analyst"]
VALID_ROLES: frozenset[str] = frozenset({"admin", "ingestor", "clinician", "analyst"})
DEFAULT_PERMITTED_USES: tuple[str, ...] = ("treatment", "operations", "quality", "admin")


@dataclass(frozen=True)
class AuthContext:
    """Verified caller identity, RBAC role, site scope, and permitted-use claims."""

    actor_id: str
    role: RoleName
    allowed_sites: tuple[str, ...]
    permitted_uses: tuple[str, ...]
    auth_method: Literal["jwt", "api_key", "local_dev"]

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"

    @property
    def has_wildcard_site(self) -> bool:
        return "*" in self.allowed_sites

    def can_access_site(self, site_id: str) -> bool:
        return self.has_wildcard_site or site_id in self.allowed_sites

    def can_use_for(self, purpose: str) -> bool:
        normalized = purpose.strip().lower()
        return "*" in self.permitted_uses or normalized in self.permitted_uses

    def has_role(self, *roles: str) -> bool:
        return self.role in roles

    def resolve_ingest_site(self, requested_site: str | None) -> str:
        if requested_site:
            return requested_site.strip()
        for site in self.allowed_sites:
            if site != "*":
                return site
        return "default-site"

    def cache_scope_key(self) -> str:
        if self.has_wildcard_site:
            return "all"
        return ",".join(sorted(self.allowed_sites)) or "none"


def issue_access_token(
    *,
    subject: str,
    role: RoleName,
    site_ids: list[str],
    secret_key: str,
    permitted_uses: list[str] | None = None,
    algorithm: str = "HS256",
    expires_minutes: int = 60,
) -> str:
    """Mint a signed HS256 JWT carrying RBAC role, site scope, and permitted-use claims."""
    now = datetime.now(UTC)
    payload = {
        "sub": subject,
        "role": role,
        "site_ids": site_ids,
        "permitted_uses": [u.lower() for u in (permitted_uses or ["treatment", "operations"])],
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=expires_minutes)).timestamp()),
    }
    return jwt.encode(payload, secret_key, algorithm=algorithm)


def parse_api_keys_config(raw: str) -> dict[str, AuthContext]:
    """Parse comma-separated API key definitions into an AuthContext lookup table.

    Format: ``<key>:<actor_id>:<role>:<site1|site2>:<use1|use2>``
    """
    keys: dict[str, AuthContext] = {}
    if not raw.strip():
        return keys

    for entry in raw.split(","):
        cleaned = entry.strip()
        if not cleaned:
            continue
        parts = [p.strip() for p in cleaned.split(":")]
        if len(parts) < 4:
            logger.warning("Skipping malformed API key entry in API_KEYS_CONFIG")
            continue
        api_key, actor_id, role_raw, sites_raw = parts[:4]
        uses_raw = parts[4] if len(parts) >= 5 and parts[4] else "treatment|operations|quality"
        if role_raw not in VALID_ROLES:
            logger.warning("Skipping API key with invalid role '%s'", role_raw)
            continue
        role: RoleName = role_raw  # type: ignore[assignment]
        allowed_sites = tuple(s.strip() for s in sites_raw.split("|") if s.strip())
        permitted_uses = tuple(u.strip().lower() for u in uses_raw.split("|") if u.strip())
        keys[api_key] = AuthContext(
            actor_id=actor_id,
            role=role,
            allowed_sites=allowed_sites or ("default-site",),
            permitted_uses=permitted_uses or ("treatment",),
            auth_method="api_key",
        )
    return keys


class SecurityManager:
    """Validates Bearer JWTs and API keys and enforces optional local-dev bypass."""

    def __init__(
        self,
        *,
        auth_enabled: bool,
        jwt_secret_key: str,
        jwt_algorithm: str = "HS256",
        api_keys_config: str = "",
    ) -> None:
        self._auth_enabled = auth_enabled
        self._jwt_secret = jwt_secret_key
        self._jwt_algorithm = jwt_algorithm
        self._api_keys = parse_api_keys_config(api_keys_config)

    @property
    def auth_enabled(self) -> bool:
        return self._auth_enabled

    def authenticate(
        self,
        *,
        authorization: str | None = None,
        api_key: str | None = None,
        fallback_actor: str | None = None,
    ) -> AuthContext:
        """Authenticate caller via Bearer JWT or X-API-Key, or return local-dev context."""
        if authorization:
            scheme, _, token = authorization.partition(" ")
            if scheme.lower() != "bearer" or not token.strip():
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid Authorization header format. Expected 'Bearer <token>'.",
                )
            return self._decode_jwt(token.strip())

        if api_key:
            ctx = self._api_keys.get(api_key.strip())
            if ctx is None:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid API key.",
                )
            return ctx

        if self._auth_enabled:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Authentication required. Provide Bearer JWT or X-API-Key.",
            )

        return AuthContext(
            actor_id=fallback_actor or "local-dev",
            role="admin",
            allowed_sites=("*",),
            permitted_uses=DEFAULT_PERMITTED_USES,
            auth_method="local_dev",
        )

    def _decode_jwt(self, token: str) -> AuthContext:
        try:
            claims = jwt.decode(
                token,
                self._jwt_secret,
                algorithms=[self._jwt_algorithm],
            )
        except jwt.PyJWTError as exc:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=f"Invalid or expired JWT: {exc}",
            ) from exc

        subject = str(claims.get("sub") or "").strip()
        role_raw = str(claims.get("role") or "").strip()
        if not subject or role_raw not in VALID_ROLES:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="JWT missing valid 'sub' or 'role' claim.",
            )
        role: RoleName = role_raw  # type: ignore[assignment]
        raw_sites = claims.get("site_ids") or ["default-site"]
        raw_uses = claims.get("permitted_uses") or ["treatment"]
        allowed_sites = tuple(str(s) for s in raw_sites) if isinstance(raw_sites, list) else ()
        permitted_uses = (
            tuple(str(u).lower() for u in raw_uses) if isinstance(raw_uses, list) else ()
        )
        return AuthContext(
            actor_id=subject,
            role=role,
            allowed_sites=allowed_sites or ("default-site",),
            permitted_uses=permitted_uses or ("treatment",),
            auth_method="jwt",
        )


@dataclass(frozen=True)
class RateLimitResult:
    """Outcome of a single fixed-window rate-limit check."""

    allowed: bool
    limit: int
    remaining: int
    retry_after_seconds: int


class RateLimiter(Protocol):
    """Protocol for request rate limiting."""

    @property
    def enabled(self) -> bool:
        ...

    async def check(self, key: str) -> RateLimitResult:
        ...

    async def close(self) -> None:
        ...


class NullRateLimiter:
    """No-op rate limiter used when rate limiting is disabled."""

    @property
    def enabled(self) -> bool:
        return False

    async def check(self, key: str) -> RateLimitResult:
        return RateLimitResult(allowed=True, limit=0, remaining=0, retry_after_seconds=0)

    async def close(self) -> None:
        return None


class InMemoryRateLimiter:
    """Fixed-window in-memory rate limiter for local dev and unit tests."""

    def __init__(self, *, requests_per_minute: int = 120, window_seconds: int = 60) -> None:
        self._limit = max(1, requests_per_minute)
        self._window = max(1, window_seconds)
        self._counts: dict[tuple[str, int], int] = {}

    @property
    def enabled(self) -> bool:
        return True

    async def check(self, key: str) -> RateLimitResult:
        now = time.time()
        bucket = int(now // self._window)
        bucket_key = (key, bucket)
        current = self._counts.get(bucket_key, 0) + 1
        self._counts[bucket_key] = current

        retry_after = max(1, int(math.ceil(((bucket + 1) * self._window) - now)))
        remaining = max(0, self._limit - current)
        return RateLimitResult(
            allowed=current <= self._limit,
            limit=self._limit,
            remaining=remaining,
            retry_after_seconds=retry_after,
        )

    async def close(self) -> None:
        self._counts.clear()


class RedisRateLimiter:
    """Distributed fixed-window rate limiter backed by Redis atomic INCR + EXPIRE."""

    def __init__(
        self,
        redis_url: str,
        *,
        requests_per_minute: int = 120,
        window_seconds: int = 60,
    ) -> None:
        self._client: Redis = Redis.from_url(redis_url, decode_responses=True)
        self._limit = max(1, requests_per_minute)
        self._window = max(1, window_seconds)

    @property
    def enabled(self) -> bool:
        return True

    async def check(self, key: str) -> RateLimitResult:
        now = time.time()
        bucket = int(now // self._window)
        redis_key = f"cloudhealth:v1:ratelimit:{key}:{bucket}"
        retry_after = max(1, int(math.ceil(((bucket + 1) * self._window) - now)))
        try:
            current = int(await self._client.incr(redis_key))
            if current == 1:
                await self._client.expire(redis_key, self._window + 5)
            remaining = max(0, self._limit - current)
            return RateLimitResult(
                allowed=current <= self._limit,
                limit=self._limit,
                remaining=remaining,
                retry_after_seconds=retry_after,
            )
        except RedisError as exc:
            logger.warning("Redis rate limiter failed (failing open): %s", exc)
            return RateLimitResult(
                allowed=True,
                limit=self._limit,
                remaining=self._limit,
                retry_after_seconds=0,
            )

    async def close(self) -> None:
        await self._client.aclose()
