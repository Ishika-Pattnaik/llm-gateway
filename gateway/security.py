import hashlib
import secrets

from fastapi import Header, HTTPException

from gateway.config import ADMIN_TOKEN

API_KEY_PREFIX = "gw_live_"


def create_api_key() -> tuple[str, str, str]:
    random_part = secrets.token_urlsafe(32)
    api_key = f"{API_KEY_PREFIX}{random_part}"
    key_hash = hash_api_key(api_key)
    key_hint = random_part[:8]
    return api_key, key_hash, key_hint


def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


async def require_admin_token(
    x_admin_token: str | None = Header(default=None),
) -> None:
    if (
        not ADMIN_TOKEN
        or x_admin_token is None
        or not secrets.compare_digest(
            x_admin_token.encode("utf-8"),
            ADMIN_TOKEN.encode("utf-8"),
        )
    ):
        raise HTTPException(status_code=401, detail="Invalid admin token")
