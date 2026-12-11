import math
import os

from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy.engine import URL


GATEWAY_PROVIDER = os.getenv("GATEWAY_PROVIDER", "fake")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")


def _read_timeout(name: str, default: str) -> float:
    try:
        timeout = float(os.getenv(name, default))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc

    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return timeout


CONNECT_TIMEOUT = _read_timeout("CONNECT_TIMEOUT", "5")
TOTAL_TIMEOUT = _read_timeout("TOTAL_TIMEOUT", "45")
FIRST_TOKEN_TIMEOUT = _read_timeout("FIRST_TOKEN_TIMEOUT", "10")
STREAM_IDLE_TIMEOUT = _read_timeout("STREAM_IDLE_TIMEOUT", "15")

try:
    MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
except ValueError as exc:
    raise ValueError("MAX_ATTEMPTS must be an integer") from exc

if MAX_ATTEMPTS < 1:
    raise ValueError("MAX_ATTEMPTS must be at least 1")

BACKOFF_BASE = _read_timeout("BACKOFF_BASE", "0.5")
BACKOFF_MAX = _read_timeout("BACKOFF_MAX", "8")

_provider_key_encryption_secret = os.getenv("PROVIDER_KEY_ENCRYPTION_SECRET")
if (
    _provider_key_encryption_secret is None
    or not _provider_key_encryption_secret.strip()
):
    raise RuntimeError("PROVIDER_KEY_ENCRYPTION_SECRET is required.")

_provider_key_values = [
    value.strip() for value in _provider_key_encryption_secret.split(",")
]
if any(not value for value in _provider_key_values):
    raise RuntimeError(
        "PROVIDER_KEY_ENCRYPTION_SECRET must contain comma-separated Fernet keys."
    )

try:
    PROVIDER_KEY_FERNET = MultiFernet(
        [Fernet(value.encode("ascii")) for value in _provider_key_values]
    )
except (TypeError, ValueError, UnicodeError):
    raise RuntimeError(
        "PROVIDER_KEY_ENCRYPTION_SECRET must contain valid Fernet keys."
    ) from None

FAKE_PROVIDER_URL = os.getenv(
    "FAKE_PROVIDER_URL",
    "http://127.0.0.1:8001",
).rstrip("/")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "127.0.0.1")
POSTGRES_DB = os.getenv("POSTGRES_DB", "llm_gateway")
POSTGRES_USER = os.getenv("POSTGRES_USER", "gateway_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "local_dev_password")

try:
    POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
except ValueError as exc:
    raise ValueError("POSTGRES_PORT must be an integer") from exc

DATABASE_URL = URL.create(
    "postgresql+asyncpg",
    username=POSTGRES_USER,
    password=POSTGRES_PASSWORD,
    host=POSTGRES_HOST,
    port=POSTGRES_PORT,
    database=POSTGRES_DB,
)
