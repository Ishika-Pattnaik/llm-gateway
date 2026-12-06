import os


GATEWAY_PROVIDER = os.getenv("GATEWAY_PROVIDER", "fake")
FAKE_PROVIDER_URL = os.getenv(
    "FAKE_PROVIDER_URL",
    "http://127.0.0.1:8001",
).rstrip("/")

try:
    GATEWAY_PROVIDER_TIMEOUT_SECONDS = float(
        os.getenv("GATEWAY_PROVIDER_TIMEOUT_SECONDS", "5")
    )
except ValueError as exc:
    raise ValueError("GATEWAY_PROVIDER_TIMEOUT_SECONDS must be a number") from exc

if GATEWAY_PROVIDER_TIMEOUT_SECONDS <= 0:
    raise ValueError("GATEWAY_PROVIDER_TIMEOUT_SECONDS must be greater than zero")
