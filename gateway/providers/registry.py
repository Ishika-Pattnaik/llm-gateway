from gateway.config import (
    FAKE_PROVIDER_URL,
    GATEWAY_PROVIDER,
    GATEWAY_PROVIDER_TIMEOUT_SECONDS,
)
from gateway.providers.base import ProviderAdapter
from gateway.providers.fake_provider import FakeProviderAdapter


PROVIDERS: dict[str, ProviderAdapter] = {
    "fake": FakeProviderAdapter(
        base_url=FAKE_PROVIDER_URL,
        timeout_seconds=GATEWAY_PROVIDER_TIMEOUT_SECONDS,
    ),
}


def get_provider_adapter(name: str) -> ProviderAdapter:
    try:
        return PROVIDERS[name]
    except KeyError as exc:
        raise ValueError(f"Unknown gateway provider: {name}") from exc


provider_adapter = get_provider_adapter(GATEWAY_PROVIDER)
