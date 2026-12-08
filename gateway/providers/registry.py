from gateway.config import (
    FAKE_PROVIDER_URL,
    GATEWAY_PROVIDER,
)
from gateway.providers.base import ProviderAdapter
from gateway.providers.fake_provider import FakeProviderAdapter


PROVIDERS: dict[str, ProviderAdapter] = {
    "fake": FakeProviderAdapter(
        base_url=FAKE_PROVIDER_URL,
    ),
}


def get_provider_adapter(name: str) -> ProviderAdapter:
    try:
        return PROVIDERS[name]
    except KeyError as exc:
        raise ValueError(f"Unknown gateway provider: {name}") from exc


provider_adapter = get_provider_adapter(GATEWAY_PROVIDER)
