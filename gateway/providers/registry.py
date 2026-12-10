from collections.abc import Callable

from gateway.config import FAKE_PROVIDER_URL
from gateway.providers.base import ProviderAdapter
from gateway.providers.fake_provider import FakeProviderAdapter
from gateway.providers.gemini_provider import GeminiAdapter
from gateway.route_service import ALLOWED_ROUTE_PROVIDERS


_ADAPTER_FACTORIES: dict[str, Callable[[], ProviderAdapter]] = {
    "fake": lambda: FakeProviderAdapter(base_url=FAKE_PROVIDER_URL),
    "gemini": GeminiAdapter,
}


def create_provider_adapters() -> dict[str, ProviderAdapter]:
    try:
        return {
            provider: _ADAPTER_FACTORIES[provider]()
            for provider in ALLOWED_ROUTE_PROVIDERS
        }
    except KeyError as exc:
        raise RuntimeError(
            f"No adapter factory is registered for provider {exc.args[0]!r}."
        ) from exc
