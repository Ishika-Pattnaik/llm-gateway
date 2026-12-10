import unittest

from gateway.providers.fake_provider import FakeProviderAdapter
from gateway.providers.gemini_provider import GeminiAdapter
from gateway.providers.registry import create_provider_adapters
from gateway.route_service import ALLOWED_ROUTE_PROVIDERS


class ProviderRegistryTests(unittest.TestCase):
    def test_creates_one_adapter_per_allowed_provider(self) -> None:
        adapters = create_provider_adapters()

        self.assertEqual(set(adapters), set(ALLOWED_ROUTE_PROVIDERS))
        self.assertIsInstance(adapters["fake"], FakeProviderAdapter)
        self.assertIsInstance(adapters["gemini"], GeminiAdapter)

    def test_creates_fresh_adapter_instances(self) -> None:
        first = create_provider_adapters()
        second = create_provider_adapters()

        for provider in ALLOWED_ROUTE_PROVIDERS:
            self.assertIsNot(first[provider], second[provider])


if __name__ == "__main__":
    unittest.main()
