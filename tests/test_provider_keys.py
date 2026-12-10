import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from cryptography.fernet import Fernet, MultiFernet

from gateway import provider_keys
from gateway.provider_keys import (
    ProviderKeyDecryptionError,
    decrypt_key,
    encrypt_key,
    get_provider_key,
)
from gateway.schemas import ProviderKeyListItem, ProviderKeySetResponse


class ProviderKeyServiceTests(unittest.IsolatedAsyncioTestCase):
    def test_encrypt_and_decrypt_and_rotate_keys(self) -> None:
        old_key = Fernet.generate_key()
        new_key = Fernet.generate_key()
        old_token = Fernet(old_key).encrypt(b"provider-secret").decode("ascii")

        with patch.object(
            provider_keys,
            "PROVIDER_KEY_FERNET",
            MultiFernet([Fernet(new_key), Fernet(old_key)]),
        ):
            self.assertEqual(decrypt_key(old_token), "provider-secret")
            new_token = encrypt_key("provider-secret")
            self.assertNotEqual(new_token, "provider-secret")
            self.assertEqual(decrypt_key(new_token), "provider-secret")

    def test_decryption_error_does_not_disclose_ciphertext(self) -> None:
        token = Fernet.generate_key().decode("ascii")

        with self.assertRaises(ProviderKeyDecryptionError) as error:
            decrypt_key(token)

        self.assertNotIn(token, str(error.exception))
        self.assertIsNone(error.exception.__cause__)

    async def test_get_provider_key_returns_none_for_missing_row(self) -> None:
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    scalar_one_or_none=lambda: None,
                )
            )
        )

        self.assertIsNone(await get_provider_key(session, 7, "gemini"))

    async def test_get_provider_key_decrypts_stored_value(self) -> None:
        token = encrypt_key("provider-secret")
        row = SimpleNamespace(encrypted_key=token)
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    scalar_one_or_none=lambda: row,
                )
            )
        )

        self.assertEqual(
            await get_provider_key(session, 7, "gemini"),
            "provider-secret",
        )

    def test_admin_responses_do_not_expose_key_fields(self) -> None:
        self.assertNotIn("api_key", ProviderKeySetResponse.model_fields)
        self.assertNotIn("encrypted_key", ProviderKeySetResponse.model_fields)
        self.assertNotIn("api_key", ProviderKeyListItem.model_fields)
        self.assertNotIn("encrypted_key", ProviderKeyListItem.model_fields)


if __name__ == "__main__":
    unittest.main()
