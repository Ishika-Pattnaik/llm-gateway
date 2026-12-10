from cryptography.fernet import InvalidToken
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from gateway.config import PROVIDER_KEY_FERNET
from gateway.models import ProviderKey


class ProviderKeyDecryptionError(RuntimeError):
    pass


class ProviderKeyEncryptionError(RuntimeError):
    pass


def encrypt_key(plain: str) -> str:
    try:
        return PROVIDER_KEY_FERNET.encrypt(plain.encode("utf-8")).decode("ascii")
    except (TypeError, UnicodeError, ValueError):
        raise ProviderKeyEncryptionError(
            "Provider key could not be encrypted."
        ) from None


def decrypt_key(token: str) -> str:
    try:
        decrypted = PROVIDER_KEY_FERNET.decrypt(token.encode("ascii"))
        return decrypted.decode("utf-8")
    except (InvalidToken, TypeError, UnicodeError, ValueError):
        raise ProviderKeyDecryptionError(
            "Stored provider key could not be decrypted. "
            "Check the configured Fernet keys."
        ) from None


async def get_provider_key(
    session: AsyncSession,
    team_id: int,
    provider: str,
) -> str | None:
    result = await session.execute(
        select(ProviderKey).where(
            ProviderKey.team_id == team_id,
            ProviderKey.provider == provider,
        )
    )
    provider_key = result.scalar_one_or_none()
    if provider_key is None:
        return None
    return decrypt_key(provider_key.encrypted_key)
