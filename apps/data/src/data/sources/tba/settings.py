from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class TBASettings(BaseSettings):
    """Read from `TBA_*` environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="TBA_", frozen=True, hide_input_in_errors=True
    )

    api_key: SecretStr
    timeout_s: float = 30.0
    max_retries: int = 4
    backoff_base_s: float = 1.0
    max_retry_wait_s: float = 30.0

    @field_validator("api_key")
    @classmethod
    def _clean_api_key(cls, value: SecretStr) -> SecretStr:
        key = value.get_secret_value().strip()
        if not key or not (key.isascii() and key.isprintable()):
            raise ValueError("must be non-empty printable ASCII")
        return SecretStr(key)
