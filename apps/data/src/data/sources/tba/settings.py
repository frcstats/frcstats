from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class TBASettings(BaseSettings):
    """Read from `TBA_*` environment variables."""

    model_config = SettingsConfigDict(env_prefix="TBA_", frozen=True)

    api_key: SecretStr
    timeout_s: float = 30.0
    max_retries: int = 4
    backoff_base_s: float = 1.0
    max_retry_wait_s: float = 30.0
