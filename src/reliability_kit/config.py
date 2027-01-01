"""Settings, read from environment variables that start with RKIT_."""

from functools import lru_cache
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, PositiveFloat, PositiveInt, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Route(BaseModel):
    """One n8n webhook that events are delivered to."""

    url: str
    timeout_seconds: PositiveFloat = 30
    max_attempts: PositiveInt = 10
    # Dotted path to the event's own id in the body, used when the sender sets no Idempotency-Key.
    key_path: str | None = None
    # Sent with every delivery, for example the value the Webhook node's Header Auth expects.
    headers: dict[str, SecretStr] = {}

    @field_validator("url")
    @classmethod
    def http_only(cls, value: str) -> str:
        if urlsplit(value).scheme not in {"http", "https"}:
            raise ValueError("route url must start with http:// or https://")
        return value


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RKIT_", env_file=".env", extra="ignore")

    database_url: SecretStr
    # Three tokens, so that a leaked one opens as little as possible.
    ingest_token: SecretStr = Field(min_length=16)  # senders: add events
    workflow_token: SecretStr = Field(min_length=16)  # n8n: claim steps, report failures
    admin_token: SecretStr = Field(min_length=16)  # people: read events, replay, resolve, metrics
    routes: dict[str, Route] = Field(min_length=1)

    backoff_base_seconds: PositiveFloat = 2
    backoff_cap_seconds: PositiveFloat = 300
    worker_concurrency: PositiveInt = 4
    poll_seconds: PositiveFloat = 0.5
    max_body_bytes: PositiveInt = 1_000_000

    alert_webhook_url: SecretStr | None = None
    # At most one alert per route and cause in this window, so an outage sends one message, not hundreds.
    alert_cooldown_seconds: PositiveInt = 900


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
