from __future__ import annotations

import re
from functools import lru_cache

from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

QUEUE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
ACCOUNT_ID_RE = re.compile(r"^\d{12}$")


class Credential(BaseModel):
    """A locally configured SigV4 credential."""

    access_key_id: str = Field(min_length=1)
    secret_access_key: str = Field(min_length=1)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="PQ_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql://postgres:postgres@127.0.0.1:55432/postgres_queue"
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)
    public_url: str = "http://127.0.0.1:8000"
    region: str = "local"
    account_id: str = "000000000000"
    credentials: list[Credential] = Field(default_factory=list)

    db_pool_min_size: int = Field(default=1, ge=0)
    db_pool_max_size: int = Field(default=10, ge=1)
    poll_interval_seconds: float = Field(default=0.25, gt=0)
    maintenance_interval_seconds: float = Field(default=30.0, gt=0)
    maintenance_batch_size: int = Field(default=500, ge=1, le=10_000)
    auth_clock_skew_seconds: int = Field(default=300, ge=0)
    max_request_bytes: int = Field(default=2 * 1024 * 1024, ge=1024)

    admin_enabled: bool = False
    admin_token: str = ""

    @field_validator("public_url")
    @classmethod
    def _normalise_public_url(cls, value: str) -> str:
        value = value.rstrip("/")
        if not value.startswith(("http://", "https://")):
            raise ValueError("public_url must start with http:// or https://")
        return value

    @field_validator("account_id")
    @classmethod
    def _validate_account_id(cls, value: str) -> str:
        if not ACCOUNT_ID_RE.fullmatch(value):
            raise ValueError("account_id must be exactly 12 digits")
        return value

    @field_validator("region")
    @classmethod
    def _validate_region(cls, value: str) -> str:
        if not value or "/" in value:
            raise ValueError("region must be a non-empty name without '/'")
        return value

    @model_validator(mode="after")
    def _validate_settings(self) -> Settings:
        if self.db_pool_min_size > self.db_pool_max_size:
            raise ValueError("db_pool_min_size cannot exceed db_pool_max_size")
        access_keys = [credential.access_key_id for credential in self.credentials]
        if len(access_keys) != len(set(access_keys)):
            raise ValueError("credential access_key_id values must be unique")
        if self.admin_enabled and not self.admin_token.strip():
            raise ValueError("admin_token must be set when admin_enabled is true")
        return self

    @property
    def sqlalchemy_database_url(self) -> str:
        if self.database_url.startswith("postgresql+psycopg://"):
            return self.database_url
        if self.database_url.startswith("postgresql://"):
            return "postgresql+psycopg://" + self.database_url.removeprefix("postgresql://")
        return self.database_url

    def queue_url(self, name: str) -> str:
        return f"{self.public_url}/{self.account_id}/{name}"

    def queue_arn(self, name: str) -> str:
        return f"arn:aws:sqs:{self.region}:{self.account_id}:{name}"


@lru_cache
def get_settings() -> Settings:
    return Settings()
