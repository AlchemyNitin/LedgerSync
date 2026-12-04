from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql://ledger_user:ledger_pass@localhost:5432/pos_ledger"
    )
    replica_id: str = Field(default="api-1", min_length=1)

    default_offline_card_cap_minor: int = Field(default=5000, ge=0)
    default_store_escrow_budget_minor: int = Field(default=50000, ge=0)

    worker_batch_size: int = Field(default=100, ge=1, le=10000)
    worker_poll_interval_ms: int = Field(default=200, ge=10, le=60000)

    orphan_expiry_hours: int = Field(default=48, ge=1)
    business_day_cutoff_hour: int = Field(default=2, ge=0, le=23)

    db_pool_min_size: int = Field(default=2, ge=1)
    db_pool_max_size: int = Field(default=20, ge=1)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
