"""Configuration settings for the PulseLake FastAPI serving layer."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables or `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local")
    log_level: str = Field(default="INFO")
    delta_base_path: Path = Field(default=Path("data/delta"))
    cors_origins: str = Field(
        default="http://localhost:8501,http://127.0.0.1:8501,http://localhost:3000"
    )

    ai_provider: str = Field(default="fallback")
    gemini_api_key: str = Field(default="")
    gemini_model: str = Field(default="gemini-2.5-flash")
    openrouter_api_key: str = Field(default="")
    openrouter_model: str = Field(default="openai/gpt-4o-mini")
    ai_timeout_sec: float = Field(default=20.0)

    def cors_origin_list(self) -> list[str]:
        """Parse comma-separated CORS origins."""
        origins = [item.strip() for item in self.cors_origins.split(",") if item.strip()]
        return origins or ["*"]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
