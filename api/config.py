"""Configuration settings and stdlib runtime metrics for PulseLake API."""

from __future__ import annotations

import ctypes
import os
import re
import sys
from functools import lru_cache
from pathlib import Path

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

REMOTE_URI_PREFIXES: tuple[str, ...] = ("s3://", "s3a://", "abfs://", "gs://")
MEMORY_LIMIT_RE = re.compile(r"^\d+(?:KB|MB|GB|KiB|MiB|GiB)$", re.IGNORECASE)


def clean_env_str(value: str | Path) -> str:
    """Strip surrounding whitespace and accidental quotes from env values."""
    return str(value).strip().strip("'\"").strip()


def is_remote_uri(location: str | Path) -> bool:
    """Return True when `location` points to cloud object storage (e.g. s3://)."""
    return clean_env_str(location).lower().startswith(REMOTE_URI_PREFIXES)


def join_lakehouse_path(base: str | Path, *parts: str) -> str:
    """Join table path segments cleanly for both local filesystems and S3 URIs."""
    base_str = clean_env_str(base)
    if is_remote_uri(base_str):
        cleaned = "/".join(part.strip("/") for part in parts if part)
        return f"{base_str.rstrip('/')}/{cleaned}" if cleaned else base_str.rstrip("/")
    return str(Path(base_str).joinpath(*parts))


def get_process_rss_mb() -> float:
    """Return current process RSS memory usage in MB using Python stdlib only."""
    if sys.platform.startswith("linux"):
        proc_status = Path("/proc/self/status")
        if proc_status.is_file():
            for line in proc_status.read_text(encoding="utf-8").splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        return round(int(parts[1]) / 1024.0, 2)

    if sys.platform == "win32":
        try:
            class _ProcessMemoryCounters(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.c_ulong),
                    ("PageFaultCount", ctypes.c_ulong),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.GetCurrentProcess.restype = ctypes.c_void_p
            kernel32.K32GetProcessMemoryInfo.argtypes = [
                ctypes.c_void_p,
                ctypes.POINTER(_ProcessMemoryCounters),
                ctypes.c_ulong,
            ]
            kernel32.K32GetProcessMemoryInfo.restype = ctypes.c_int

            counters = _ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            handle = kernel32.GetCurrentProcess()
            if kernel32.K32GetProcessMemoryInfo(
                handle,
                ctypes.byref(counters),
                counters.cb,
            ):
                return round(counters.WorkingSetSize / (1024.0 * 1024.0), 2)
        except Exception:
            return 0.0

    if os.name == "posix":
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        divisor = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
        return round(usage / divisor, 2)

    return 0.0


class Settings(BaseSettings):
    """Application settings loaded from environment variables or `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    env: str = Field(
        default="development",
        validation_alias=AliasChoices("ENV", "APP_ENV", "env"),
    )
    log_level: str = Field(default="INFO")
    delta_base_path: str = Field(
        default="data/delta",
        validation_alias=AliasChoices("DELTA_BASE_PATH", "delta_base_path"),
    )
    allowed_origins: str = Field(
        default="",
        validation_alias=AliasChoices("ALLOWED_ORIGINS", "CORS_ORIGINS", "allowed_origins"),
    )

    # DuckDB 512MB Render free-tier safeguards
    duckdb_memory_limit: str = Field(default="256MB")
    duckdb_threads: int = Field(default=2, ge=1, le=16)
    duckdb_preserve_insertion_order: bool = Field(default=False)

    # S3-compatible object storage credentials (AWS S3 / Cloudflare R2 / Supabase Storage)
    aws_access_key_id: str = Field(default="")
    aws_secret_access_key: str = Field(default="")
    aws_endpoint_url: str = Field(default="")
    aws_region: str = Field(default="eu-west-2")
    aws_virtual_hosted_style_request: bool = Field(default=False)
    aws_allow_http: bool = Field(default=False)

    # AI Analytics Copilot
    ai_provider: str = Field(default="fallback")
    gemini_api_key: str = Field(default="")
    gemini_model: str = Field(default="gemini-2.5-flash")
    openrouter_api_key: str = Field(default="")
    openrouter_model: str = Field(default="openai/gpt-4o-mini")
    ai_timeout_sec: float = Field(default=20.0)

    @field_validator("delta_base_path", mode="before")
    @classmethod
    def _coerce_delta_base_path(cls, value: str | Path) -> str:
        return clean_env_str(value)

    @field_validator("duckdb_memory_limit")
    @classmethod
    def _validate_memory_limit(cls, value: str) -> str:
        cleaned = clean_env_str(value)
        if not MEMORY_LIMIT_RE.match(cleaned):
            raise ValueError(
                f"Invalid DUCKDB_MEMORY_LIMIT '{value}'. Expected e.g. '256MB' or '1GB'."
            )
        return cleaned

    def cors_origin_list(self) -> list[str]:
        """Parse ALLOWED_ORIGINS; allow '*' only when ENV=development and unset."""
        origins = [
            clean_env_str(item)
            for item in self.allowed_origins.split(",")
            if clean_env_str(item)
        ]
        if origins:
            return origins
        if self.env.strip().lower() == "development":
            return ["*"]
        return []

    def s3_storage_options(self) -> dict[str, str]:
        """Build sanitized deltalake storage_options when DELTA_BASE_PATH is s3://."""
        if not clean_env_str(self.delta_base_path).lower().startswith("s3://"):
            return {}

        options: dict[str, str] = {
            "AWS_REGION": clean_env_str(self.aws_region) or "eu-west-2",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": (
                "true" if self.aws_virtual_hosted_style_request else "false"
            ),
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }
        if access_key := clean_env_str(self.aws_access_key_id):
            options["AWS_ACCESS_KEY_ID"] = access_key
        if secret_key := clean_env_str(self.aws_secret_access_key):
            options["AWS_SECRET_ACCESS_KEY"] = secret_key
        endpoint = clean_env_str(self.aws_endpoint_url).rstrip("/")
        if endpoint:
            options["AWS_ENDPOINT_URL"] = endpoint
        if self.aws_allow_http or endpoint.lower().startswith("http://"):
            options["AWS_ALLOW_HTTP"] = "true"
        return options


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
