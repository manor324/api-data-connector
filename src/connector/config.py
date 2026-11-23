"""Configuration management for the connector."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

from connector.exceptions import ConfigurationError


@dataclass(frozen=True)
class Settings:
    database_url: str
    github_owner: str = "psf"
    github_repo: str = "requests"
    github_token: Optional[str] = None
    page_size: int = 50
    max_pages: int = 0  # 0 means unlimited
    max_retries: int = 4
    backoff_factor: float = 1.5
    overlap_seconds: int = 30
    store_raw_payload: bool = False

    @classmethod
    def from_env(cls, env_path: Optional[Path | str] = None) -> Settings:
        """Load settings from environment variables and optional .env file."""
        if env_path is not None:
            load_dotenv(dotenv_path=env_path)
        else:
            load_dotenv()

        db_url = os.getenv("DATABASE_URL")
        if not db_url:
            # Default to a local SQLite database if DATABASE_URL is not set
            db_url = "sqlite:///connector.db"

        owner = os.getenv("GITHUB_OWNER", "psf").strip()
        repo = os.getenv("GITHUB_REPO", "requests").strip()
        token = os.getenv("GITHUB_TOKEN", "").strip() or None

        def _get_int(key: str, default: int) -> int:
            val = os.getenv(key)
            if val is None or val == "":
                return default
            try:
                return int(val)
            except ValueError:
                raise ConfigurationError(f"Configuration {key} must be an integer, got: {val}")

        def _get_float(key: str, default: float) -> float:
            val = os.getenv(key)
            if val is None or val == "":
                return default
            try:
                return float(val)
            except ValueError:
                raise ConfigurationError(f"Configuration {key} must be a float, got: {val}")

        def _get_bool(key: str, default: bool) -> bool:
            val = os.getenv(key)
            if val is None or val == "":
                return default
            return val.lower() in ("1", "true", "yes", "on")

        page_size = _get_int("CONNECTOR_PAGE_SIZE", 50)
        max_pages = _get_int("CONNECTOR_MAX_PAGES", 0)
        max_retries = _get_int("CONNECTOR_MAX_RETRIES", 4)
        backoff_factor = _get_float("CONNECTOR_BACKOFF_FACTOR", 1.5)
        overlap_seconds = _get_int("CONNECTOR_OVERLAP_SECONDS", 30)
        store_raw_payload = _get_bool("CONNECTOR_STORE_RAW_PAYLOAD", False)

        return cls(
            database_url=db_url,
            github_owner=owner,
            github_repo=repo,
            github_token=token,
            page_size=page_size,
            max_pages=max_pages,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            overlap_seconds=overlap_seconds,
            store_raw_payload=store_raw_payload,
        )
