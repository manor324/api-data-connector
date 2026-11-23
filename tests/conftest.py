"""Shared pytest fixtures and deterministic sample data."""

from __future__ import annotations

import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pytest
from sqlalchemy import create_engine

from connector.db.repository import DatabaseRepository


@pytest.fixture
def temp_db_path(tmp_path: Path) -> str:
    db_file = tmp_path / "test_connector.db"
    return f"sqlite:///{db_file}"


@pytest.fixture
def repository(temp_db_path: str) -> DatabaseRepository:
    repo = DatabaseRepository(temp_db_path)
    repo.create_tables()
    return repo


@pytest.fixture
def sample_issue_raw() -> Dict[str, Any]:
    return {
        "id": 1001,
        "number": 42,
        "title": "Fix connection pool leak",
        "state": "open",
        "user": {
            "id": 99,
            "login": "octocat",
            "html_url": "https://github.com/octocat",
            "type": "User",
        },
        "labels": [
            {"id": 1, "name": "bug", "color": "d73a4a", "description": "Bug fix"},
            {"id": 2, "name": "backend", "color": "0075ca", "description": "Backend engine"},
        ],
        "comments": 3,
        "created_at": "2026-01-10T10:00:00Z",
        "updated_at": "2026-01-11T12:30:00Z",
        "closed_at": None,
        "html_url": "https://github.com/psf/requests/issues/42",
        "body": "Detailed description of the connection leak issue.",
        "pull_request": None,
    }


@pytest.fixture
def sample_pr_raw() -> Dict[str, Any]:
    return {
        "id": 1002,
        "number": 43,
        "title": "Add retry handler with jitter",
        "state": "closed",
        "user": {
            "id": 101,
            "login": "monalisa",
            "html_url": "https://github.com/monalisa",
            "type": "User",
        },
        "labels": [
            {"id": 3, "name": "enhancement", "color": "a2eeef", "description": "New feature"},
        ],
        "comments": 5,
        "created_at": "2026-01-12T08:00:00Z",
        "updated_at": "2026-01-13T09:15:00Z",
        "closed_at": "2026-01-13T09:15:00Z",
        "html_url": "https://github.com/psf/requests/pull/43",
        "body": "Implements full jitter retry backoff.",
        "pull_request": {
            "url": "https://api.github.com/repos/psf/requests/pulls/43",
            "html_url": "https://github.com/psf/requests/pull/43",
        },
    }


@pytest.fixture
def sample_malformed_issue() -> Dict[str, Any]:
    return {
        "id": 1003,
        # Missing required 'number'
        "title": "Malformed item",
        "state": "open",
        # Invalid date format
        "created_at": "invalid-date",
        "updated_at": "invalid-date",
        "html_url": "https://github.com/psf/requests/issues/1003",
    }
