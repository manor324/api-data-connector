"""Tests for CLI command execution."""

import json
from unittest.mock import patch

import pytest

from connector.cli import main


def test_cli_init_db(temp_db_path, capsys):
    with patch.dict("os.environ", {"DATABASE_URL": temp_db_path}):
        exit_code = main(["init-db"])
        assert exit_code == 0
        captured = capsys.readouterr()
        assert "Database schema initialized successfully" in captured.out


def test_cli_status_json(temp_db_path, capsys):
    with patch.dict("os.environ", {"DATABASE_URL": temp_db_path}):
        main(["init-db"])
        capsys.readouterr()  # clear buffer

        exit_code = main(["status", "--json"])
        assert exit_code == 0
        captured = capsys.readouterr()
        data = json.loads(captured.out)
        assert data["source"] == "github"
        assert data["resource"] == "issues"
        assert data["total_records"] == 0


def test_cli_reset_state(temp_db_path, capsys):
    with patch.dict("os.environ", {"DATABASE_URL": temp_db_path}):
        main(["init-db"])
        exit_code = main(["reset-state"])
        assert exit_code == 0
        captured = capsys.readouterr()
        assert "Reset sync state for github/issues" in captured.out
