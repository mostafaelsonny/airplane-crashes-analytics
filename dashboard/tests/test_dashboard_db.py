"""Unit tests for Sprint 2 dashboard database query helpers."""

import os
import sys
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from dashboard import db  # noqa: E402


def test_get_postgres_config_reads_env(monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DB", "airplane_crashes_db")
    monkeypatch.setenv("POSTGRES_USER", "postgres")
    monkeypatch.setenv("POSTGRES_PASSWORD", "postgres")

    cfg = db.get_postgres_config()
    assert cfg["host"] == "localhost"
    assert cfg["port"] == 5432
    assert cfg["dbname"] == "airplane_crashes_db"


@patch("dashboard.db.psycopg2.connect")
def test_fetch_overview_kpis_maps_row_cleanly(mock_connect):
    now = datetime(2026, 12, 7, 19, 0, tzinfo=timezone.utc)
    mock_cursor = MagicMock()
    mock_cursor.description = [
        ("total_accidents",),
        ("total_fatalities",),
        ("total_injuries",),
        ("countries_represented",),
        ("last_updated",),
    ]
    mock_cursor.fetchall.return_value = [(100, 35, 42, 4, now)]

    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_connect.return_value = mock_conn

    result = db.fetch_overview_kpis()
    assert result["total_accidents"] == 100
    assert result["total_fatalities"] == 35
    assert result["total_injuries"] == 42
    assert result["countries_represented"] == 4
    assert result["last_updated"] == now
    mock_conn.close.assert_called_once()


@patch("dashboard.db.psycopg2.connect")
def test_fetch_recent_accidents_passes_unknown_severity_clause(mock_connect):
    mock_cursor = MagicMock()
    mock_cursor.description = [("event_id",), ("country",)]
    mock_cursor.fetchall.return_value = [("E-1", "Egypt")]

    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_connect.return_value = mock_conn

    df = db.fetch_recent_accidents(limit=10, country="Egypt", severity="Unknown")
    assert len(df) == 1
    executed_sql, params = mock_cursor.execute.call_args[0]
    assert "injury_severity IS NULL" in executed_sql
    assert params == ("Egypt", 10)
