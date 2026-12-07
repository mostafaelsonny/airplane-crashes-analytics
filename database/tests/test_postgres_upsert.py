"""Integration coverage for the production Spark writer against PostgreSQL."""

import os
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg2
import pytest

# Make the repository packages importable when pytest is invoked from CI.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from spark.src.env_config import get_postgres_config
from spark.src.postgres_writer import write_to_postgres


@contextmanager
def _connection():
    connection = psycopg2.connect(**get_postgres_config())
    try:
        with connection:
            yield connection
    finally:
        connection.close()


class BatchRows:
    """Small DataFrame-shaped test double accepted by write_to_postgres."""

    def __init__(self, rows):
        self.rows = rows

    def dropDuplicates(self, _columns):
        return self

    def collect(self):
        return self.rows


def _event(event_id, *, date="2024-01-01", country="Egypt", fatal=0):
    return SimpleNamespace(
        event_id=event_id,
        event_date=date,
        event_time="10:00:00",
        country=country,
        location="Cairo",
        latitude=30.0444,
        longitude=31.2357,
        aircraft_make="Cessna",
        aircraft_model="172",
        injury_severity="Non-Fatal",
        fatal_injuries=fatal,
        serious_injuries=1,
        minor_injuries=2,
    )


@pytest.mark.skipif(
    os.getenv("POSTGRES_INTEGRATION_TESTS") != "1",
    reason="Set POSTGRES_INTEGRATION_TESTS=1 to use a real PostgreSQL instance.",
)
def test_spark_writer_upserts_and_writes_100_rows_without_duplicates():
    prefix = f"S113-{uuid4().hex[:12]}"
    batch_ids = [f"{prefix}-{number:03d}" for number in range(100)]

    try:
        write_to_postgres(
            BatchRows([_event(event_id) for event_id in batch_ids]), batch_id=1301
        )

        with _connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM accidents WHERE event_id LIKE %s",
                    (f"{prefix}-%",),
                )
                assert cursor.fetchone()[0] == 100
                cursor.execute(
                    "SELECT created_at, updated_at FROM accidents WHERE event_id = %s",
                    (batch_ids[0],),
                )
                created_at, first_updated_at = cursor.fetchone()

        time.sleep(0.05)
        write_to_postgres(
            BatchRows(
                [_event(batch_ids[0], date="2024-01-02", country="Updated Country", fatal=3)]
            ),
            batch_id=1302,
        )

        with _connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) FROM accidents WHERE event_id LIKE %s",
                    (f"{prefix}-%",),
                )
                assert cursor.fetchone()[0] == 100
                cursor.execute(
                    """SELECT country, fatal_injuries, created_at, updated_at
                       FROM accidents WHERE event_id = %s""",
                    (batch_ids[0],),
                )
                country, fatal_injuries, replay_created_at, replay_updated_at = cursor.fetchone()

        assert country == "Updated Country"
        assert fatal_injuries == 3
        assert replay_created_at == created_at
        assert replay_updated_at > first_updated_at
        assert replay_updated_at > replay_created_at
    finally:
        with _connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM accidents WHERE event_id LIKE %s",
                    (f"{prefix}-%",),
                )


@pytest.mark.skipif(
    os.getenv("POSTGRES_INTEGRATION_TESTS") != "1",
    reason="Set POSTGRES_INTEGRATION_TESTS=1 to use a real PostgreSQL instance.",
)
def test_postgres_rejects_negative_injury_count():
    config = get_postgres_config()
    event_id = f"S113-{uuid4().hex[:12]}-NEG"

    connection = psycopg2.connect(**config)
    try:
        connection.autocommit = True
        with connection.cursor() as cursor:
            with pytest.raises(psycopg2.errors.CheckViolation):
                cursor.execute(
                    """INSERT INTO accidents (event_id, event_date, country, fatal_injuries)
                       VALUES (%s, DATE '2024-01-01', 'Egypt', -1)""",
                    (event_id,),
                )
    finally:
        connection.close()
