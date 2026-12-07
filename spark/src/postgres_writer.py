"""Idempotent PostgreSQL batch writer for Spark Structured Streaming foreachBatch."""

import logging
from typing import Any, List, Tuple

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

try:
    from env_config import get_postgres_config
except ImportError:
    from spark.src.env_config import get_postgres_config

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 5000

UPSERT_ACCIDENTS_SQL = """
INSERT INTO accidents (
    event_id,
    event_date,
    event_time,
    country,
    location,
    latitude,
    longitude,
    aircraft_make,
    aircraft_model,
    injury_severity,
    fatal_injuries,
    serious_injuries,
    minor_injuries,
    updated_at
)
VALUES %s
ON CONFLICT (event_id) DO UPDATE SET
    event_date = EXCLUDED.event_date,
    event_time = EXCLUDED.event_time,
    country = EXCLUDED.country,
    location = EXCLUDED.location,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    aircraft_make = EXCLUDED.aircraft_make,
    aircraft_model = EXCLUDED.aircraft_model,
    injury_severity = EXCLUDED.injury_severity,
    fatal_injuries = EXCLUDED.fatal_injuries,
    serious_injuries = EXCLUDED.serious_injuries,
    minor_injuries = EXCLUDED.minor_injuries,
    updated_at = CURRENT_TIMESTAMP;
"""


def _non_negative_or_zero(value: Any) -> int:
    """Return non-negative integer count, defaulting missing or negative to 0."""
    if value is None:
        return 0
    return max(0, int(value))


def row_to_tuple(row: Any) -> Tuple[Any, ...]:
    """Convert a Spark Row into a tuple ordered for UPSERT_ACCIDENTS_SQL."""
    return (
        row.event_id,
        row.event_date,
        row.event_time,
        row.country,
        row.location,
        row.latitude,
        row.longitude,
        row.aircraft_make,
        row.aircraft_model,
        row.injury_severity,
        _non_negative_or_zero(row.fatal_injuries),
        _non_negative_or_zero(row.serious_injuries),
        _non_negative_or_zero(row.minor_injuries),
    )


def write_to_postgres(
    batch_df: DataFrame,
    batch_id: int,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> int:
    """Persist a Spark micro-batch into PostgreSQL using idempotent UPSERT."""
    # Deduplicate within the same micro-batch by event_id to avoid
    # PostgreSQL "ON CONFLICT DO UPDATE command cannot affect row a second time".
    deduped_rows = batch_df.dropDuplicates(["event_id"]).collect()
    rows: List[Tuple[Any, ...]] = [row_to_tuple(r) for r in deduped_rows]

    if not rows:
        logger.debug("Batch %s is empty; skipping PostgreSQL write.", batch_id)
        return 0

    pg_cfg = get_postgres_config()
    template = (
        "(%s, %s::date, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)"
    )

    conn = None
    try:
        conn = psycopg2.connect(**pg_cfg)
        with conn:
            with conn.cursor() as cur:
                for start in range(0, len(rows), chunk_size):
                    chunk = rows[start : start + chunk_size]
                    execute_values(
                        cur,
                        UPSERT_ACCIDENTS_SQL,
                        chunk,
                        template=template,
                        page_size=1000,
                    )
        logger.info("Batch %s: upserted %d accident record(s).", batch_id, len(rows))
        return len(rows)
    except Exception:
        logger.exception(
            "Batch %s: failed writing %d record(s) to PostgreSQL.", batch_id, len(rows)
        )
        raise
    finally:
        if conn is not None:
            conn.close()
