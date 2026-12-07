"""Sprint 2 Spark SQL & Structured Streaming analytics aggregations and Postgres sync."""

import logging
from typing import Dict, List, Tuple

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    count,
    current_timestamp,
    first,
    lit,
    month,
)
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import round as spark_round
from pyspark.sql.functions import sum as spark_sum
from pyspark.sql.functions import to_date, trunc, when, window, year

try:
    from env_config import get_postgres_config
    from schema import ACCIDENT_SCHEMA
except ImportError:
    from spark.src.env_config import get_postgres_config
    from spark.src.schema import ACCIDENT_SCHEMA

logger = logging.getLogger(__name__)

TUMBLING_WINDOW_TYPE = "tumbling_5m"
SLIDING_WINDOW_TYPE = "sliding_10m_2m"

UPSERT_STREAMING_WINDOWS_SQL = """
INSERT INTO crashes_streaming_windows (
    window_type,
    window_start,
    window_end,
    event_count,
    total_fatalities,
    total_injuries,
    updated_at
)
VALUES %s
ON CONFLICT (window_type, window_start, window_end) DO UPDATE SET
    event_count = EXCLUDED.event_count,
    total_fatalities = EXCLUDED.total_fatalities,
    total_injuries = EXCLUDED.total_injuries,
    updated_at = CURRENT_TIMESTAMP;
"""

_ACCIDENTS_SELECT_SQL = """
SELECT
    event_id,
    TO_CHAR(event_date, 'YYYY-MM-DD') AS event_date,
    event_time,
    country,
    location,
    latitude,
    longitude,
    aircraft_make,
    aircraft_model,
    injury_severity,
    COALESCE(fatal_injuries, 0) AS fatal_injuries,
    COALESCE(serious_injuries, 0) AS serious_injuries,
    COALESCE(minor_injuries, 0) AS minor_injuries
FROM accidents;
"""


def _safe_rate(numerator_col, denominator_col):
    """Compute a percentage rounded to 2 decimals, returning 0.0 on zero denominator."""
    return when(
        denominator_col > 0,
        spark_round((numerator_col * lit(100.0)) / denominator_col, 2),
    ).otherwise(lit(0.0))


def _with_injury_flags(df: DataFrame) -> DataFrame:
    """Attach normalized severity flags and non-negative numeric injury columns."""
    return (
        df.withColumn("fatal_cnt", coalesce(col("fatal_injuries"), lit(0)))
        .withColumn("serious_cnt", coalesce(col("serious_injuries"), lit(0)))
        .withColumn("minor_cnt", coalesce(col("minor_injuries"), lit(0)))
        .withColumn("injury_cnt", col("serious_cnt") + col("minor_cnt"))
        .withColumn("is_fatal", when(col("injury_severity") == "Fatal", lit(1)).otherwise(lit(0)))
        .withColumn("is_non_fatal", when(col("injury_severity") == "Non-Fatal", lit(1)).otherwise(lit(0)))
        .withColumn("is_incident", when(col("injury_severity") == "Incident", lit(1)).otherwise(lit(0)))
        .withColumn(
            "is_unknown_sev",
            when(
                col("injury_severity").isNull()
                | (~col("injury_severity").isin("Fatal", "Non-Fatal", "Incident")),
                lit(1),
            ).otherwise(lit(0)),
        )
    )


def compute_country_stats(df: DataFrame) -> DataFrame:
    """Aggregate crash counts, casualties, severity mix, and fatality rate by country."""
    enriched = _with_injury_flags(df)
    grouped = enriched.groupBy("country").agg(
        count("event_id").cast("int").alias("total_crashes"),
        spark_sum("fatal_cnt").cast("int").alias("total_fatalities"),
        spark_sum("serious_cnt").cast("int").alias("total_serious"),
        spark_sum("minor_cnt").cast("int").alias("total_minor"),
        spark_sum("injury_cnt").cast("int").alias("total_injuries"),
        spark_sum("is_fatal").cast("int").alias("fatal_crashes"),
        spark_sum("is_non_fatal").cast("int").alias("non_fatal_crashes"),
        spark_sum("is_incident").cast("int").alias("incident_crashes"),
        spark_sum("is_unknown_sev").cast("int").alias("unknown_severity_crashes"),
    )
    return grouped.withColumn(
        "fatality_rate",
        _safe_rate(col("fatal_crashes"), col("total_crashes")),
    )


def compute_aircraft_stats(df: DataFrame) -> DataFrame:
    """Aggregate crash counts, casualties, and non-fatal rate by aircraft make and model."""
    enriched = (
        _with_injury_flags(df)
        .withColumn(
            "norm_make",
            when(col("aircraft_make").isNull() | (col("aircraft_make") == ""), lit("Unknown"))
            .otherwise(col("aircraft_make")),
        )
        .withColumn(
            "norm_model",
            when(col("aircraft_model").isNull() | (col("aircraft_model") == ""), lit("Unknown"))
            .otherwise(col("aircraft_model")),
        )
    )
    grouped = enriched.groupBy(
        col("norm_make").alias("aircraft_make"),
        col("norm_model").alias("aircraft_model"),
    ).agg(
        count("event_id").cast("int").alias("total_crashes"),
        spark_sum("fatal_cnt").cast("int").alias("total_fatalities"),
        spark_sum("serious_cnt").cast("int").alias("total_serious"),
        spark_sum("minor_cnt").cast("int").alias("total_minor"),
        spark_sum("is_fatal").cast("int").alias("fatal_crashes"),
        spark_sum(col("is_non_fatal") + col("is_incident")).cast("int").alias("survived_crashes"),
        spark_sum(lit(1) - col("is_unknown_sev")).cast("int").alias("known_sev_crashes"),
    )
    return grouped.withColumn(
        "non_fatal_rate",
        _safe_rate(col("survived_crashes"), col("known_sev_crashes")),
    ).drop("survived_crashes", "known_sev_crashes")


def compute_time_stats(df: DataFrame) -> DataFrame:
    """Aggregate crash counts and casualties by event calendar year and month (Event Time)."""
    enriched = _with_injury_flags(df).withColumn(
        "parsed_date",
        to_date(col("event_date"), "yyyy-MM-dd"),
    )
    valid_dates = enriched.filter(col("parsed_date").isNotNull())
    return (
        valid_dates.withColumn("event_year", year(col("parsed_date")).cast("int"))
        .withColumn("event_month", month(col("parsed_date")).cast("int"))
        .withColumn("period_start", trunc(col("parsed_date"), "month"))
        .groupBy("event_year", "event_month", "period_start")
        .agg(
            count("event_id").cast("int").alias("total_crashes"),
            spark_sum("fatal_cnt").cast("int").alias("total_fatalities"),
            spark_sum("injury_cnt").cast("int").alias("total_injuries"),
            spark_sum("is_fatal").cast("int").alias("fatal_crashes"),
        )
    )


def compute_geo_hotspots(df: DataFrame) -> DataFrame:
    """Compute geospatial crash hotspots from records with complete valid coordinates."""
    valid_geo = (
        _with_injury_flags(df)
        .filter(
            col("latitude").isNotNull()
            & col("longitude").isNotNull()
            & col("latitude").between(-90.0, 90.0)
            & col("longitude").between(-180.0, 180.0)
        )
        .withColumn("lat_bucket", spark_round(col("latitude"), 2))
        .withColumn("lon_bucket", spark_round(col("longitude"), 2))
        .withColumn("parsed_date", to_date(col("event_date"), "yyyy-MM-dd"))
    )
    grouped = valid_geo.groupBy("country", "lat_bucket", "lon_bucket").agg(
        first(col("location"), ignorenulls=True).alias("location"),
        count("event_id").cast("int").alias("total_crashes"),
        spark_sum("fatal_cnt").cast("int").alias("total_fatalities"),
        spark_sum("injury_cnt").cast("int").alias("total_injuries"),
        spark_max("parsed_date").alias("latest_event_date"),
    )
    return (
        grouped.withColumn(
            "hotspot_key",
            concat_ws(
                "|",
                col("country"),
                col("lat_bucket").cast("string"),
                col("lon_bucket").cast("string"),
            ),
        )
        .withColumnRenamed("lat_bucket", "latitude")
        .withColumnRenamed("lon_bucket", "longitude")
        .select(
            "hotspot_key",
            "country",
            "location",
            "latitude",
            "longitude",
            "total_crashes",
            "total_fatalities",
            "total_injuries",
            "latest_event_date",
        )
    )


def build_windowed_stream_aggregates(valid_events_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Build Tumbling (5m) and Sliding (10m/2m) Structured Streaming window aggregations."""
    enriched = (
        _with_injury_flags(valid_events_df)
        .withColumn("ingested_at", current_timestamp())
        .withWatermark("ingested_at", "10 minutes")
    )

    def _agg_window(window_expr) -> DataFrame:
        return (
            enriched.groupBy(window_expr.alias("win"))
            .agg(
                count("event_id").cast("int").alias("event_count"),
                spark_sum("fatal_cnt").cast("int").alias("total_fatalities"),
                spark_sum("injury_cnt").cast("int").alias("total_injuries"),
            )
            .select(
                col("win.start").alias("window_start"),
                col("win.end").alias("window_end"),
                "event_count",
                "total_fatalities",
                "total_injuries",
            )
        )

    tumbling_df = _agg_window(window(col("ingested_at"), "5 minutes"))
    sliding_df = _agg_window(window(col("ingested_at"), "10 minutes", "2 minutes"))
    return tumbling_df, sliding_df


def write_window_stats_to_postgres(
    batch_df: DataFrame,
    batch_id: int,
    window_type: str,
) -> None:
    """Upsert Tumbling or Sliding streaming window metrics into PostgreSQL."""
    rows = [
        (
            window_type,
            r.window_start,
            r.window_end,
            int(r.event_count or 0),
            int(r.total_fatalities or 0),
            int(r.total_injuries or 0),
        )
        for r in batch_df.collect()
    ]
    if not rows:
        return

    pg_cfg = get_postgres_config()
    conn = None
    try:
        conn = psycopg2.connect(**pg_cfg)
        with conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    UPSERT_STREAMING_WINDOWS_SQL,
                    rows,
                    template="(%s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)",
                    page_size=500,
                )
        logger.info(
            "Window batch %s (%s): upserted %d window row(s).",
            batch_id,
            window_type,
            len(rows),
        )
    except Exception:
        logger.exception("Window batch %s (%s): failed writing to PostgreSQL.", batch_id, window_type)
        raise
    finally:
        if conn is not None:
            conn.close()


def _collect_country_rows(df: DataFrame) -> List[Tuple]:
    return [
        (
            r.country,
            int(r.total_crashes),
            int(r.total_fatalities),
            int(r.total_serious),
            int(r.total_minor),
            int(r.total_injuries),
            int(r.fatal_crashes),
            int(r.non_fatal_crashes),
            int(r.incident_crashes),
            int(r.unknown_severity_crashes),
            float(r.fatality_rate),
        )
        for r in df.collect()
    ]


def _collect_aircraft_rows(df: DataFrame) -> List[Tuple]:
    return [
        (
            r.aircraft_make,
            r.aircraft_model,
            int(r.total_crashes),
            int(r.total_fatalities),
            int(r.total_serious),
            int(r.total_minor),
            int(r.fatal_crashes),
            float(r.non_fatal_rate),
        )
        for r in df.collect()
    ]


def _collect_time_rows(df: DataFrame) -> List[Tuple]:
    return [
        (
            int(r.event_year),
            int(r.event_month),
            r.period_start,
            int(r.total_crashes),
            int(r.total_fatalities),
            int(r.total_injuries),
            int(r.fatal_crashes),
        )
        for r in df.collect()
    ]


def _collect_geo_rows(df: DataFrame) -> List[Tuple]:
    return [
        (
            r.hotspot_key,
            r.country,
            r.location,
            float(r.latitude),
            float(r.longitude),
            int(r.total_crashes),
            int(r.total_fatalities),
            int(r.total_injuries),
            r.latest_event_date,
        )
        for r in df.collect()
    ]


def refresh_analytics_tables(spark: SparkSession) -> Dict[str, int]:
    """Recompute all Spark analytical summary tables from deduplicated PostgreSQL accidents."""
    pg_cfg = get_postgres_config()
    conn = None
    try:
        conn = psycopg2.connect(**pg_cfg)
        with conn.cursor() as cur:
            cur.execute(_ACCIDENTS_SELECT_SQL)
            raw_rows = cur.fetchall()

        accidents_df = spark.createDataFrame(raw_rows, schema=ACCIDENT_SCHEMA)
        country_rows = _collect_country_rows(compute_country_stats(accidents_df))
        aircraft_rows = _collect_aircraft_rows(compute_aircraft_stats(accidents_df))
        time_rows = _collect_time_rows(compute_time_stats(accidents_df))
        geo_rows = _collect_geo_rows(compute_geo_hotspots(accidents_df))

        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "TRUNCATE TABLE crashes_by_country, crashes_by_aircraft, "
                    "crashes_by_time, crashes_geo_hotspots;"
                )
                if country_rows:
                    execute_values(
                        cur,
                        """INSERT INTO crashes_by_country (
                            country, total_crashes, total_fatalities, total_serious,
                            total_minor, total_injuries, fatal_crashes, non_fatal_crashes,
                            incident_crashes, unknown_severity_crashes, fatality_rate
                        ) VALUES %s""",
                        country_rows,
                        page_size=1000,
                    )
                if aircraft_rows:
                    execute_values(
                        cur,
                        """INSERT INTO crashes_by_aircraft (
                            aircraft_make, aircraft_model, total_crashes, total_fatalities,
                            total_serious, total_minor, fatal_crashes, non_fatal_rate
                        ) VALUES %s""",
                        aircraft_rows,
                        page_size=1000,
                    )
                if time_rows:
                    execute_values(
                        cur,
                        """INSERT INTO crashes_by_time (
                            event_year, event_month, period_start, total_crashes,
                            total_fatalities, total_injuries, fatal_crashes
                        ) VALUES %s""",
                        time_rows,
                        page_size=1000,
                    )
                if geo_rows:
                    execute_values(
                        cur,
                        """INSERT INTO crashes_geo_hotspots (
                            hotspot_key, country, location, latitude, longitude,
                            total_crashes, total_fatalities, total_injuries, latest_event_date
                        ) VALUES %s""",
                        geo_rows,
                        page_size=1000,
                    )

        counts = {
            "accidents": len(raw_rows),
            "crashes_by_country": len(country_rows),
            "crashes_by_aircraft": len(aircraft_rows),
            "crashes_by_time": len(time_rows),
            "crashes_geo_hotspots": len(geo_rows),
        }
        logger.info("Refreshed Spark analytics tables: %s", counts)
        return counts
    finally:
        if conn is not None:
            conn.close()
