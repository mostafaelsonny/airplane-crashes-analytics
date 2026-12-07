"""Unit tests for Sprint 2 Spark analytics aggregations and window operations."""

import os
import sys

import pytest
from pyspark.sql import SparkSession

SPARK_SRC = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
if SPARK_SRC not in sys.path:
    sys.path.insert(0, SPARK_SRC)

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from analytics import (  # noqa: E402
    build_windowed_stream_aggregates,
    compute_aircraft_stats,
    compute_country_stats,
    compute_geo_hotspots,
    compute_time_stats,
)
from schema import ACCIDENT_SCHEMA  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("AirplaneCrashes-AnalyticsTests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def sample_df(spark):
    rows = [
        (
            "E-1",
            "2026-09-23",
            "10:00:00",
            "United States",
            "Denver, CO",
            39.7392,
            -104.9903,
            "CESSNA",
            "172",
            "Fatal",
            2,
            0,
            1,
        ),
        (
            "E-2",
            "2026-09-24",
            "12:00:00",
            "United States",
            "Denver, CO",
            39.7410,
            -104.9890,
            "CESSNA",
            "172",
            "Non-Fatal",
            0,
            1,
            2,
        ),
        (
            "E-3",
            "2026-10-01",
            None,
            "Egypt",
            "Cairo",
            30.0444,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ),
    ]
    return spark.createDataFrame(rows, schema=ACCIDENT_SCHEMA)


def test_compute_country_stats_tracks_unknown_severity_and_rates(sample_df):
    rows = {r.country: r for r in compute_country_stats(sample_df).collect()}
    us = rows["United States"]
    eg = rows["Egypt"]

    assert us.total_crashes == 2
    assert us.total_fatalities == 2
    assert us.total_serious == 1
    assert us.total_minor == 3
    assert us.total_injuries == 4
    assert us.fatal_crashes == 1
    assert us.non_fatal_crashes == 1
    assert us.fatality_rate == 50.0

    assert eg.total_crashes == 1
    assert eg.unknown_severity_crashes == 1
    assert eg.total_fatalities == 0
    assert eg.fatality_rate == 0.0


def test_compute_aircraft_stats_normalizes_unknown_make_and_rate(sample_df):
    rows = {(r.aircraft_make, r.aircraft_model): r for r in compute_aircraft_stats(sample_df).collect()}
    cessna = rows[("CESSNA", "172")]
    unknown = rows[("Unknown", "Unknown")]

    assert cessna.total_crashes == 2
    assert cessna.fatal_crashes == 1
    assert cessna.non_fatal_rate == 50.0

    assert unknown.total_crashes == 1
    assert unknown.non_fatal_rate == 0.0


def test_compute_time_stats_uses_event_date_year_and_month(sample_df):
    rows = {(r.event_year, r.event_month): r for r in compute_time_stats(sample_df).collect()}
    assert (2026, 9) in rows
    assert (2026, 10) in rows
    assert rows[(2026, 9)].total_crashes == 2
    assert rows[(2026, 9)].total_fatalities == 2
    assert rows[(2026, 10)].total_crashes == 1


def test_compute_geo_hotspots_excludes_incomplete_coordinates(sample_df):
    hotspots = compute_geo_hotspots(sample_df).collect()
    assert len(hotspots) == 1
    spot = hotspots[0]
    assert spot.country == "United States"
    assert spot.total_crashes == 2
    assert spot.total_fatalities == 2
    assert spot.total_injuries == 4


def test_build_windowed_stream_aggregates_produces_expected_columns(spark):
    stream_df = spark.readStream.format("rate").option("rowsPerSecond", 1).load().selectExpr(
        "CAST(value AS STRING) AS event_id",
        "'2026-09-23' AS event_date",
        "'10:00:00' AS event_time",
        "'Egypt' AS country",
        "'Cairo' AS location",
        "30.0 AS latitude",
        "31.0 AS longitude",
        "'Boeing' AS aircraft_make",
        "'737' AS aircraft_model",
        "'Non-Fatal' AS injury_severity",
        "0 AS fatal_injuries",
        "1 AS serious_injuries",
        "2 AS minor_injuries",
    )
    tumbling_df, sliding_df = build_windowed_stream_aggregates(stream_df)
    expected = {"window_start", "window_end", "event_count", "total_fatalities", "total_injuries"}
    assert set(tumbling_df.columns) == expected
    assert set(sliding_df.columns) == expected
