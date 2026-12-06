"""Unit tests for Spark schema, JSON parsing, and PostgreSQL batch writer."""

import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

# Allow importing from spark/src
SPARK_SRC = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))
if SPARK_SRC not in sys.path:
    sys.path.insert(0, SPARK_SRC)

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from postgres_writer import row_to_tuple, write_to_postgres  # noqa: E402
from schema import ACCIDENT_SCHEMA, REQUIRED_FIELDS  # noqa: E402
from spark_consumer import parse_kafka_events, split_kafka_events  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("AirplaneCrashes-SparkTests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_schema_matches_data_contract():
    field_names = [f.name for f in ACCIDENT_SCHEMA.fields]
    expected = [
        "event_id",
        "event_date",
        "event_time",
        "country",
        "location",
        "latitude",
        "longitude",
        "aircraft_make",
        "aircraft_model",
        "injury_severity",
        "fatal_injuries",
        "serious_injuries",
        "minor_injuries",
    ]
    assert field_names == expected
    for req in REQUIRED_FIELDS:
        assert req in field_names


def test_parse_kafka_events_filters_invalid_records(spark):
    valid_record = {
        "event_id": " ACC-2024-00123 ",
        "event_date": "2024-03-15",
        "event_time": "14:30:00",
        "country": " United States ",
        "location": "Los Angeles, CA",
        "latitude": 34.0522,
        "longitude": -118.2437,
        "aircraft_make": " Boeing ",
        "aircraft_model": "737-800",
        "injury_severity": "Non-Fatal",
        "fatal_injuries": 0,
        "serious_injuries": 1,
        "minor_injuries": 2,
    }
    missing_id_record = {
        "event_id": "",
        "event_date": "2024-03-15",
        "country": "Egypt",
    }
    bad_date_record = {
        "event_id": "ACC-2024-00999",
        "event_date": "not-a-date",
        "country": "Egypt",
    }

    raw_rows = [
        (json.dumps(valid_record).encode("utf-8"),),
        (json.dumps(missing_id_record).encode("utf-8"),),
        (json.dumps(bad_date_record).encode("utf-8"),),
        (b"{malformed-json",),
    ]
    raw_df = spark.createDataFrame(raw_rows, ["value"])
    parsed_df = parse_kafka_events(raw_df)
    results = parsed_df.collect()

    assert len(results) == 1
    row = results[0]
    assert row.event_id == "ACC-2024-00123"
    assert row.country == "United States"
    assert row.aircraft_make == "Boeing"
    assert row.fatal_injuries == 0


def test_split_kafka_events_routes_invalid_contract_rows_to_dlq(spark):
    base = {
        "event_date": "2024-03-15",
        "country": "Egypt",
        "latitude": 30.0,
        "longitude": 31.0,
    }
    invalid_records = [
        {**base, "event_id": "BAD-LAT", "latitude": 91.0},
        {**base, "event_id": "BAD-LON", "longitude": -181.0},
        {**base, "event_id": "BAD-MODEL", "aircraft_model": "M" * 151},
        {**base, "event_id": "BAD-COUNTRY", "country": None},
        {**base, "event_id": "I" * 51},
        {**base, "event_id": "BAD-COUNTRY-LENGTH", "country": "C" * 101},
    ]
    valid_record = {**base, "event_id": "VALID-1"}
    raw_df = spark.createDataFrame(
        [(json.dumps(record).encode("utf-8"),) for record in [valid_record, *invalid_records]],
        ["value"],
    )

    valid_df, dlq_df = split_kafka_events(raw_df)

    assert [row.event_id for row in valid_df.collect()] == ["VALID-1"]
    dlq_records = [json.loads(row.value) for row in dlq_df.collect()]
    assert len(dlq_records) == len(invalid_records)
    reasons = {record["reason"] for record in dlq_records}
    assert "latitude is outside [-90, 90]" in reasons
    assert "longitude is outside [-180, 180]" in reasons
    assert "aircraft_model exceeds 150 characters" in reasons
    assert "missing country" in reasons
    assert "event_id exceeds 50 characters" in reasons
    assert "country exceeds 100 characters" in reasons


def test_row_to_tuple_normalizes_negative_and_null_injuries(spark):
    sample = spark.createDataFrame(
        [
            (
                "ACC-1",
                "2024-01-01",
                None,
                "France",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                -3,
                5,
            )
        ],
        schema=ACCIDENT_SCHEMA,
    ).collect()[0]

    result = row_to_tuple(sample)
    assert result[0] == "ACC-1"
    assert result[10] == 0  # fatal_injuries None -> 0
    assert result[11] == 0  # serious_injuries -3 -> 0
    assert result[12] == 5  # minor_injuries 5 -> 5


@patch("postgres_writer.execute_values")
@patch("postgres_writer.psycopg2.connect")
def test_write_to_postgres_deduplicates_batch(mock_connect, mock_execute_values, spark):
    mock_conn = MagicMock()
    mock_connect.return_value = mock_conn

    rows = [
        (
            "ACC-DUP-1",
            "2024-05-01",
            "10:00:00",
            "Germany",
            "Berlin",
            52.52,
            13.405,
            "Airbus",
            "A320",
            "Non-Fatal",
            0,
            0,
            1,
        ),
        (
            "ACC-DUP-1",
            "2024-05-01",
            "10:00:00",
            "Germany",
            "Berlin",
            52.52,
            13.405,
            "Airbus",
            "A320",
            "Non-Fatal",
            0,
            0,
            1,
        ),
    ]
    batch_df = spark.createDataFrame(rows, schema=ACCIDENT_SCHEMA)

    write_to_postgres(batch_df, batch_id=1)

    mock_connect.assert_called_once()
    mock_execute_values.assert_called_once()
    written_rows = mock_execute_values.call_args[0][2]
    assert len(written_rows) == 1
    assert written_rows[0][0] == "ACC-DUP-1"
    mock_conn.close.assert_called_once()
