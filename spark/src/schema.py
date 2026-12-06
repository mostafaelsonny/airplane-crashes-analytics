"""Spark StructType schema definitions matching the Unified Data Contract."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Matches docs/data/data_contract.md and database/init/001_create_tables.sql
ACCIDENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_date", StringType(), False),
        StructField("event_time", StringType(), True),
        StructField("country", StringType(), False),
        StructField("location", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("aircraft_make", StringType(), True),
        StructField("aircraft_model", StringType(), True),
        StructField("injury_severity", StringType(), True),
        StructField("fatal_injuries", IntegerType(), True),
        StructField("serious_injuries", IntegerType(), True),
        StructField("minor_injuries", IntegerType(), True),
    ]
)

REQUIRED_FIELDS = ("event_id", "event_date", "country")

STRING_LENGTH_LIMITS = {
    "event_id": 50,
    "event_time": 20,
    "country": 100,
    "aircraft_make": 150,
    "aircraft_model": 150,
    "injury_severity": 50,
}
