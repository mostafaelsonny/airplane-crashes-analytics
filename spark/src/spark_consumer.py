"""Main PySpark Structured Streaming consumer for crashes.cleaned -> PostgreSQL."""

from functools import reduce
import logging
import operator
import os
from pathlib import Path
from typing import Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    from_json,
    length,
    lit,
    struct,
    to_date,
    to_json,
    trim,
    when,
)
from pyspark.sql.types import StringType, StructField, StructType

try:
    from env_config import (
        configure_windows_spark_env,
        get_kafka_bootstrap_servers,
        get_kafka_cleaned_topic,
        get_kafka_dlq_topic,
        load_project_env,
    )
    from postgres_writer import write_to_postgres
    from schema import ACCIDENT_SCHEMA, STRING_LENGTH_LIMITS
except ImportError:
    from spark.src.env_config import (
        configure_windows_spark_env,
        get_kafka_bootstrap_servers,
        get_kafka_cleaned_topic,
        get_kafka_dlq_topic,
        load_project_env,
    )
    from spark.src.postgres_writer import write_to_postgres
    from spark.src.schema import ACCIDENT_SCHEMA, STRING_LENGTH_LIMITS

configure_windows_spark_env()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("spark_consumer")

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
TRIMMED_STRING_COLUMNS = (
    "event_id",
    "event_date",
    "event_time",
    "country",
    "location",
    "aircraft_make",
    "aircraft_model",
    "injury_severity",
)
ISO_DATE_REGEX = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
PARSE_SCHEMA = StructType(
    [*ACCIDENT_SCHEMA.fields, StructField("_corrupt_record", StringType(), True)]
)


def create_spark_session(app_name: str = "AirplaneCrashes-Streaming") -> SparkSession:
    """Create and configure a SparkSession with the Kafka SQL connector."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .getOrCreate()
    )


def _normalize_string_columns(df: DataFrame) -> DataFrame:
    """Trim leading and trailing whitespace on string contract fields."""
    result = df
    for col_name in TRIMMED_STRING_COLUMNS:
        result = result.withColumn(col_name, trim(col(col_name)))
    return result


def _build_valid_condition() -> Column:
    """Build combined Data Contract and PostgreSQL DDL validation predicate."""
    length_checks = [
        col(name).isNull() | (length(col(name)) <= max_len)
        for name, max_len in STRING_LENGTH_LIMITS.items()
    ]
    all_length_checks = reduce(operator.and_, length_checks)

    return coalesce(
        col("_corrupt_record").isNull()
        & col("json_str").isNotNull()
        & col("event_id").isNotNull()
        & (col("event_id") != "")
        & col("event_date").isNotNull()
        & col("event_date").rlike(ISO_DATE_REGEX)
        & to_date(col("event_date"), "yyyy-MM-dd").isNotNull()
        & col("country").isNotNull()
        & (col("country") != "")
        & (col("latitude").isNull() | col("latitude").between(-90.0, 90.0))
        & (col("longitude").isNull() | col("longitude").between(-180.0, 180.0))
        & all_length_checks,
        lit(False),
    )


def _build_rejection_reason() -> Column:
    """Return a diagnostic rejection reason column for DLQ routing."""
    reason = (
        when(
            col("_corrupt_record").isNotNull() | col("json_str").isNull(),
            "malformed JSON payload",
        )
        .when(col("event_id").isNull() | (col("event_id") == ""), "missing event_id")
        .when(
            col("event_date").isNull()
            | ~col("event_date").rlike(ISO_DATE_REGEX)
            | to_date(col("event_date"), "yyyy-MM-dd").isNull(),
            "event_date is missing or invalid",
        )
        .when(col("country").isNull() | (col("country") == ""), "missing country")
        .when(
            col("latitude").isNotNull() & ~col("latitude").between(-90.0, 90.0),
            "latitude is outside [-90, 90]",
        )
        .when(
            col("longitude").isNotNull() & ~col("longitude").between(-180.0, 180.0),
            "longitude is outside [-180, 180]",
        )
    )
    for col_name, max_len in STRING_LENGTH_LIMITS.items():
        reason = reason.when(
            col(col_name).isNotNull() & (length(col(col_name)) > max_len),
            f"{col_name} exceeds {max_len} characters",
        )
    return reason.otherwise("event failed contract validation")


def split_kafka_events(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Split Kafka messages into contract-valid events and JSON DLQ payloads."""
    parsed = (
        raw_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(
            "json_str",
            from_json(
                col("json_str"),
                PARSE_SCHEMA,
                {
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord": "_corrupt_record",
                },
            ).alias("_parsed"),
        )
        .select("json_str", "_parsed.*")
    )

    normalized = _normalize_string_columns(parsed)
    valid_condition = _build_valid_condition()
    reason = _build_rejection_reason()

    valid_events = normalized.filter(valid_condition).drop("json_str", "_corrupt_record")
    invalid_events = normalized.filter(~valid_condition).select(
        to_json(
            struct(
                col("json_str").alias("raw_payload"),
                reason.alias("reason"),
            )
        ).alias("value")
    )
    return valid_events, invalid_events


def parse_kafka_events(raw_df: DataFrame) -> DataFrame:
    """Decode and validate events, returning only rows safe for PostgreSQL."""
    valid_events, _ = split_kafka_events(raw_df)
    return valid_events


def main() -> None:
    """Start the Structured Streaming job consuming crashes.cleaned into PostgreSQL."""
    load_project_env()

    bootstrap_servers = get_kafka_bootstrap_servers()
    topic = get_kafka_cleaned_topic()
    dlq_topic = get_kafka_dlq_topic()
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
    max_offsets_per_trigger = os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "5000")
    default_ckpt = str(Path(__file__).resolve().parents[1] / "checkpoints" / "crashes_stream")
    checkpoint_dir = os.getenv("SPARK_CHECKPOINT_DIR", default_ckpt)
    dlq_checkpoint_dir = os.getenv("SPARK_DLQ_CHECKPOINT_DIR", checkpoint_dir + "_dlq")
    trigger_interval = os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds")

    logger.info(
        "Starting Spark consumer | brokers=%s | topic=%s | dlq=%s | "
        "maxOffsetsPerTrigger=%s | checkpoint=%s",
        bootstrap_servers,
        topic,
        dlq_topic,
        max_offsets_per_trigger,
        checkpoint_dir,
    )

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )

    cleaned_df, invalid_df = split_kafka_events(kafka_stream)
    query = None
    dlq_query = None

    try:
        dlq_query = (
            invalid_df.writeStream.format("kafka")
            .outputMode("append")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("topic", dlq_topic)
            .option("checkpointLocation", os.path.abspath(dlq_checkpoint_dir))
            .trigger(processingTime=trigger_interval)
            .start()
        )
        query = (
            cleaned_df.writeStream.outputMode("append")
            .foreachBatch(write_to_postgres)
            .option("checkpointLocation", os.path.abspath(checkpoint_dir))
            .trigger(processingTime=trigger_interval)
            .start()
        )
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Spark streaming queries gracefully...")
    finally:
        if query is not None:
            query.stop()
        if dlq_query is not None:
            dlq_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
