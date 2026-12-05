"""Main PySpark Structured Streaming consumer for crashes.cleaned -> PostgreSQL."""

import logging
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, lit, substring, to_date, trim, when

from postgres_writer import write_to_postgres
from schema import ACCIDENT_SCHEMA

# Ensure PySpark worker processes use the active Python interpreter (important on Windows)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("spark_consumer")

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"

# Column length limits matching database/init/001_create_tables.sql
COLUMN_MAX_LENGTHS = {
    "event_id": 50,
    "event_time": 20,
    "country": 100,
    "aircraft_make": 150,
    "aircraft_model": 150,
    "injury_severity": 50,
}


def load_project_env() -> None:
    """Load environment variables from project root .env and infrastructure/.env."""
    base_dir = Path(__file__).resolve().parents[2]
    load_dotenv(base_dir / ".env")
    load_dotenv(base_dir / "infrastructure" / ".env")


def create_spark_session(app_name: str = "AirplaneCrashes-Streaming") -> SparkSession:
    """Create and configure a SparkSession with the Kafka SQL connector."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .getOrCreate()
    )


def parse_kafka_events(raw_df: DataFrame) -> DataFrame:
    """Decode Kafka binary JSON payloads, validate coordinates, and enforce column lengths."""
    parsed = (
        raw_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), ACCIDENT_SCHEMA).alias("data"))
        .select("data.*")
    )

    valid_df = parsed.filter(
        col("event_id").isNotNull()
        & (trim(col("event_id")) != "")
        & col("event_date").isNotNull()
        & to_date(col("event_date"), "yyyy-MM-dd").isNotNull()
        & col("country").isNotNull()
        & (trim(col("country")) != "")
    )

    # Guard geographic coordinate ranges (convert out-of-range values to NULL)
    coords_guarded = valid_df.withColumn(
        "latitude",
        when(
            col("latitude").isNotNull()
            & (col("latitude") >= -90.0)
            & (col("latitude") <= 90.0),
            col("latitude"),
        ).otherwise(lit(None).cast("double")),
    ).withColumn(
        "longitude",
        when(
            col("longitude").isNotNull()
            & (col("longitude") >= -180.0)
            & (col("longitude") <= 180.0),
            col("longitude"),
        ).otherwise(lit(None).cast("double")),
    )

    # Enforce VARCHAR length limits matching PostgreSQL table definition
    result_df = coords_guarded
    for col_name, max_len in COLUMN_MAX_LENGTHS.items():
        result_df = result_df.withColumn(
            col_name,
            when(
                col(col_name).isNotNull(),
                substring(trim(col(col_name)), 1, max_len),
            ).otherwise(lit(None).cast("string")),
        )

    return result_df


def main() -> None:
    """Start the Structured Streaming job consuming crashes.cleaned into PostgreSQL."""
    load_project_env()

    bootstrap_servers = (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS_LOCAL")
        or "localhost:29092"
    )
    topic = (
        os.getenv("KAFKA_TOPIC_CLEANED")
        or "crashes.cleaned"
    )
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
    max_offsets_per_trigger = os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "5000")
    checkpoint_dir = os.getenv(
        "SPARK_CHECKPOINT_DIR",
        str(Path(__file__).resolve().parents[1] / "checkpoints" / "crashes_stream"),
    )
    trigger_interval = os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds")

    logger.info(
        "Starting Spark consumer | brokers=%s | topic=%s | maxOffsetsPerTrigger=%s | checkpoint=%s",
        bootstrap_servers,
        topic,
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

    cleaned_df = parse_kafka_events(kafka_stream)

    query = (
        cleaned_df.writeStream.outputMode("append")
        .foreachBatch(write_to_postgres)
        .option("checkpointLocation", os.path.abspath(checkpoint_dir))
        .trigger(processingTime=trigger_interval)
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Spark streaming query gracefully...")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
