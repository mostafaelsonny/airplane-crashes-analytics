"""Main PySpark Structured Streaming consumer for crashes.cleaned -> PostgreSQL."""

import logging
import os
import sys

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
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

from postgres_writer import write_to_postgres
from schema import ACCIDENT_SCHEMA

# Ensure PySpark worker processes use the active Python interpreter (important on Windows)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
if os.path.exists(r"D:\hadoop\bin\winutils.exe"):
    os.environ.setdefault("HADOOP_HOME", r"D:\hadoop")
    os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")
if sys.platform == "win32" and "JAVA_TOOL_OPTIONS" not in os.environ:
    os.environ["JAVA_TOOL_OPTIONS"] = "-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("spark_consumer")

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"


def create_spark_session(app_name: str = "AirplaneCrashes-Streaming") -> SparkSession:
    """Create and configure a SparkSession with the Kafka SQL connector."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .getOrCreate()
    )


def split_kafka_events(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return valid events and JSON DLQ records for invalid contract data."""
    parsed = (
        raw_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select("json_str", from_json(col("json_str"), ACCIDENT_SCHEMA).alias("data"))
        .select("json_str", "data.*")
    )

    normalized = (
        parsed.withColumn("event_id", trim(col("event_id")))
        .withColumn("event_time", trim(col("event_time")))
        .withColumn("country", trim(col("country")))
        .withColumn("aircraft_make", trim(col("aircraft_make")))
        .withColumn("aircraft_model", trim(col("aircraft_model")))
        .withColumn("injury_severity", trim(col("injury_severity")))
    )

    valid_condition = coalesce(
        col("event_id").isNotNull()
        & (col("event_id") != "")
        & (length(col("event_id")) <= 50)
        & col("event_date").isNotNull()
        & to_date(col("event_date"), "yyyy-MM-dd").isNotNull()
        & col("country").isNotNull()
        & (col("country") != "")
        & (length(col("country")) <= 100)
        & (col("event_time").isNull() | (length(col("event_time")) <= 20))
        & (col("latitude").isNull() | col("latitude").between(-90.0, 90.0))
        & (col("longitude").isNull() | col("longitude").between(-180.0, 180.0))
        & (col("aircraft_make").isNull() | (length(col("aircraft_make")) <= 150))
        & (col("aircraft_model").isNull() | (length(col("aircraft_model")) <= 150))
        & (col("injury_severity").isNull() | (length(col("injury_severity")) <= 50)),
        lit(False),
    )

    reason = (
        when(col("event_id").isNull() | (col("event_id") == ""), "missing event_id")
        .when(length(col("event_id")) > 50, "event_id exceeds 50 characters")
        .when(
            col("event_date").isNull()
            | to_date(col("event_date"), "yyyy-MM-dd").isNull(),
            "event_date is missing or invalid",
        )
        .when(col("country").isNull() | (col("country") == ""), "missing country")
        .when(length(col("country")) > 100, "country exceeds 100 characters")
        .when(
            col("latitude").isNotNull()
            & ~col("latitude").between(-90.0, 90.0),
            "latitude is outside [-90, 90]",
        )
        .when(
            col("longitude").isNotNull()
            & ~col("longitude").between(-180.0, 180.0),
            "longitude is outside [-180, 180]",
        )
        .when(length(col("event_time")) > 20, "event_time exceeds 20 characters")
        .when(length(col("aircraft_make")) > 150, "aircraft_make exceeds 150 characters")
        .when(length(col("aircraft_model")) > 150, "aircraft_model exceeds 150 characters")
        .when(length(col("injury_severity")) > 50, "injury_severity exceeds 50 characters")
        .otherwise("event failed contract validation")
    )

    valid_events = normalized.filter(valid_condition).drop("json_str")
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
    load_dotenv()

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic = os.getenv("KAFKA_TOPIC_CLEANED", "crashes.cleaned")
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
    checkpoint_dir = os.getenv(
        "SPARK_CHECKPOINT_DIR",
        os.path.join(os.path.dirname(__file__), "..", "checkpoints", "crashes_stream"),
    )
    trigger_interval = os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds")

    logger.info(
        "Starting Spark consumer | brokers=%s | topic=%s | checkpoint=%s",
        bootstrap_servers,
        topic,
        checkpoint_dir,
    )

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    cleaned_df, invalid_df = split_kafka_events(kafka_stream)
    dlq_topic = os.getenv("KAFKA_TOPIC_DLQ", "crashes.dlq")
    dlq_checkpoint_dir = os.getenv(
        "SPARK_DLQ_CHECKPOINT_DIR", checkpoint_dir + "_dlq"
    )

    query = None
    dlq_query = None

    try:
        dlq_query = (
            invalid_df.writeStream.format("kafka")
            .outputMode("append")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("topic", dlq_topic)
            .option("checkpointLocation", os.path.abspath(dlq_checkpoint_dir))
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
        logger.info("Stopping Spark streaming query gracefully...")
    finally:
        if query is not None:
            query.stop()
        if dlq_query is not None:
            dlq_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
