"""Main PySpark Structured Streaming consumer for crashes.cleaned -> PostgreSQL."""

import logging
import os
import sys

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, to_date, trim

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


def parse_kafka_events(raw_df: DataFrame) -> DataFrame:
    """Decode Kafka binary JSON payloads and filter invalid/incomplete records."""
    parsed = (
        raw_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), ACCIDENT_SCHEMA).alias("data"))
        .select("data.*")
    )

    return (
        parsed.filter(
            col("event_id").isNotNull()
            & (trim(col("event_id")) != "")
            & col("event_date").isNotNull()
            & to_date(col("event_date"), "yyyy-MM-dd").isNotNull()
            & col("country").isNotNull()
            & (trim(col("country")) != "")
        )
        .withColumn("event_id", trim(col("event_id")))
        .withColumn("country", trim(col("country")))
        .withColumn("aircraft_make", trim(col("aircraft_make")))
    )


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
