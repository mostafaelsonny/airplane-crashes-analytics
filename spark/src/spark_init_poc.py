"""Proof-of-Concept script for S1-04: SparkSession, DataFrame, JSON, and Streaming."""

import argparse
import json
import os
import sys
import tempfile

# Ensure PySpark workers use the active Python interpreter and Windows Hadoop utils
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
if os.path.exists(r"D:\hadoop\bin\winutils.exe"):
    os.environ.setdefault("HADOOP_HOME", r"D:\hadoop")
    os.environ["PATH"] = r"D:\hadoop\bin;" + os.environ.get("PATH", "")

if sys.platform == "win32" and "JAVA_TOOL_OPTIONS" not in os.environ:
    os.environ["JAVA_TOOL_OPTIONS"] = "-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col, from_json  # noqa: E402

SPARK_SRC = os.path.dirname(os.path.abspath(__file__))
if SPARK_SRC not in sys.path:
    sys.path.insert(0, SPARK_SRC)

from schema import ACCIDENT_SCHEMA  # noqa: E402

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"


def build_spark_session() -> SparkSession:
    """Create a SparkSession configured with the Kafka Structured Streaming package."""
    return (
        SparkSession.builder.appName("AirplaneCrashes-SparkPoC")
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .master("local[*]")
        .getOrCreate()
    )


def run_dataframe_and_json_checks(spark: SparkSession) -> None:
    """Verify basic DataFrame execution and JSON parsing against ACCIDENT_SCHEMA."""
    print("\n--- [1/3] Static DataFrame Check ---")
    df = spark.createDataFrame(
        [("Boeing", 10), ("Airbus", 5)],
        ["aircraft", "fatalities"],
    )
    df.show()

    print("--- [2/3] JSON Parsing Check (Data Contract Schema) ---")
    sample_event = {
        "event_id": "ACC-2024-00123",
        "event_date": "2024-03-15",
        "event_time": "14:30:00",
        "country": "United States",
        "location": "Los Angeles, CA",
        "latitude": 34.0522,
        "longitude": -118.2437,
        "aircraft_make": "Boeing",
        "aircraft_model": "737-800",
        "injury_severity": "Non-Fatal",
        "fatal_injuries": 0,
        "serious_injuries": 1,
        "minor_injuries": 2,
    }

    # Test 2a: spark.read.json from an in-memory JSON string RDD
    json_rdd = spark.sparkContext.parallelize([json.dumps(sample_event)])
    raw_json_df = spark.read.schema(ACCIDENT_SCHEMA).json(json_rdd)
    raw_json_df.show(truncate=False)

    # Test 2b: from_json (same pattern used for Kafka string payloads)
    payload_df = spark.createDataFrame([(json.dumps(sample_event),)], ["value"])
    parsed_df = payload_df.select(
        from_json(col("value"), ACCIDENT_SCHEMA).alias("data")
    ).select("data.*")
    assert parsed_df.count() == 1
    assert parsed_df.collect()[0].event_id == "ACC-2024-00123"
    print("JSON parsing verified successfully.")


def run_local_streaming_check(spark: SparkSession) -> None:
    """Verify Structured Streaming engine locally using the built-in rate source."""
    print("\n--- [3/3] Local Structured Streaming Check (rate source) ---")
    with tempfile.TemporaryDirectory(prefix="spark_poc_ckpt_") as ckpt_dir:
        rate_df = spark.readStream.format("rate").option("rowsPerSecond", 2).load()
        query = (
            rate_df.writeStream.format("console")
            .option("checkpointLocation", ckpt_dir)
            .option("truncate", "false")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination(timeout=15)
        query.stop()
    print("Local Structured Streaming check verified and stopped cleanly.")


def run_kafka_streaming_check(
    spark: SparkSession, brokers: str, topic: str, duration_sec: int
) -> None:
    """Verify live Structured Streaming consumption from a Kafka broker."""
    print(f"\n--- [3/3] Kafka Structured Streaming Check ({brokers} | {topic}) ---")
    with tempfile.TemporaryDirectory(prefix="spark_kafka_ckpt_") as ckpt_dir:
        kafka_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )
        decoded_df = kafka_df.selectExpr(
            "CAST(key AS STRING) AS kafka_key",
            "CAST(value AS STRING) AS json_payload",
            "topic",
            "partition",
            "offset",
        )
        query = (
            decoded_df.writeStream.format("console")
            .option("checkpointLocation", ckpt_dir)
            .option("truncate", "false")
            .trigger(processingTime="2 seconds")
            .start()
        )
        try:
            query.awaitTermination(timeout=duration_sec)
        finally:
            query.stop()
    print("Kafka Structured Streaming check stopped cleanly.")


def main() -> None:
    """Run Spark PoC checks for S1-04."""
    parser = argparse.ArgumentParser(description="AirplaneCrashes Spark S1-04 PoC")
    parser.add_argument(
        "--kafka",
        action="store_true",
        help="Read test messages from a running Kafka broker instead of local rate stream.",
    )
    parser.add_argument(
        "--brokers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        help="Kafka bootstrap servers (default: localhost:29092).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC_TEST", "test-topic"),
        help="Kafka topic to subscribe to when --kafka is set (default: test-topic).",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=15,
        help="Seconds to run the Kafka streaming query before stopping (default: 15).",
    )
    args = parser.parse_args()

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Spark Version : {spark.version}")
        print(f"Spark UI URL  : {spark.sparkContext.uiWebUrl}")
        run_dataframe_and_json_checks(spark)
        if args.kafka:
            run_kafka_streaming_check(spark, args.brokers, args.topic, args.duration)
        else:
            run_local_streaming_check(spark)
    finally:
        spark.stop()
        print("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
