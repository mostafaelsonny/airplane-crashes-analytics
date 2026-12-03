import argparse
import hashlib
import json
import logging
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError


BASE_DIR = Path(__file__).resolve().parents[2]

load_dotenv(BASE_DIR / ".env")
load_dotenv(BASE_DIR / "infrastructure" / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("NTSB-Producer")

BOOTSTRAP_SERVERS = (
    os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    or os.getenv("KAFKA_BOOTSTRAP_SERVERS_LOCAL")
    or "localhost:29092"
)

DEFAULT_TOPIC = (
    os.getenv("KAFKA_TOPIC")
    or os.getenv("KAFKA_TOPIC_RAW")
    or "crashes.raw"
)

SAMPLE_PATHS = [
    BASE_DIR / "tests" / "integration" / "data" / "sample_accidents.json",
]

def find_sample_file():
    for path in SAMPLE_PATHS:
        if path.exists():
            return path

    raise FileNotFoundError(
        "No sample JSON file found. Check the sample file location."
    )


def load_data(file_path):
    path = Path(file_path)

    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    with path.open("r", encoding="utf-8") as file:
        data = json.load(file)

    if isinstance(data, dict):
        data = [data]

    if not isinstance(data, list):
        raise ValueError("JSON must contain a list of accident records.")

    valid_records = []

    for index, record in enumerate(data):
        if not isinstance(record, dict):
            logger.warning("Skipping invalid record at index %s", index)
            continue

        required_fields = ["event_id", "event_date", "country"]

        missing_fields = [
            field for field in required_fields
            if record.get(field) is None or record.get(field) == ""
        ]

        if missing_fields:
            logger.warning(
                "Skipping invalid record at index %s. Missing fields: %s",
                index,
                missing_fields
            )
            continue

        valid_records.append(record)

    logger.info("Loaded %s valid accident records", len(valid_records))
    return valid_records



def get_record_key(record):
    event_id = record.get("event_id") or record.get("Event ID")

    if event_id is not None:
        return str(event_id).encode("utf-8")

    serialized = json.dumps(
        record,
        sort_keys=True,
        default=str
    )

    return hashlib.sha256(serialized.encode("utf-8")).hexdigest().encode()


def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            default=str
        ).encode("utf-8"),
        acks="all",
        retries=3,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
        max_block_ms=10000
    )


def connect_with_retry(topic, max_retries=10):
    for attempt in range(max_retries):
        producer = None

        try:
            producer = create_producer()

            partitions = producer.partitions_for(topic)

            if partitions:
                logger.info(
                    "Connected to Kafka successfully | Topic: %s | Partitions: %s",
                    topic,
                    partitions
                )
                return producer

            raise ConnectionError(
                f"Topic {topic} has no available partitions"
            )

        except Exception as error:
            if producer is not None:
                try:
                    producer.close(timeout=1)
                except Exception:
                    pass

            wait_time = min(2 ** attempt, 30)

            logger.error(
                "Kafka connection failed: %s. Retrying in %s seconds",
                error,
                wait_time
            )

            if attempt < max_retries - 1:
                time.sleep(wait_time)

    raise ConnectionError(
        "Could not connect to Kafka after retries"
    )


def send_record(producer, record, topic, max_retries=5):
    record_key = get_record_key(record)
    event_id = record.get("event_id") or record.get("Event ID") or "UNKNOWN"

    for attempt in range(max_retries):
        try:
            future = producer.send(
                topic,
                key=record_key,
                value=record
            )

            metadata = future.get(timeout=30)

            logger.info(
                "Record sent successfully | Event ID: %s | Topic: %s | Partition: %s | Offset: %s",
                event_id,
                metadata.topic,
                metadata.partition,
                metadata.offset
            )

            return producer

        except Exception as error:
            logger.error(
                "Failed to send record | Event ID: %s | Attempt: %s/%s | Error: %s",
                event_id,
                attempt + 1,
                max_retries,
                error,
            )

            try:
                producer.close(timeout=1)
            except Exception:
                pass

            if attempt < max_retries - 1:
                wait_time = min(2 ** attempt, 30)
                time.sleep(wait_time)

                producer = connect_with_retry(topic)

    raise RuntimeError(
        "Failed to send record after maximum retries"
    )


def run_producer(args):
    if args.mode == "test":
        file_path = args.file or find_sample_file()

    elif args.mode == "full":
        if not args.full_file:
            raise ValueError("Please provide --full-file when using full mode.")
        file_path = args.full_file

    else:
        file_path = args.full_file or args.file or find_sample_file()

    records = load_data(file_path)

    if not records:
        raise ValueError("No valid records found.")

    topic = args.topic
    producer = connect_with_retry(topic)

    total_sent = 0
    interrupted = False

    try:
        if args.mode == "continuous":
            cycle = 0

            while True:
                cycle += 1

                logger.info("Starting continuous cycle %s", cycle)

                for start in range(0, len(records), args.batch_size):
                    batch = records[start : start + args.batch_size]

                    logger.info(
                        "Processing batch %s in cycle %s",
                        start // args.batch_size + 1,
                        cycle,
                    )

                    for record in batch:
                        producer = send_record(producer, record, topic)

                        total_sent += 1

                        if args.speed > 0:
                            time.sleep(1 / args.speed)

                    producer.flush()

                    logger.info("Batch completed. Total sent: %s", total_sent)

                logger.info(
                    "Continuous cycle %s completed. Restarting dataset...", cycle
                )

        else:
            for start in range(0, len(records), args.batch_size):
                batch = records[start : start + args.batch_size]

                logger.info("Processing batch %s", start // args.batch_size + 1)

                for record in batch:
                    producer = send_record(producer, record, topic)

                    total_sent += 1

                    if args.speed > 0:
                        time.sleep(1 / args.speed)

                producer.flush()

                logger.info("Batch completed. Total sent: %s", total_sent)

    except KeyboardInterrupt:
        interrupted = True

        logger.warning("Shutdown requested by user. Stopping gracefully...")

    finally:
        producer.close()

    if interrupted:
        logger.info("Producer stopped by user. Total records sent: %s", total_sent)
    else:
        logger.info("Producer finished. Total records sent: %s", total_sent)


def main():
    parser = argparse.ArgumentParser(
        description="NTSB Aviation Accidents Kafka Producer"
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=1,
        help="Number of records sent per second"
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
        help="Number of records per batch"
    )

    parser.add_argument(
        "--mode",
        choices=["test", "full", "continuous"],
        default="test"
    )

    parser.add_argument(
        "--file",
        help="Optional JSON sample file"
    )

    parser.add_argument(
        "--full-file",
        help="Full dataset JSON file"
    )

    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC
    )

    args = parser.parse_args()

    if args.speed < 0:
        parser.error("--speed cannot be negative")

    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")

    run_producer(args)


if __name__ == "__main__":
    main()
