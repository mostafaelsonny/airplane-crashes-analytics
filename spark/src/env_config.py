"""Shared environment loading and configuration helpers for Spark modules."""

import os
import sys
from pathlib import Path
from typing import Any, Dict

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parents[2]


def load_project_env() -> None:
    """Load environment variables from project root .env and infrastructure/.env."""
    load_dotenv(BASE_DIR / ".env")
    load_dotenv(BASE_DIR / "infrastructure" / ".env")


def configure_windows_spark_env() -> None:
    """Configure Python worker and Windows JVM trustStore defaults for PySpark."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if sys.platform == "win32" and "JAVA_TOOL_OPTIONS" not in os.environ:
        os.environ["JAVA_TOOL_OPTIONS"] = "-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"


def get_kafka_bootstrap_servers() -> str:
    """Resolve Kafka bootstrap servers supporting both host and Docker env vars."""
    return (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS_LOCAL")
        or "localhost:29092"
    )


def get_kafka_cleaned_topic() -> str:
    """Resolve the cleaned events input topic name."""
    return os.getenv("KAFKA_TOPIC_CLEANED") or "crashes.cleaned"


def get_kafka_dlq_topic() -> str:
    """Resolve the dead-letter queue topic name for contract violations."""
    return os.getenv("KAFKA_TOPIC_DLQ") or "crashes.dlq"


def get_postgres_config() -> Dict[str, Any]:
    """Read PostgreSQL connection settings from project environment variables."""
    load_project_env()
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "airplane_crashes_db"),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    }
