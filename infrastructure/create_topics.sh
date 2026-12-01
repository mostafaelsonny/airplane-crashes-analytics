#!/usr/bin/env bash
# ==============================================================================
# Real-Time Airplane Crashes Analytics — Kafka Topics Creation Script
# Author : Rovan (Infrastructure Engineer)
# Task   : S1-09 — Kafka Topics & Networking Configuration
# Description : Idempotent script to initialize required Kafka topics with
#               custom partitions, replication factor, and retention policies.
# ==============================================================================

set -eo pipefail

BOOTSTRAP_SERVER="${1:-localhost:9092}"
MAX_WAIT_SECONDS=60
WAIT_INTERVAL=3

echo "=========================================================="
echo "  Airplane Crashes Analytics - Kafka Topics Initialization"
echo "  Target Bootstrap Server: ${BOOTSTRAP_SERVER}"
echo "=========================================================="

# 1. Wait for Kafka Broker to become available
echo "[INFO] Checking Kafka broker availability at ${BOOTSTRAP_SERVER}..."
elapsed=0
until kafka-topics --bootstrap-server "${BOOTSTRAP_SERVER}" --list > /dev/null 2>&1; do
    if [ "${elapsed}" -ge "${MAX_WAIT_SECONDS}" ]; then
        echo "[ERROR] Timed out waiting for Kafka broker after ${MAX_WAIT_SECONDS} seconds."
        exit 1
    fi
    echo "[WAIT] Kafka broker not ready yet. Retrying in ${WAIT_INTERVAL}s... (${elapsed}s/${MAX_WAIT_SECONDS}s)"
    sleep "${WAIT_INTERVAL}"
    elapsed=$((elapsed + WAIT_INTERVAL))
done
echo "[SUCCESS] Kafka broker is ready!"

# ------------------------------------------------------------------------------
# Function: create_or_configure_topic
# Arguments:
#   $1: Topic name
#   $2: Partitions
#   $3: Replication factor
#   $4: Retention (ms)
#   $5: Retention (bytes per partition)
#   $6: Segment size (bytes) — must be <= retention.bytes for size-based cleanup
# ------------------------------------------------------------------------------
create_or_configure_topic() {
    local topic="$1"
    local partitions="$2"
    local replication="$3"
    local retention_ms="$4"
    local retention_bytes="$5"
    local segment_bytes="${6:-1073741824}"

    echo "----------------------------------------------------------"
    echo "[TOPIC] Configuring topic: ${topic}"
    echo "        Partitions: ${partitions} | Replication: ${replication}"
    echo "        Retention MS: ${retention_ms} (~$(( retention_ms / 86400000 )) days)"
    echo "        Retention Bytes: ${retention_bytes} bytes | Segment Bytes: ${segment_bytes} bytes"

    # Create topic if not exists
    kafka-topics --bootstrap-server "${BOOTSTRAP_SERVER}" \
        --create --if-not-exists \
        --topic "${topic}" \
        --partitions "${partitions}" \
        --replication-factor "${replication}" \
        --config retention.ms="${retention_ms}" \
        --config retention.bytes="${retention_bytes}" \
        --config segment.bytes="${segment_bytes}"

    # Enforce/update configurations in case topic already existed
    kafka-configs --bootstrap-server "${BOOTSTRAP_SERVER}" \
        --entity-type topics --entity-name "${topic}" \
        --alter \
        --add-config retention.ms="${retention_ms}",retention.bytes="${retention_bytes}",segment.bytes="${segment_bytes}"

    echo "[SUCCESS] Topic '${topic}' is verified and configured."
}

# ------------------------------------------------------------------------------
# Topic 1: crashes.raw
# Purpose: Raw ingested aircraft accident events from Python Producer.
# Partitions: 3 (Enables parallel processing by downstream NiFi/Spark consumers)
# Replication: 1 (Single-broker dev setup)
# Retention: 7 days (604,800,000 ms) | 1 GB per partition | Segment: 1 GB
# ------------------------------------------------------------------------------
create_or_configure_topic "crashes.raw" 3 1 604800000 1073741824 1073741824

# ------------------------------------------------------------------------------
# Topic 2: crashes.cleaned
# Purpose: Validated, enriched, and schema-compliant events output by NiFi.
# Partitions: 3 (Matches raw partitions for smooth stream transformations)
# Replication: 1
# Retention: 7 days (604,800,000 ms) | 1 GB per partition | Segment: 1 GB
# ------------------------------------------------------------------------------
create_or_configure_topic "crashes.cleaned" 3 1 604800000 1073741824 1073741824

# ------------------------------------------------------------------------------
# Topic 3: crashes.dlq (Dead Letter Queue)
# Purpose: Malformed, corrupt, or contract-violating records quarantined for review.
# Partitions: 1 (Sequential ordering of error events for diagnosis)
# Replication: 1
# Retention: 14 days (1,209,600,000 ms) | 512 MB | Segment: 256 MB (<= retention.bytes)
# ------------------------------------------------------------------------------
create_or_configure_topic "crashes.dlq" 1 1 1209600000 536870912 268435456

echo "=========================================================="
echo "  All Topics Created Successfully! Current Cluster Topics:"
echo "=========================================================="
kafka-topics --bootstrap-server "${BOOTSTRAP_SERVER}" --list
echo "=========================================================="
