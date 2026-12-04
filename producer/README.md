# NTSB Aviation Accidents – Kafka Producer

## 1. Overview

The Python Producer reads pre-extracted NTSB aviation accident records from JSON files, serializes them into JSON messages, and publishes them to Apache Kafka.

It supports:
- Test Mode
- Full Mode
- Continuous Streaming Mode
- Configurable message delivery speed
- Configurable batch size
- Kafka retry and reconnection handling
- Delivery logging with Event ID, Partition, and Offset
- Graceful shutdown

## 2. Project Structure

```text
producer/
├── README.md
├── requirements.txt
└── src/
    ├── __init__.py
    └── producer.py
```

## 3. Requirements

- Python 3.11+
- Apache Kafka
- Docker (for the project infrastructure)

## 4. Installation

Run these commands from the project root:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r producer/requirements.txt
```

## 5. Environment Configuration

The Producer loads environment variables from both the project root .env file and infrastructure/.env.

To configure the environment, copy the example file:

Copy-Item infrastructure/.env.example infrastructure/.env

For running the Producer from the Windows host, the following Kafka settings are used:

KAFKA_BOOTSTRAP_SERVERS_LOCAL=localhost:29092
KAFKA_TOPIC_RAW=crashes.raw

The default Kafka bootstrap server is localhost:29092, and the default topic is crashes.raw.

For Docker containers, the internal Kafka address is kafka:9092.

Never commit the actual .env file.
## 6. Running the Producer

### Test Mode

```powershell
python producer/src/producer.py --mode test
```

### Full Mode

```powershell
python producer/src/producer.py --mode full --full-file tests/integration/data/sample_accidents.json
```

### Continuous Streaming Mode

```powershell
python producer/src/producer.py --mode continuous --file tests/integration/data/sample_accidents.json
```

Continuous mode repeats the dataset until the user stops the application using `Ctrl + C`.

## 7. Configurable Parameters

| Parameter | Description | Default |
|---|---|---|
| `--mode` | test, full, or continuous | test |
| `--speed` | Records sent per second | 1 |
| `--batch-size` | Records per batch | 10 |
| `--file` | JSON sample file | Auto-detected |
| `--full-file` | JSON file used in full mode | Required in full mode |
| `--topic` | Kafka destination topic | crashes.raw |

Example:

```powershell
python producer/src/producer.py --mode test --speed 2 --batch-size 5
```

**Note:** Batch size controls the number of records in each batch; it does not limit the total number of records sent.

## 8. Logging and Error Handling

The Producer logs:
- Successfully sent records and their Event IDs.
- Kafka topic, partition, and offset.
- Failed delivery attempts and error messages.
- Connection retry attempts.
- Batch completion and total sent records.
- Graceful shutdown events.

The Producer uses retry handling and exponential backoff to recover from temporary Kafka connection failures.

## 9. Testing

The following scenarios have been tested:

- Single-record delivery.
- Batch processing with different batch sizes.
- Configurable streaming speed.
- Full mode with a JSON dataset.
- Continuous streaming.
- Kafka connection and reconnection.
- Successful message consumption.
- No data loss and no duplicates in the tested delivery scenario.
- Graceful shutdown using Ctrl + C.

## 10. Data Contract

The Producer follows the officially approved project Data Contract defined in docs/data/data_contract.md.

The input JSON records use the agreed field names and data types.

The integration sample file tests/integration/data/sample_accidents.json contains 100 records that have been reviewed and verified against the approved Data Contract.

The Producer serializes the input records into JSON messages and publishes them to the configured Kafka topic.

## 11. Shutdown

Press `Ctrl + C` to stop the Producer gracefully.

The application closes its Kafka connection and reports the total number of successfully sent records.

## 12. Infrastructure & Network Verification Notes

- Speed calculation: `--speed N` sends `N` records per second (e.g. `--speed 2` sends one record every `0.5s`; `--speed 0` disables throttling).
- Failover verification: Tested against mid-stream `kafka` container stop/start via `localhost:29092`; Producer automatically recovered via exponential backoff and delivered all 100 sample records cleanly.
- For multi-container network audit results and container troubleshooting, see [docs/infrastructure/network_audit.md](../docs/infrastructure/network_audit.md) and [docs/infrastructure/environment_setup.md](../docs/infrastructure/environment_setup.md).