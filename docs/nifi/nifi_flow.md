# Apache NiFi Environment Setup and PoC Flow

**Task:** S1-03 — Apache NiFi Environment Setup & PoC Flow  
**Owner:** Ebrahim — ETL Engineer  
**NiFi version:** `1.23.2`  
**Kafka / Zookeeper:** Confluent Platform `7.4.0`

## Purpose and current PoC

The Process Group **Aircraft Accidents ETL** contains a small learning flow. It generates a sample aircraft accident as JSON, extracts two fields into FlowFile attributes, adds ETL metadata, and logs the attributes.

| Order | Processor | What it does | Relationship |
|---|---|---|---|
| 1 | `GenerateFlowFile` — Generate Sample Accident JSON | Creates one sample JSON FlowFile every 5 seconds. | `success` → EvaluateJsonPath |
| 2 | `EvaluateJsonPath` — Extract Accident Attributes | Extracts `event_id` and `country` into FlowFile attributes. | `matched` → UpdateAttribute |
| 3 | `UpdateAttribute` — Add ETL Timestamp | Adds `etl.processed_at` and `etl.stage=poc` as FlowFile attributes. The JSON content remains unchanged. | `success` → LogAttribute |
| 4 | `LogAttribute` — Log Processed Attributes | Logs FlowFile properties for inspection. | `success` auto-terminated |

The PoC is not the production ETL: it does not read from or publish to Kafka, validate arbitrary records, or route bad records to a DLQ. Those steps belong to the integrated flow planned for S1-10.

## Kafka processors to inspect

The NiFi 1.23.2 Kafka processor properties were reviewed for the planned S1-10 flow. The table records recommended settings for that flow; these processors are not part of the current PoC, and no Kafka messages were consumed or published during this test.

| Processor | Setting | Value for the team flow | Notes |
|---|---|---|---|
| Both | `Kafka Brokers` | `kafka:9092` | Docker-internal broker address. Use `PLAINTEXT` for the Compose listener. |
| `ConsumeKafka_2_6` | `Topic Name(s)` | `crashes.raw` | Input topic for raw crash events. |
| `ConsumeKafka_2_6` | `Group ID` | `aircraft-accidents-nifi` | Stable, dedicated consumer-group ID; use the same value across restarts of this flow. |
| `ConsumeKafka_2_6` | `Offset Reset` | `earliest` for a new group when retained messages should be replayed | This setting applies when the group has no valid committed offset. NiFi's default is `latest`; choose it when a fresh group should receive only new messages. Allowed values are `earliest`, `latest`, and `none`. |
| `PublishKafka_2_6` — valid branch | `Topic Name` | `crashes.cleaned` | Destination for records that pass validation. |
| `PublishKafka_2_6` — invalid branch | `Topic Name` | `crashes.dlq` | Destination for malformed or invalid records. Use a separate publisher or a topic expression after routing. |
| Both publishers | `Delivery Guarantee` | `Guarantee Replicated Delivery` | NiFi's default; waits for Kafka acknowledgement according to the topic's replication configuration. The Compose setup has one broker; if a topic uses replication factor `1`, it has no second broker replica to protect against loss of that broker. |

NiFi's `ConsumeKafka_2_6` supports the listed offset-reset choices; its documented default is `latest`. `PublishKafka_2_6` offers best-effort, single-node, and replicated delivery guarantees, with replicated delivery as the default. See the [NiFi 1.23.2 ConsumeKafka_2_6 reference](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.23.2/org.apache.nifi.processors.kafka.pubsub.ConsumeKafka_2_6/index.html) and [PublishKafka_2_6 reference](https://nifi.apache.org/docs/nifi-docs/components/org.apache.nifi/nifi-kafka-2-6-nar/1.23.2/org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6/index.html).

## Start the team environment

From the repository root, start NiFi and its Kafka dependencies with the team Compose file:

```powershell
docker compose -f infrastructure/docker-compose.yml up -d zookeeper kafka nifi
```

Check service status:

```powershell
docker compose -f infrastructure/docker-compose.yml ps
```

Open [https://localhost:8443/nifi](https://localhost:8443/nifi). Use the `NIFI_USERNAME` and `NIFI_PASSWORD` values configured for the environment. The local development certificate may trigger a browser warning.

## Verify the PoC

Open **Aircraft Accidents ETL**, start the four PoC processors, and confirm that FlowFiles move through the chain and the queues return to zero. In the LogAttribute output, confirm these attributes are present:

- `event_id=POC-ACC-0001`
- `country=Egypt`
- `etl.processed_at` with a generated timestamp
- `etl.stage=poc`

After the check, stop the processors. The generator otherwise continues creating a sample FlowFile every five seconds. The latest verification screenshot showed all four processors stopped and every queue at `0`.

## Exported flow

The NiFi flow definition is [`../../nifi/flows/poc_flow.json`](../../nifi/flows/poc_flow.json). It contains the **Aircraft Accidents ETL** Process Group and the four PoC processors, exported from NiFi `1.23.2`. Import it with NiFi's **Upload flow definition** action, then review the group before starting it.
