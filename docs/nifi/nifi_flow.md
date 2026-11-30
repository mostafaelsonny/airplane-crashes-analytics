# Apache NiFi Environment Setup and PoC Flow

**Task:** S1-03 — Apache NiFi Environment Setup & PoC Flow  
**Owner:** Ebrahim — ETL Engineer  
**NiFi:** `apache/nifi:1.23.2` (the version pinned by the team Compose file)  
**Kafka / Zookeeper:** Confluent Platform `7.4.0`

## Purpose

This learning flow generates an aircraft accident JSON FlowFile, extracts `event_id` and `country` as FlowFile attributes, adds ETL metadata, and logs the result. It does not consume from or publish to Kafka; Kafka integration belongs to the later end-to-end ETL task.

## Start the team environment

The shared infrastructure definition is `infrastructure/docker-compose.yml`. From the repository root, start the team services with:

```powershell
docker compose -f infrastructure/docker-compose.yml up -d zookeeper kafka nifi
```

Check startup and service health:

```powershell
docker compose -f infrastructure/docker-compose.yml ps
```

Open [https://localhost:8443/nifi](https://localhost:8443/nifi). Use `NIFI_USERNAME` and `NIFI_PASSWORD` from `infrastructure/.env`, if configured; otherwise the Compose defaults are `admin` and `AdminPassword123!`. The browser may warn that the local development certificate is self-signed. Confirm only for this `localhost` service.

The team Compose file is pinned to NiFi **1.23.2**. This PoC was created, run, and exported from that version. Any older local NiFi container is separate and should remain stopped while the team stack uses port `8443`. This flow and its JSON export do not depend on a workstation-specific Compose override.

## Process Group

The root-level Process Group is named **Aircraft Accidents ETL**. Its description identifies it as a sandbox for generating a sample accident JSON FlowFile, extracting attributes, adding ETL metadata, and logging the result.

A **Process Group** is a canvas boundary for related processors and connections. A **FlowFile** is NiFi's unit of data: it carries the JSON content and attributes such as `event_id`, `country`, and `etl.processed_at`. **Relationships** such as `success` and `matched` decide which connection queue receives a FlowFile.

## PoC processor chain

| Order | Processor | Configuration | Relationship |
|---|---|---|---|
| 1 | `GenerateFlowFile` — Generate Sample Accident JSON | Scheduling period: `5 sec`; content format: text; MIME type: `application/json`; custom text is the JSON sample below | `success` → EvaluateJsonPath |
| 2 | `EvaluateJsonPath` — Extract Accident Attributes | Destination: FlowFile attributes; dynamic properties: `event_id` = `$.event_id`, `country` = `$.country` | `matched` → UpdateAttribute; `failure` and `unmatched` auto-terminated for this known-valid sample |
| 3 | `UpdateAttribute` — Add ETL Timestamp | `etl.processed_at` = `${now():format("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")}`; `etl.stage` = `poc` | `success` → LogAttribute |
| 4 | `LogAttribute` — Log Processed Attributes | Log FlowFile properties at `info`; payload logging disabled | `success` auto-terminated |

The generator's sample JSON:

```json
{
  "event_id": "POC-ACC-0001",
  "event_date": "2026-11-30",
  "event_time": "14:00:00",
  "country": "Egypt",
  "location": "Cairo",
  "latitude": 30.0444,
  "longitude": 31.2357,
  "aircraft_make": "Boeing",
  "aircraft_model": "737-800",
  "injury_severity": "Non-Fatal",
  "fatal_injuries": 0,
  "serious_injuries": 1,
  "minor_injuries": 2
}
```

## Kafka processors to inspect

The Compose network exposes Kafka to NiFi at `kafka:9092`. The NiFi 1.23.2 image provides `ConsumeKafka_2_6` and `PublishKafka_2_6`. For the later production flow, consume from `crashes.raw`, validate and route records, then publish valid records to `crashes.cleaned` and invalid records to `crashes.dlq`. Kafka processors are not connected or enabled in this PoC.

## Validate and stop the PoC

Start the Process Group and confirm the GenerateFlowFile counter increases about every five seconds, FlowFiles pass through the chain, and all three queues drain. Inspect Data Provenance or a FlowFile's attributes and confirm `event_id`, `country`, `etl.processed_at`, and `etl.stage`. Check Bulletins and NiFi logs if any processor is invalid.

After checking the flow, stop the Process Group to stop periodic sample generation. For the verified run, all four processors were valid and stopped, 20 FlowFiles had passed through the chain, and all three queues were empty. This is a low-volume test and should not create backpressure.

## Exported flow

The importable NiFi JSON flow definition is [`../../nifi/flows/poc_flow.json`](../../nifi/flows/poc_flow.json). It was downloaded from the running NiFi 1.23.2 Process Group and contains four processors using the `1.23.2` processor bundles. In NiFi, use the canvas or Process Group menu's **Upload flow definition** action to import it, then review the group before starting it.

## Verification status

- NiFi Web UI/API responded at `https://localhost:8443/nifi` on version `1.23.2`.
- The **Aircraft Accidents ETL** Process Group contains the four processors listed above.
- All processors were stopped after the check; their run status was `Stopped` and the three connection queues each contained `0` FlowFiles.
- The exported JSON contains the live group's four processors and uses bundle version `1.23.2`.
- Kafka processor availability was inspected; Kafka consumption and publication were not part of this PoC and were not tested.
