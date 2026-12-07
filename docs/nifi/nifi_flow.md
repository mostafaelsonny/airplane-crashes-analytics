# Apache NiFi ETL Flow Documentation

**Tasks:**
- `S1-03` — Apache NiFi Environment Setup & PoC Flow (`poc_flow.json`)
- `S1-10` — Apache NiFi Production ETL Flow Implementation & Routing (`aircraft_accidents_etl.json`)

**Owner:** Ebrahim — ETL Engineer  
**NiFi Version:** `1.23.2`  
**Kafka / Zookeeper:** Confluent Platform `7.4.0`

---

## 1. Production ETL Flow (`S1-10`)

The Process Group **Aircraft Accidents ETL** implements the real-time ETL pipeline between `crashes.raw`, `crashes.cleaned`, and `crashes.dlq` according to [`docs/data/data_contract.md`](../data/data_contract.md).

```mermaid
flowchart TD
    Raw(["Kafka: crashes.raw"]) --> Consume["1. ConsumeKafka_2_6<br/>Consume crashes.raw<br/>(group: nifi-aircraft-etl-group)"]
    Consume -->|success| Eval["2. EvaluateJsonPath<br/>Extract & Check JSON Fields"]
    Eval -->|matched| Route["3. RouteOnAttribute<br/>Validate Data Contract"]
    Eval -->|failure / unmatched| DlqTag["6. UpdateAttribute<br/>Tag DLQ Reason Header"]
    Route -->|valid| Jolt["4. JoltTransformJSON<br/>Clean & Normalize Record"]
    Route -->|unmatched| DlqTag
    Jolt -->|success| PubClean["5. PublishKafka_2_6<br/>Publish crashes.cleaned"]
    Jolt -->|failure| DlqTag
    DlqTag -->|success| PubDlq["7. PublishKafka_2_6<br/>Publish crashes.dlq<br/>(headers: dlq.*)"]
    PubClean --> Cleaned(["Kafka: crashes.cleaned"])
    PubDlq --> Dlq(["Kafka: crashes.dlq"])
```

### Processor Configuration Summary

| Order | Processor Name | Type | Key Properties | Routing |
|---|---|---|---|---|
| 1 | **Consume crashes.raw** | `ConsumeKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.raw`, Group ID: `nifi-aircraft-etl-group`, Offset Reset: `earliest`, Security: `PLAINTEXT` | `success` → Extract & Check JSON Fields |
| 2 | **Extract & Check JSON Fields** | `EvaluateJsonPath` | Destination: `flowfile-attribute`, extracts `event_id`, `event_date`, `event_time`, `country`, `latitude`, `longitude`, `aircraft_make`, `aircraft_model`, `injury_severity` | `matched` → Validate Data Contract; `failure`/`unmatched` → Tag DLQ Reason Header |
| 3 | **Validate Data Contract** | `RouteOnAttribute` | Validates non-empty `event_id` (<=50), ISO `event_date` (`YYYY-MM-DD`), non-empty `country` (<=100), optional `latitude` `[-90, 90]`, `longitude` `[-180, 180]`, and max lengths | `valid` → Clean & Normalize Record; `unmatched` → Tag DLQ Reason Header |
| 4 | **Clean & Normalize Record** | `JoltTransformJSON` | `jolt-transform-chain`: trims string fields (`event_id`, `event_date`, `country`, `location`, `aircraft_make`, `aircraft_model`, `injury_severity`) and defaults `null` injury counts (`fatal_injuries`, `serious_injuries`, `minor_injuries`) to `0` | `success` → Publish crashes.cleaned; `failure` → Tag DLQ Reason Header |
| 5 | **Publish crashes.cleaned** | `PublishKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.cleaned`, `acks`: `1`, Key: `${event_id}` | `success` / `failure` auto-terminated |
| 6 | **Tag DLQ Reason Header** | `UpdateAttribute` | Adds `dlq.reason`, `dlq.source_topic=crashes.raw`, `dlq.rejected_at` | `success` → Publish crashes.dlq |
| 7 | **Publish crashes.dlq** | `PublishKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.dlq`, `acks`: `1`, `Attributes to Send as Headers (Regex)`: `dlq\..*` | `success` / `failure` auto-terminated |

---

## 2. Transformation Sample (Before & After)

**Input (`crashes.raw`):**
```json
{
  "event_id": "20261029204086",
  "event_date": "2026-10-28",
  "event_time": "15:46:00",
  "country": "  United States  ",
  "location": "  Englewood  ",
  "latitude": null,
  "longitude": null,
  "aircraft_make": "  CESSNA  ",
  "aircraft_model": "170B",
  "injury_severity": null,
  "fatal_injuries": null,
  "serious_injuries": 0,
  "minor_injuries": 0
}
```

**Output (`crashes.cleaned`):**
```json
{
  "event_id": "20261029204086",
  "event_date": "2026-10-28",
  "event_time": "15:46:00",
  "country": "United States",
  "location": "Englewood",
  "latitude": null,
  "longitude": null,
  "aircraft_make": "CESSNA",
  "aircraft_model": "170B",
  "injury_severity": null,
  "fatal_injuries": 0,
  "serious_injuries": 0,
  "minor_injuries": 0
}
```

**Invalid / Malformed Record (`crashes.dlq` with Kafka Headers):**
- Headers: `dlq.source_topic=crashes.raw`, `dlq.rejected_at=2026-12-07T12:16:30.316Z`, `dlq.reason=Missing or empty event_id / malformed JSON`
- Payload: `{"event_date": "2026-10-28", "country": "Egypt", "location": "Cairo"}` (or `{broken_json_payload`)

---

## 3. Start & Verify the Environment

Start the team stack from the repository root:

```powershell
docker compose -f infrastructure/docker-compose.yml up -d
```

Open NiFi UI at [https://localhost:8443/nifi](https://localhost:8443/nifi) (`admin` / `AdminPassword123!`).

### Verify Kafka Routing

```powershell
# Inspect cleaned messages
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crashes.cleaned --from-beginning --max-messages 10

# Inspect DLQ messages with headers
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crashes.dlq --from-beginning --property print.headers=true --max-messages 5
```

---

## 4. Screenshots (Production Flow Running)

- **Ingestion & Validation (`ConsumeKafka_2_6` → `EvaluateJsonPath` → `RouteOnAttribute`):**
  ![NiFi ETL Flow Top](screenshots/etl_flow_top.png)

- **Transformation & Routing (`JoltTransformJSON` → `crashes.cleaned` / `crashes.dlq`):**
  ![NiFi ETL Flow Bottom](screenshots/etl_flow_bottom.png)

---

## 5. Exported Flow Definitions

- **Production ETL Flow (`S1-10`):** [`../../nifi/flows/aircraft_accidents_etl.json`](../../nifi/flows/aircraft_accidents_etl.json)
- **Initial PoC Flow (`S1-03`):** [`../../nifi/flows/poc_flow.json`](../../nifi/flows/poc_flow.json)
