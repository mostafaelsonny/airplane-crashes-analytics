# Apache NiFi ETL Flow Documentation

**Tasks:**
- `S1-03` — Apache NiFi Environment Setup & PoC Flow (`poc_flow.json`)
- `S1-10` — Apache NiFi Production ETL Flow Implementation & Routing (`aircraft_accidents_etl.json`)

**Owner:** Ebrahim — ETL Engineer  
**NiFi Version:** `1.23.2`  
**Kafka / Zookeeper:** Confluent Platform `7.4.0`

---

## 1. Producer ↔ NiFi Boundary (`data_contract.md` §3 & §4)

Per [`docs/data/data_contract.md`](../data/data_contract.md) §3 and §4:
- **Producer (`crashes.raw`):** Publishes raw NTSB payloads containing source column names (`ev_id`, `ev_date`, `ev_time`, `ev_country`, `ev_city`, `ev_state`, `ev_highest_injury`, `inj_tot_f/s/m`, `Aircraft`, plus extra source columns) without applying the cleaned contract schema.
- **Apache NiFi (Main ETL Engine):** Consumes `crashes.raw`, normalizes raw NTSB payloads (or pre-mapped records) into the strict 13-field contract object, drops all extra source properties (`additionalProperties: false`), validates against the Data Contract JSON Schema (`DRAFT_2020_12`) plus strict calendar date checks, and routes valid records to `crashes.cleaned` and invalid/malformed records to `crashes.dlq` with `dlq.*` headers.

---

## 2. Production ETL Flow (`S1-10`: Consume → Normalize → Validate → Route)

```mermaid
flowchart TD
    Raw(["Kafka: crashes.raw"]) --> Consume["1. ConsumeKafka_2_6<br/>Consume crashes.raw<br/>(group: nifi-aircraft-etl-group)"]
    Consume -->|success| Norm["2. ExecuteGroovyScript<br/>Normalize NTSB to Contract<br/>(13-field whitelist, drop extras)"]
    Norm -->|success| Validate["3. ValidateJson (DRAFT_2020_12)<br/>Validate Data Contract Schema"]
    CalCheck -->|valid| CleanAttr["5. UpdateAttribute<br/>Clean Temp Attributes<br/>(drop raw.payload)"]
    CalCheck -->|unmatched| RestoreRaw["7. ExecuteGroovyScript<br/>Restore Raw Payload for DLQ"]
    Norm -->|failure| RestoreRaw
    Validate -->|invalid / failure| RestoreRaw
    CleanAttr -->|success| PubClean["6. PublishKafka_2_6<br/>Publish crashes.cleaned<br/>(acks=all, key=event_id)"]
    RestoreRaw -->|success / failure| DlqTag["8. UpdateAttribute<br/>Tag DLQ Reason Header"]
    DlqTag -->|success| PubDlq["9. PublishKafka_2_6<br/>Publish crashes.dlq<br/>(acks=all, headers: dlq.*)"]
    PubClean --> Cleaned(["Kafka: crashes.cleaned"])
    PubDlq --> Dlq(["Kafka: crashes.dlq"])
```

### Processor Configuration Summary

| Order | Processor Name | Type | Key Properties | Routing |
|---|---|---|---|---|
| 1 | **Consume crashes.raw** | `ConsumeKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.raw`, Group ID: `nifi-aircraft-etl-group`, Offset Reset: `earliest`, Security: `PLAINTEXT` | `success` → Normalize NTSB to Contract |
| 2 | **Normalize NTSB to Contract** | `ExecuteGroovyScript` | Maps `ev_id`→`event_id`, `ev_date`→`YYYY-MM-DD`, `ev_time` (`HHMM`)→`HH:MM:SS`, `ev_country` code→English name (rejecting unknown codes like `ZZ` via `Locale.getISOCountries()`), `ev_city`+`ev_state`→`location`, DMS/string coords→JSON `number`, `Aircraft[Aircraft_Key=1]`→`aircraft_make`/`aircraft_model`, `ev_highest_injury`→`Fatal`/`Non-Fatal`/`Incident`/`null`, `inj_tot_f/s/m`→non-negative int (`null`→`0`), trims strings, and **drops all extra fields** (`additionalProperties: false`) | `success` → Validate Data Contract Schema; `failure` → Restore Raw Payload for DLQ |
| 3 | **Validate Data Contract Schema** | `ValidateJson` | `Schema Version`: `DRAFT_2020_12`, `JSON Schema`: embedded copy of [`docs/data/data_contract.schema.json`](../data/data_contract.schema.json) (`additionalProperties: false`, `enum`, numeric types & ranges, string lengths) | `valid` → Check Calendar Date; `invalid` / `failure` → Restore Raw Payload for DLQ |
| 4 | **Check Calendar Date** | `RouteOnAttribute` | Enforces strict `ResolverStyle.STRICT` calendar validity (`dlq.calendar_valid != 'false'`, rejecting impossible dates like `2026-02-30`) | `valid` → Clean Temp Attributes; `unmatched` → Restore Raw Payload for DLQ |
| 5 | **Clean Temp Attributes** | `UpdateAttribute` | Deletes temporary `raw.payload` and `dlq.calendar_valid` attributes from valid FlowFiles before publishing | `success` → Publish crashes.cleaned |
| 6 | **Publish crashes.cleaned** | `PublishKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.cleaned`, `acks`: **`all`**, Key: `${event_id}` | `success` / `failure` auto-terminated |
| 7 | **Restore Raw Payload for DLQ** | `ExecuteGroovyScript` | Restores original raw message from `raw.payload` into FlowFile content so `crashes.dlq` receives the **raw payload** per `data_contract.md` §4 | `success` / `failure` → Tag DLQ Reason Header |
| 8 | **Tag DLQ Reason Header** | `UpdateAttribute` | Adds `dlq.reason` (naming the failing field, fallback `'Data Contract schema validation failed'`), `dlq.source_topic=crashes.raw`, `dlq.rejected_at` | `success` → Publish crashes.dlq |
| 9 | **Publish crashes.dlq** | `PublishKafka_2_6` | Brokers: `kafka:9092`, Topic: `crashes.dlq`, `acks`: **`all`**, `Attributes to Send as Headers (Regex)`: `dlq\..*` | `success` / `failure` auto-terminated |

---

## 3. Transformation Sample (Raw NTSB Before → Contract After)

**Raw NTSB Input (`crashes.raw`):**
```json
{
  "ev_id": "NYC26LA099",
  "ev_date": "2026-02-14",
  "ev_time": "1546",
  "ev_country": "USA",
  "ev_city": "Englewood",
  "ev_state": "CO",
  "ev_highest_injury": "FATL",
  "inj_tot_f": 2,
  "inj_tot_s": 0,
  "inj_tot_m": 1,
  "latitude": "39-38-51.0000N",
  "longitude": "104-50-53.0000W",
  "aircraft_make": "CESSNA",
  "aircraft_model": "170B",
  "Aircraft_Key": 1,
  "ev_type": "ACC"
}
```

**Normalized Contract Output (`crashes.cleaned` — extra fields dropped):**
```json
{
  "event_id": "NYC26LA099",
  "event_date": "2026-02-14",
  "event_time": "15:46:00",
  "country": "United States",
  "location": "Englewood, CO",
  "latitude": 39.6475,
  "longitude": -104.848056,
  "aircraft_make": "CESSNA",
  "aircraft_model": "170B",
  "injury_severity": "Fatal",
  "fatal_injuries": 2,
  "serious_injuries": 0,
  "minor_injuries": 1
}
```

**Rejected / DLQ Records (`crashes.dlq` with Kafka Headers):**
- Impossible calendar date (`"ev_date": "2026-02-30"`), invalid `injury_severity` (`"XYZ"` or `"Unknown"`), boolean/out-of-range coordinates (`"latitude": true` or `91`), missing required fields (`"ev_id": ""`), or malformed JSON (`{broken_ntsb`) are routed to `crashes.dlq` with headers `dlq.source_topic=crashes.raw`, `dlq.rejected_at`, and `dlq.reason` identifying the failing field(s).

---

## 4. Start & Verify the Environment

```powershell
docker compose -f infrastructure/docker-compose.yml up -d
```

Open NiFi UI at [https://localhost:8443/nifi](https://localhost:8443/nifi) (`admin` / `AdminPassword123!`).

```powershell
# Inspect cleaned messages
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crashes.cleaned --from-beginning --timeout-ms 5000

# Inspect DLQ messages with headers
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic crashes.dlq --from-beginning --property print.headers=true --timeout-ms 5000
```

---

## 5. Screenshots (Production Flow Running)

- **Ingestion & Validation:**
  ![NiFi ETL Flow Top](screenshots/etl_flow_top.png)

- **Transformation & Routing:**
  ![NiFi ETL Flow Bottom](screenshots/etl_flow_bottom.png)

---

## 6. Exported Flow Definitions

- **Production ETL Flow (`S1-10`):** [`../../nifi/flows/aircraft_accidents_etl.json`](../../nifi/flows/aircraft_accidents_etl.json)
- **Initial PoC Flow (`S1-03`):** [`../../nifi/flows/poc_flow.json`](../../nifi/flows/poc_flow.json)
