
# PostgreSQL Database Module

## Database Configuration

- **Database:** `airplane_crashes_db`
- **DBMS:** PostgreSQL 15
- **Owner:** Monzer (Database Engineer)

## Accidents Table

The `accidents` table stores processed airplane crash records.

- **Primary Key:** `event_id`
- **Required Fields:** `event_id`, `event_date`, `country`
- **Injury Constraints:** All injury counts must be greater than or equal to zero.
- **Latitude Range:** -90 to 90.
- **Longitude Range:** -180 to 180.
- **Indexes:** `event_date`, `country`, `aircraft_make`.

## Database Initialization

The initial schema is defined in:

`database/init/001_create_tables.sql`

This script creates the `accidents` table, its constraints, and indexes.

## Database Migrations

The initialization scripts in `database/init/` run only when PostgreSQL first
creates its data volume. For a database that is already running, apply the
migration from PowerShell at the repository root:

```powershell
Get-Content database/migrations/002_add_schema_constraints.sql -Raw | docker exec -i postgres psql -U postgres -d airplane_crashes_db
```

If `POSTGRES_USER` or `POSTGRES_DB` differs from the defaults, replace `postgres`
or `airplane_crashes_db` with the values from `infrastructure/.env`.

Migration `002_add_schema_constraints.sql` is transactional and safe to rerun.
It cleans out-of-range coordinates to `NULL`, deletes legacy rows with a missing
country because they violate the required-field contract, adds or renames the
coordinate constraints, validates them, and enforces `country NOT NULL`. New
invalid events are routed to `crashes.dlq` before reaching PostgreSQL.

From the repository root, apply the migration to the running Compose database:

```sh
make migrate
```

For non-default database or user names, pass Make variables, for example
`make migrate POSTGRES_USER=airplane_app POSTGRES_DB=airplane_crashes_db`.

## Idempotent Upsert Query

Spark currently writes through `psycopg2.extras.execute_values` in
`spark/src/postgres_writer.py`. This is the SQL statement used by that writer;
`execute_values` expands `VALUES %s` using its row template:

```sql
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries, updated_at
) VALUES %s
ON CONFLICT (event_id) DO UPDATE SET
    event_date = EXCLUDED.event_date,
    event_time = EXCLUDED.event_time,
    country = EXCLUDED.country,
    location = EXCLUDED.location,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    aircraft_make = EXCLUDED.aircraft_make,
    aircraft_model = EXCLUDED.aircraft_model,
    injury_severity = EXCLUDED.injury_severity,
    fatal_injuries = EXCLUDED.fatal_injuries,
    serious_injuries = EXCLUDED.serious_injuries,
    minor_injuries = EXCLUDED.minor_injuries,
    updated_at = CURRENT_TIMESTAMP;
```

The writer supplies the matching row template (13 parameters plus the timestamp):

```python
template = "(%s, %s::date, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)"
execute_values(cur, UPSERT_ACCIDENTS_SQL, rows, template=template)
```

`row_to_tuple` normalizes missing or negative injury counts to `0` in Python
with `_non_negative_or_zero` before calling `execute_values`; the SQL itself
does not use `COALESCE`. The conflict target is the primary key `event_id`, so
replaying a batch updates the existing row rather than creating a duplicate.

## PostgreSQL Connection Strings

Connection settings are stored in `infrastructure/.env`. The current Spark
writer uses `psycopg2` with `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`,
`POSTGRES_USER`, and `POSTGRES_PASSWORD`; it does not use JDBC. These JDBC URLs
are an alternative for a Spark implementation that uses the JDBC data source:

```text
# From a container on the Docker network
jdbc:postgresql://postgres:5432/airplane_crashes_db

# From a local PySpark process on the Windows host
jdbc:postgresql://localhost:5432/airplane_crashes_db
```

For the optional JDBC approach, set `user` and `password` from `POSTGRES_USER` and
`POSTGRES_PASSWORD` in `infrastructure/.env`; never commit `.env` or put
credentials in source code.

## Production Table and Spark Connection Helper (S1-13)

`database/init/001_create_tables.sql` is the production table definition and
matches the cleaned-event contract, including `country NOT NULL`, named
coordinate/injury checks, and the three analysis indexes. For an existing
volume, run migration `002` before the writer starts.

Spark uses `get_postgres_config()` from `spark/src/env_config.py`; it loads the
root `.env` and `infrastructure/.env` and returns the connection parameters
consumed by `psycopg2.connect(**config)`. Use these host values:

| Spark process location | `POSTGRES_HOST` | Port |
|---|---|---:|
| Windows / local host | `localhost` | `5432` |
| Container on `airplane_network` | `postgres` | `5432` |

Set `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` from the local
environment file. The compose defaults (`postgres` user and password) are for
local development only. Never put real credentials in the repository. The
current writer uses psycopg2, not JDBC; the JDBC URLs above are alternatives for
a future JDBC-based Spark writer.

### Run the PostgreSQL Upsert Verification

The psql script inserts one test event, replays the same `event_id` with changed
values, verifies that one row remains and `updated_at` advanced, inserts a
100-row batch, verifies that negative injury counts are rejected, then removes
its `S113-TEST-` rows. Run it against the development/test database from the
repository root:

```powershell
Get-Content database/tests/test_upsert.sql -Raw | docker exec -i postgres psql -v ON_ERROR_STOP=1 -U postgres -d airplane_crashes_db
```

If the container uses non-default `POSTGRES_USER` or `POSTGRES_DB`, pass those
values to `psql`. The Spark writer integration test exercises the production
`write_to_postgres` function against a real PostgreSQL instance (CI enables it
automatically):

```powershell
$env:POSTGRES_INTEGRATION_TESTS = "1"
python -m pytest database/tests/test_postgres_upsert.py -v
```

The integration test confirms the 100-row write, replays one row with updated
values, checks the row count remains 100 and `updated_at` advances, then cleans
up its UUID-scoped test events. It also checks that PostgreSQL rejects a
negative injury count.

## Testing & Evidence

The S1-13 SQL verification was run against the healthy PostgreSQL 15 Compose
container. It inserted an event, replayed its `event_id` with changed values,
asserted exactly one updated row and an advanced `updated_at`, inserted 100
batch rows, verified the non-negative injury CHECK, and deleted all 101 test
rows afterward. Terminal output:

```text
=== Insert one event ===
INSERT 0 1
       event_id       | country | fatal_injuries | serious_injuries | minor_injuries
 S113-TEST-UPSERT-001 | Egypt   |              0 |                1 |              2

=== Replay the event with changed values ===
INSERT 0 1
NOTICE:  Upsert assertion passed: one row, updated values, updated_at advanced
       event_id       |     country     | fatal_injuries | serious_injuries | minor_injuries | updated_at_advanced
 S113-TEST-UPSERT-001 | Updated Country |              3 |                4 |              5 | t

=== Insert a 100-row batch ===
INSERT 0 100
NOTICE:  100-row batch assertion passed
 batch_row_count
-----------------
             100

=== Verify negative injury counts are rejected ===
NOTICE:  Negative injury count rejected by CHECK constraint
=== Clean up S1-13 test rows ===
DELETE 101
```

The live `\d+ accidents` inspection also showed all 15 contract columns,
`event_id` as primary key, `event_date` and `country` as NOT NULL, the three
analysis indexes, and validated coordinate/injury CHECK constraints. CI runs
the same production `write_to_postgres` function against its PostgreSQL service
through `database/tests/test_postgres_upsert.py`.

Verified against the healthy PostgreSQL 15 Compose container and temporary
databases that were dropped after each test. The migration was applied twice
to the project database and to legacy schemas with invalid coordinates, a
missing country, and PostgreSQL-generated coordinate constraint names.

```text
=== Legacy schema with invalid coordinates and missing country; run twice ===
BEGIN
UPDATE 1
UPDATE 1
DELETE 1
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
BEGIN
UPDATE 0
UPDATE 0
DELETE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
   event_id   | country | latitude | longitude
--------------+---------+----------+-----------
 VALID-LEGACY | Egypt   |       30 |        31
(1 row)

         conname         | convalidated
-------------------------+--------------
 chk_accidents_latitude  | t
 chk_accidents_longitude | t
(2 rows)

=== Legacy PostgreSQL-generated coordinate constraint names; run twice ===
BEGIN
UPDATE 0
UPDATE 0
DELETE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
BEGIN
UPDATE 0
UPDATE 0
DELETE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
         conname         | convalidated
-------------------------+--------------
 accidents_pkey          | t
 chk_accidents_latitude  | t
 chk_accidents_longitude | t
(3 rows)

=== Replay upsert with changed values and Python-normalized injury counts ===
INSERT 0 1
 pg_sleep
----------

(1 row)
INSERT 0 1
 row_count | updated_at_advanced |     country     | fatal_injuries | serious_injuries | minor_injuries
-----------+---------------------+-----------------+----------------+------------------+----------------
         1 | t                   | Updated Country |              0 |                0 |              4
(1 row)
```

The generated-name legacy case confirmed that `accidents_latitude_check` and
`accidents_longitude_check` were renamed to the canonical `chk_accidents_*`
names, with each constraint reported as validated. The legacy row with a NULL
country was removed, while its invalid coordinates were cleaned before
validation. The upsert replay kept one row, changed its country, advanced
`updated_at`, and stored the Python-normalized injury values (`0`, `0`, `4`).

Never commit `.env` or share database passwords.
