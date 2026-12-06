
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

## Testing & Evidence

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
