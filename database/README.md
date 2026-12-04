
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
It cleans out-of-range coordinates to `NULL`, replaces missing countries with
`Unknown`, adds or renames the coordinate constraints, validates them, and
enforces `country NOT NULL`.

## Idempotent Upsert Query

The following query inserts new accident records or updates existing records using `event_id`:

```sql
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries, updated_at
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    COALESCE(?, 0), COALESCE(?, 0), COALESCE(?, 0), CURRENT_TIMESTAMP
)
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
    fatal_injuries = COALESCE(EXCLUDED.fatal_injuries, 0),
    serious_injuries = COALESCE(EXCLUDED.serious_injuries, 0),
    minor_injuries = COALESCE(EXCLUDED.minor_injuries, 0),
    updated_at = CURRENT_TIMESTAMP;
```

The `?` markers are JDBC `PreparedStatement` parameters. The conflict target is
the primary key `event_id`, so replaying a batch updates the existing row rather
than creating a duplicate. Missing injury counts are stored as `0` on both
inserts and updates.

## PostgreSQL Connection Strings

Connection settings are stored in `infrastructure/.env`. PySpark can use JDBC:

```text
# From a container on the Docker network
jdbc:postgresql://postgres:5432/airplane_crashes_db

# From a local PySpark process on the Windows host
jdbc:postgresql://localhost:5432/airplane_crashes_db
```

Set the JDBC `user` and `password` options from `POSTGRES_USER` and
`POSTGRES_PASSWORD` in `infrastructure/.env`; never commit `.env` or put
credentials in source code.

## Testing & Evidence

Executed against a disposable PostgreSQL 15 container (`postgres:15-alpine`).
The migration was run twice against both a freshly initialized schema and
legacy schemas; the legacy cases included invalid coordinates, a missing
country, and PostgreSQL-generated coordinate constraint names.

```text
=== Apply 001_create_tables.sql to fresh database ===
CREATE TABLE
COMMENT
COMMENT
CREATE INDEX
CREATE INDEX
CREATE INDEX

=== Apply migration twice to fresh schema ===
BEGIN
UPDATE 0
UPDATE 0
UPDATE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
BEGIN
UPDATE 0
UPDATE 0
UPDATE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT

=== Apply migration twice to legacy schema with invalid existing data ===
BEGIN
UPDATE 1
UPDATE 1
UPDATE 1
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
BEGIN
UPDATE 0
UPDATE 0
UPDATE 0
DO
ALTER TABLE
ALTER TABLE
ALTER TABLE
COMMIT
  event_id  | country | latitude | longitude
------------+---------+----------+-----------
 LEGACY-001 | Unknown |          |
(1 row)

         conname         | convalidated
-------------------------+--------------
 accidents_pkey          | t
 chk_accidents_latitude  | t
 chk_accidents_longitude | t
(3 rows)

CREATE DATABASE
CREATE TABLE
INSERT 0 1
BEGIN
UPDATE 0
UPDATE 0
UPDATE 0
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

=== Test idempotent upsert with changed values and NULL injury counts ===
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
names, with each constraint reported as validated. The upsert replay kept one
row for `UPSERT-TEST-001`, changed its country, advanced `updated_at`, and stored
NULL injury counts as zero.

Never commit `.env` or share database passwords.
