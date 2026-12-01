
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

For existing databases, apply migrations in order.

Migration file:

`database/migrations/002_add_schema_constraints.sql`

This migration adds:
- NOT NULL constraint on `country`.
- Latitude range constraint.
- Longitude range constraint.

**Note:** Do not apply this migration again if its constraints already exist.

## Idempotent Upsert Query

The following query inserts new accident records or updates existing records using `event_id`:

```sql
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries, updated_at
) VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP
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
    fatal_injuries = EXCLUDED.fatal_injuries,
    serious_injuries = EXCLUDED.serious_injuries,
    minor_injuries = EXCLUDED.minor_injuries,
    updated_at = CURRENT_TIMESTAMP;
```

## Connection Configuration

Connection settings are stored in `infrastructure/.env`.

- **From Docker containers:** Host is `postgres`, port is `5432`.
- **From the host machine:** Host is `localhost`, port is `5432`.
- **Database:** `airplane_crashes_db`.
- **Username and password:** Use `POSTGRES_USER` and `POSTGRES_PASSWORD` from the `.env` file.

Never commit `.env` or share database passwords.
