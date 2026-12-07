-- Sprint 2 Analytical Summary Tables & Streaming Window Metrics
-- Idempotent migration safe to execute multiple times on existing databases.

BEGIN;

CREATE TABLE IF NOT EXISTS crashes_by_country (
    country VARCHAR(100) PRIMARY KEY,
    total_crashes INTEGER NOT NULL DEFAULT 0 CHECK (total_crashes >= 0),
    total_fatalities INTEGER NOT NULL DEFAULT 0 CHECK (total_fatalities >= 0),
    total_serious INTEGER NOT NULL DEFAULT 0 CHECK (total_serious >= 0),
    total_minor INTEGER NOT NULL DEFAULT 0 CHECK (total_minor >= 0),
    total_injuries INTEGER NOT NULL DEFAULT 0 CHECK (total_injuries >= 0),
    fatal_crashes INTEGER NOT NULL DEFAULT 0 CHECK (fatal_crashes >= 0),
    non_fatal_crashes INTEGER NOT NULL DEFAULT 0 CHECK (non_fatal_crashes >= 0),
    incident_crashes INTEGER NOT NULL DEFAULT 0 CHECK (incident_crashes >= 0),
    unknown_severity_crashes INTEGER NOT NULL DEFAULT 0 CHECK (unknown_severity_crashes >= 0),
    fatality_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS crashes_by_aircraft (
    aircraft_make VARCHAR(150) NOT NULL,
    aircraft_model VARCHAR(150) NOT NULL,
    total_crashes INTEGER NOT NULL DEFAULT 0 CHECK (total_crashes >= 0),
    total_fatalities INTEGER NOT NULL DEFAULT 0 CHECK (total_fatalities >= 0),
    total_serious INTEGER NOT NULL DEFAULT 0 CHECK (total_serious >= 0),
    total_minor INTEGER NOT NULL DEFAULT 0 CHECK (total_minor >= 0),
    fatal_crashes INTEGER NOT NULL DEFAULT 0 CHECK (fatal_crashes >= 0),
    non_fatal_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (aircraft_make, aircraft_model)
);

CREATE TABLE IF NOT EXISTS crashes_by_time (
    event_year INTEGER NOT NULL,
    event_month INTEGER NOT NULL CHECK (event_month BETWEEN 1 AND 12),
    period_start DATE NOT NULL,
    total_crashes INTEGER NOT NULL DEFAULT 0 CHECK (total_crashes >= 0),
    total_fatalities INTEGER NOT NULL DEFAULT 0 CHECK (total_fatalities >= 0),
    total_injuries INTEGER NOT NULL DEFAULT 0 CHECK (total_injuries >= 0),
    fatal_crashes INTEGER NOT NULL DEFAULT 0 CHECK (fatal_crashes >= 0),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (event_year, event_month)
);

CREATE TABLE IF NOT EXISTS crashes_geo_hotspots (
    hotspot_key VARCHAR(255) PRIMARY KEY,
    country VARCHAR(100) NOT NULL,
    location TEXT,
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    total_crashes INTEGER NOT NULL DEFAULT 0 CHECK (total_crashes >= 0),
    total_fatalities INTEGER NOT NULL DEFAULT 0 CHECK (total_fatalities >= 0),
    total_injuries INTEGER NOT NULL DEFAULT 0 CHECK (total_injuries >= 0),
    latest_event_date DATE,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS crashes_streaming_windows (
    window_type VARCHAR(30) NOT NULL CHECK (window_type IN ('tumbling_5m', 'sliding_10m_2m')),
    window_start TIMESTAMP WITH TIME ZONE NOT NULL,
    window_end TIMESTAMP WITH TIME ZONE NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    total_fatalities INTEGER NOT NULL DEFAULT 0 CHECK (total_fatalities >= 0),
    total_injuries INTEGER NOT NULL DEFAULT 0 CHECK (total_injuries >= 0),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_type, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_crashes_by_country_total
    ON crashes_by_country (total_crashes DESC);
CREATE INDEX IF NOT EXISTS idx_crashes_by_aircraft_total
    ON crashes_by_aircraft (total_crashes DESC);
CREATE INDEX IF NOT EXISTS idx_crashes_by_time_period
    ON crashes_by_time (period_start);
CREATE INDEX IF NOT EXISTS idx_crashes_geo_hotspots_country
    ON crashes_geo_hotspots (country);
CREATE INDEX IF NOT EXISTS idx_crashes_streaming_windows_end
    ON crashes_streaming_windows (window_type, window_end DESC);

COMMIT;
