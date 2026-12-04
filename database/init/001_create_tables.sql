
CREATE TABLE IF NOT EXISTS accidents (
    event_id VARCHAR(50) PRIMARY KEY,
    event_date DATE NOT NULL,
    event_time VARCHAR(20),
    country VARCHAR(100) NOT NULL,
    location TEXT,
    latitude DOUBLE PRECISION CONSTRAINT chk_accidents_latitude CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION CONSTRAINT chk_accidents_longitude CHECK (longitude BETWEEN -180 AND 180),
    aircraft_make VARCHAR(150),
    aircraft_model VARCHAR(150),
    injury_severity VARCHAR(50),
    fatal_injuries INTEGER DEFAULT 0 CONSTRAINT chk_accidents_fatal_injuries CHECK (fatal_injuries >= 0),
    serious_injuries INTEGER DEFAULT 0 CONSTRAINT chk_accidents_serious_injuries CHECK (serious_injuries >= 0),
    minor_injuries INTEGER DEFAULT 0 CONSTRAINT chk_accidents_minor_injuries CHECK (minor_injuries >= 0),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE accidents IS 'Processed airplane crash records.';
COMMENT ON COLUMN accidents.event_id IS 'Unique source identifier for an airplane crash event.';

CREATE INDEX IF NOT EXISTS idx_accidents_date ON accidents(event_date);
CREATE INDEX IF NOT EXISTS idx_accidents_country ON accidents(country);
CREATE INDEX IF NOT EXISTS idx_accidents_make ON accidents(aircraft_make);
