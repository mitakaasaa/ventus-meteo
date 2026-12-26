-- Stations and observations (wide format: one row = one observation of a station). All values are
-- in SI, time is in UTC (timestamptz).

CREATE TABLE station (
    id          TEXT PRIMARY KEY,               -- msc-1096453
    source      TEXT NOT NULL,                  -- msc-swob
    name        TEXT NOT NULL,
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    elevation   REAL,                           -- m
    icao        TEXT,
    wmo         TEXT,
    tc          TEXT,
    updated_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE observation (
    station_id        TEXT NOT NULL REFERENCES station (id),
    observed_at       TIMESTAMPTZ NOT NULL,
    source            TEXT NOT NULL,
    fetched_at        TIMESTAMPTZ NOT NULL,
    temperature       REAL,   -- °C
    dew_point         REAL,   -- °C
    relative_humidity REAL,   -- %
    wind_speed        REAL,   -- m/s, 2-minute mean
    wind_direction    REAL,   -- degrees, where it blows from
    pressure_station  REAL,   -- hPa
    pressure_msl      REAL,   -- hPa
    visibility        REAL,   -- m
    precipitation_1h  REAL,   -- mm over the last hour (rolling sum)
    PRIMARY KEY (station_id, observed_at, source)
);

-- A chunk is one day: ~580 thousand rows, a convenient size for compression and retention.
SELECT create_hypertable('observation', by_range('observed_at', INTERVAL '1 day'));

-- Columnar compression: inside a chunk the data is grouped by station and ordered by time.
ALTER TABLE observation SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'observed_at DESC'
);
SELECT add_compression_policy('observation', INTERVAL '7 days');

-- Raw data is kept for a month; hourly and daily aggregates are kept forever (next migration).
SELECT add_retention_policy('observation', INTERVAL '30 days');
