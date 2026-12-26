-- Station health (`ventus-monitor`): data delay by hour and outages.
--
-- The delay is not in `observation`: for rows that were caught up `fetched_at` is the time of
-- catching up, for corrected ones the time of the correction. So the monitor measures it on live
-- data and writes it here. Completeness is deliberately absent: the number of measurements per
-- hour, including the caught-up ones, is already in `observation_1h.samples`. Neither are there
-- minutes of silence per hour: an outage becomes known hours later, when the rows of those hours
-- are already written, so they are computed from `station_outage`.

-- A row exists only if at least one delay was measured in the hour: the first poll after startup
-- and catching up do not count, so "how many hours have rows" is not the availability of a station.
CREATE TABLE station_health_1h (
    station_id   TEXT NOT NULL,
    hour         TIMESTAMPTZ NOT NULL,  -- start of the hour, by the time the data was received
    interval_s   INTEGER,               -- usual interval between measurements; NULL: unknown
    steady       BOOLEAN NOT NULL,      -- the intervals are regular
    max_delay_s  INTEGER NOT NULL,      -- the longest delay in the hour
    -- How many measurements arrived with this delay, minutes (the upper bound belongs to the
    -- bucket). Buckets rather than p95: they can be added up over any period.
    delay_1      INTEGER NOT NULL,
    delay_2      INTEGER NOT NULL,
    delay_3      INTEGER NOT NULL,
    delay_5      INTEGER NOT NULL,
    delay_10     INTEGER NOT NULL,
    delay_15     INTEGER NOT NULL,
    delay_20     INTEGER NOT NULL,
    delay_30     INTEGER NOT NULL,
    delay_45     INTEGER NOT NULL,
    delay_60     INTEGER NOT NULL,
    delay_120    INTEGER NOT NULL,
    delay_more   INTEGER NOT NULL,
    PRIMARY KEY (station_id, hour)
);

SELECT create_hypertable('station_health_1h', by_range('hour', INTERVAL '7 days'));

ALTER TABLE station_health_1h SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'hour DESC'
);
SELECT add_compression_policy('station_health_1h', INTERVAL '7 days');
SELECT add_retention_policy('station_health_1h', INTERVAL '90 days');

-- By day, kept forever.
CREATE MATERIALIZED VIEW station_health_1d
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    station_id,
    time_bucket(INTERVAL '1 day', hour) AS day,
    count(*) AS hours,                               -- hours that have rows
    count(*) FILTER (WHERE steady) AS steady_hours,
    last(interval_s, hour) AS interval_s,
    max(max_delay_s) AS max_delay_s,
    sum(delay_1) AS delay_1,
    sum(delay_2) AS delay_2,
    sum(delay_3) AS delay_3,
    sum(delay_5) AS delay_5,
    sum(delay_10) AS delay_10,
    sum(delay_15) AS delay_15,
    sum(delay_20) AS delay_20,
    sum(delay_30) AS delay_30,
    sum(delay_45) AS delay_45,
    sum(delay_60) AS delay_60,
    sum(delay_120) AS delay_120,
    sum(delay_more) AS delay_more
FROM station_health_1h
GROUP BY station_id, day
WITH NO DATA;

-- The window covers almost the whole retention of the hourly rows: the policy refreshes only
-- finished days, and the ones left outside the window (the database or the whole machine was down
-- for longer) would never be refreshed. It costs nothing: only changed days are recomputed. It must
-- not exceed the retention: a refresh would erase days whose hours are already gone.
SELECT add_continuous_aggregate_policy('station_health_1d',
    start_offset => INTERVAL '80 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');

-- Outages, kept forever: one row is one outage. A regular table: there are orders of magnitude
-- fewer of them than measurements. No foreign key to station, as in `event`.
CREATE TABLE station_outage (
    id          UUID PRIMARY KEY,      -- UUIDv7
    cause       TEXT NOT NULL CHECK (cause IN ('station', 'source', 'weatherd')),
    station_id  TEXT,                  -- only for cause = 'station'
    source      TEXT,                  -- for a station, its source; for weatherd, NULL
    started_at  TIMESTAMPTZ NOT NULL,  -- last measurement before the silence; for weatherd and
                                       -- for a source after a break, since when it is known
    ended_at    TIMESTAMPTZ,           -- when data came again; NULL: still going on
    late        BOOLEAN,               -- the data was late (true) or lost (false);
                                       -- NULL: unknown
    CHECK ((cause = 'station') = (station_id IS NOT NULL)),
    CHECK ((cause = 'weatherd') = (source IS NULL)),
    CHECK (ended_at IS NOT NULL OR late IS NULL)
);

-- Outages of a station, newest first.
CREATE INDEX station_outage_station_idx ON station_outage (station_id, started_at DESC)
    WHERE station_id IS NOT NULL;
-- Outages of sources and of weatherd: they concern all their stations.
CREATE INDEX station_outage_common_idx ON station_outage (started_at DESC)
    WHERE station_id IS NULL;
-- Ongoing ones: the monitor reads them at startup.
CREATE INDEX station_outage_open_idx ON station_outage (id) WHERE ended_at IS NULL;

-- When the monitor was last alive (updated once a minute): the next startup uses it to find out how
-- long weatherd was down. A single row.
CREATE TABLE monitor_state (
    only_row  BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    alive_at  TIMESTAMPTZ NOT NULL
);
