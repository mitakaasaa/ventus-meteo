-- Sensor faults (`ventus-monitor`): a metric has disappeared although the station responds, or it
-- comes with values that cannot be trusted. The values themselves are not dropped.
--
-- A regular table, kept forever, like `station_outage`: one row is one fault. Ongoing faults are
-- needed after a restart too: a sensor that failed more than a day ago can no longer be found from
-- the measurements.
CREATE TABLE sensor_fault (
    id          UUID PRIMARY KEY,      -- UUIDv7
    station_id  TEXT NOT NULL,         -- no foreign key to station, as in `event`
    metric      TEXT NOT NULL,         -- column name of `observation`
    kind        TEXT NOT NULL CHECK (kind IN ('silent', 'stuck', 'spikes', 'implausible')),
    started_at  TIMESTAMPTZ NOT NULL,  -- by measurement time; for silent, the last measurement
    ended_at    TIMESTAMPTZ,           -- NULL: still going on
    value       REAL,                  -- the value it was noticed on; for silent, NULL
    CHECK ((kind = 'silent') = (value IS NULL))
);

-- Faults of a station, newest first.
CREATE INDEX sensor_fault_station_idx ON sensor_fault (station_id, started_at DESC);
-- Ongoing ones: the monitor reads them at startup.
CREATE INDEX sensor_fault_open_idx ON sensor_fault (id) WHERE ended_at IS NULL;
