-- Rule events: started/ended transitions. id is the same as in MQTT (CloudEvents `id`).
--
-- A regular table, not a hypertable: events are few (transitions, not measurements), and the
-- primary key of a hypertable must include the partitioning column, so id would no longer be unique
-- by itself. Kept forever (consumers need the event history for accounting and audit); to be
-- reconsidered in stage 5.
--
-- No foreign key to station: events are written by the same writer as observations, but a batch of
-- observations may be dropped when the channel is full. Writing the events would then fail on the
-- FK and get stuck in retries. Unknown stations are rejected by the API (`station_exists`).

CREATE TABLE event (
    id             UUID PRIMARY KEY,   -- UUIDv7: id order = order of event creation
    station_id     TEXT NOT NULL,      -- msc-2202578
    rule           TEXT NOT NULL,      -- frost
    transition     TEXT NOT NULL CHECK (transition IN ('started', 'ended')),
    observed_at    TIMESTAMPTZ NOT NULL, -- time of the measurement that caused the transition
    fetched_at     TIMESTAMPTZ NOT NULL, -- when that measurement was received from the provider
    source         TEXT NOT NULL,      -- provider of the measurement: msc-swob
    metric         TEXT NOT NULL,      -- temperature
    value          REAL NOT NULL,      -- value that caused the transition (SI)
    previous_value REAL,               -- previous measurement of the metric
    threshold      REAL NOT NULL,      -- threshold that fired (SI)
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT now()  -- when it was written to the database
);

-- `/v1/events?station=...`: events of a station in order of creation.
CREATE INDEX event_station_id_idx ON event (station_id, id);

-- Last transition of each rule at each station (rule state at startup).
CREATE INDEX event_last_transition_idx ON event (station_id, rule, observed_at DESC, id DESC);
