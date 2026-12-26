-- no-transaction
-- Precipitation gets its own aggregates, where an hour is (13:00, 14:00]. `precipitation_1h`
-- describes the hour that the report closes: for an hourly station the 14:00 report is the rain of
-- 13:00–14:00, for a one-minute station the value at 14:00 is the rolling sum over the same hour.
-- The former aggregate took the last value in [14:00, 15:00), so at hourly stations the rain landed
-- one hour late, and the rain of the last hour of a day landed in the next day.
--
-- Separate aggregates rather than a shift of the whole one: for the other metrics a value is a
-- moment, not a period, and a shift would move the 14:00 report of an hourly station into the hour
-- 13:00–14:00, although `/v1/history` with `resolution=raw` does not return it for [13:00, 14:00).
--
-- The one-minute shift is `offset`: the interval [13:01, 14:01) labelled 13:01 is the hour
-- 13:00–14:00, and the query shifts the label back. The daily aggregate is built on top of the
-- hourly one, and TimescaleDB requires the same shift there: the day [00:01, 00:01) is the hours
-- from 00:00 to 24:00, exactly what is needed.
--
-- The columns `precipitation` and `precipitation_hours` of `observation_1h` and `observation_1d`
-- stay here but are no longer read; `20261218000000` recreates the aggregates without them (it also
-- explains how to avoid the race with the background refresh and what the recreation costs).
--
-- The migration has no transaction: a continuous aggregate cannot be created in one. The aggregates
-- are empty here: they cannot be refreshed in the same migration (TimescaleDB forbids that in a
-- transaction, and several commands of one query are a transaction). The refresh over all raw data
-- is in the next migrations, one command in each, and the policies are in the last one: a
-- background refresh could start at the same time as the manual one, and the migration would fail.

CREATE MATERIALIZED VIEW observation_precipitation_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    station_id,
    time_bucket(INTERVAL '1 hour', observed_at, "offset" => INTERVAL '1 minute') AS bucket,
    -- If a one-minute station has no report at exactly 14:00, the latest value of the hour is
    -- taken.
    last(precipitation_1h, observed_at) FILTER (WHERE precipitation_1h IS NOT NULL) AS precipitation
FROM observation
GROUP BY station_id, time_bucket(INTERVAL '1 hour', observed_at, "offset" => INTERVAL '1 minute')
WITH NO DATA;

CREATE MATERIALIZED VIEW observation_precipitation_1d
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    station_id,
    time_bucket(INTERVAL '1 day', bucket, "offset" => INTERVAL '1 minute') AS bucket,
    sum(precipitation) AS precipitation,
    count(precipitation)::int8 AS precipitation_hours
FROM observation_precipitation_1h
GROUP BY station_id, time_bucket(INTERVAL '1 day', bucket, "offset" => INTERVAL '1 minute')
WITH NO DATA;
