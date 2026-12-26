-- Policies of all aggregates, removed in `20261218000000_aggregates_without_precipitation.sql`.
--
-- The refresh window follows the oldest data we write: catching up after downtime goes back up to 7
-- days (`WEATHERD_BACKFILL_HOURS`), and so does the writer when it flushes its buffer after the
-- database was down. The daily windows are a day wider than the hourly ones: the first day must fit
-- completely. Only the intervals whose data changed are recomputed, so a wide window costs nothing
-- by itself. It must not exceed 30 days: older raw data is deleted, and a refresh would erase the
-- aggregates for that time.

SELECT add_continuous_aggregate_policy('observation_1h',
    start_offset => INTERVAL '8 days',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes');

SELECT add_continuous_aggregate_policy('observation_1d',
    start_offset => INTERVAL '9 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');

SELECT add_continuous_aggregate_policy('observation_precipitation_1h',
    start_offset => INTERVAL '8 days',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes');

SELECT add_continuous_aggregate_policy('observation_precipitation_1d',
    start_offset => INTERVAL '9 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');
