-- The refresh window of the aggregates follows the oldest data we write: catching up after downtime
-- goes back up to 7 days (`WEATHERD_BACKFILL_HOURS`). With the former windows (3 hours and 3 days)
-- such rows were in the raw history but never got into the aggregates; the same happened after the
-- database had been down for more than 3 hours and the writer flushed what it had buffered.
--
-- Only the intervals whose data changed are recomputed, not the whole window, so a wide window
-- costs nothing by itself. It must not exceed 30 days: older raw data is deleted, and a refresh
-- would erase the aggregates for that time.

SELECT remove_continuous_aggregate_policy('observation_1h');
SELECT add_continuous_aggregate_policy('observation_1h',
    start_offset => INTERVAL '8 days',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes');

-- One day wider than the hourly one: the first day must fit into the window completely.
SELECT remove_continuous_aggregate_policy('observation_1d');
SELECT add_continuous_aggregate_policy('observation_1d',
    start_offset => INTERVAL '9 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');
