-- The refresh windows are the same as for the other aggregates
-- (`20261216000000_aggregate_policy.sql`): they follow the oldest data that catching up writes (7
-- days) and do not exceed the retention of raw data (30 days). The daily one is a day wider than
-- the hourly one: the first day must fit into the window completely.

SELECT add_continuous_aggregate_policy('observation_precipitation_1h',
    start_offset => INTERVAL '8 days',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes');

SELECT add_continuous_aggregate_policy('observation_precipitation_1d',
    start_offset => INTERVAL '9 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');
