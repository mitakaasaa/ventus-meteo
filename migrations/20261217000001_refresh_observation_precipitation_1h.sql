-- no-transaction
-- Refresh over all raw data. A single command: TimescaleDB will not run it as one of several. The
-- end matches `end_offset` of the policy: the unfinished hour stays in the real-time part,
-- otherwise the policy would pick up what is written into it after the migration only when the hour
-- is over.
CALL refresh_continuous_aggregate('observation_precipitation_1h', NULL, now() - INTERVAL '10 minutes');
