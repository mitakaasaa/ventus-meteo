-- no-transaction
-- Refresh over all raw data. A single command: TimescaleDB will not run it as one of several. The
-- end matches `end_offset` of the policy: the unfinished day stays in the real-time part.
CALL refresh_continuous_aggregate('observation_precipitation_1d', NULL, now() - INTERVAL '1 hour');
