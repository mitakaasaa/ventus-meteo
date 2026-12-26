-- no-transaction
-- Refresh over all raw data. A single command: TimescaleDB will not run it as one of several. The
-- end matches `end_offset` of the policy: the unfinished hour stays in the real-time part.
CALL refresh_continuous_aggregate('observation_1h', NULL, now() - INTERVAL '10 minutes');
