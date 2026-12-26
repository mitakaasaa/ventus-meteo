-- no-transaction
-- The daily one is on top of the hourly one, so it comes after it.
CALL refresh_continuous_aggregate('observation_1d', NULL, now() - INTERVAL '1 hour');
