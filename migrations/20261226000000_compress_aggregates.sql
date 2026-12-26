-- Compression of the hourly and daily values: they are kept forever and are most of what grows.
-- Measured on 11,372 real stations, bytes per row with indexes: hourly 298 -> 64, precipitation
-- 150 -> 5; daily 289 -> 118, precipitation 150 -> 7. Reading the history of a station does not get
-- slower.
--
-- Only what no refresh touches any more is compressed: the refresh windows go back 8 days (hours)
-- and 9 days (days), see `20261218000003_aggregate_policies.sql`. A refresh of a compressed chunk
-- gives the right result too, but it is more expensive.
--
-- A chunk of the aggregates is 10 days: 240 hourly rows of a station, which is enough, but only 10
-- daily ones. Compressed by station, such a small group takes more space than before (5 times more
-- in the measurement), and without grouping by station reading is 20 times slower. So the chunks of
-- the daily values become 90 days. This applies to new chunks: the daily ones that already exist
-- stay small and grow once, by some tens of megabytes.
--
-- Days before hours: a refresh of the days locks them and then reads the hours. In the opposite
-- order this migration and a refresh could wait for each other.

SELECT set_chunk_time_interval('observation_1d', INTERVAL '90 days');
ALTER MATERIALIZED VIEW observation_1d SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'bucket DESC'
);
SELECT add_compression_policy('observation_1d', INTERVAL '10 days');

SELECT set_chunk_time_interval('observation_precipitation_1d', INTERVAL '90 days');
ALTER MATERIALIZED VIEW observation_precipitation_1d SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'bucket DESC'
);
SELECT add_compression_policy('observation_precipitation_1d', INTERVAL '10 days');

ALTER MATERIALIZED VIEW observation_1h SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'bucket DESC'
);
SELECT add_compression_policy('observation_1h', INTERVAL '10 days');

ALTER MATERIALIZED VIEW observation_precipitation_1h SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'station_id',
    timescaledb.compress_orderby = 'bucket DESC'
);
SELECT add_compression_policy('observation_precipitation_1h', INTERVAL '10 days');
