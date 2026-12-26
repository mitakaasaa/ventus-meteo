-- no-transaction
-- Continuous aggregates cannot be created inside a transaction, so this migration runs without one.
--
-- The hourly aggregate stores sums and counts of each metric, not means: from them the daily
-- aggregate computes the EXACT mean (weighted by the number of measurements) rather than a "mean of
-- means". The mean, sum / n, is computed on read.
--
-- Wind direction is circular: the mean of 350° and 10° is 0°, not 180°. We store sums of sin and
-- cos; the direction is atan2(sum_sin, sum_cos) on read.
--
-- Precipitation: precipitation_1h is a rolling hourly sum, so one-minute values must not be added
-- up (that would overestimate it ~60 times). For an hour we take the last non-null value, for a day
-- the sum of the hourly ones.

CREATE MATERIALIZED VIEW observation_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    station_id,
    time_bucket(INTERVAL '1 hour', observed_at) AS bucket,
    count(*) AS samples,

    sum(temperature::float8) AS temperature_sum, count(temperature) AS temperature_n,
    min(temperature) AS temperature_min, max(temperature) AS temperature_max,

    sum(dew_point::float8) AS dew_point_sum, count(dew_point) AS dew_point_n,
    min(dew_point) AS dew_point_min, max(dew_point) AS dew_point_max,

    sum(relative_humidity::float8) AS relative_humidity_sum, count(relative_humidity) AS relative_humidity_n,
    min(relative_humidity) AS relative_humidity_min, max(relative_humidity) AS relative_humidity_max,

    sum(wind_speed::float8) AS wind_speed_sum, count(wind_speed) AS wind_speed_n,
    min(wind_speed) AS wind_speed_min, max(wind_speed) AS wind_speed_max,

    sum(sin(radians(wind_direction::float8))) AS wind_direction_sin_sum,
    sum(cos(radians(wind_direction::float8))) AS wind_direction_cos_sum,
    count(wind_direction) AS wind_direction_n,

    sum(pressure_station::float8) AS pressure_station_sum, count(pressure_station) AS pressure_station_n,
    min(pressure_station) AS pressure_station_min, max(pressure_station) AS pressure_station_max,

    sum(pressure_msl::float8) AS pressure_msl_sum, count(pressure_msl) AS pressure_msl_n,
    min(pressure_msl) AS pressure_msl_min, max(pressure_msl) AS pressure_msl_max,

    sum(visibility::float8) AS visibility_sum, count(visibility) AS visibility_n,
    min(visibility) AS visibility_min, max(visibility) AS visibility_max,

    last(precipitation_1h, observed_at) FILTER (WHERE precipitation_1h IS NOT NULL) AS precipitation
FROM observation
GROUP BY station_id, bucket
WITH NO DATA;

-- Late records arrive within ~10 minutes; the 3-hour refresh window leaves a margin. The latest
-- hour is in the responses anyway: materialized_only = false computes it from raw data.
SELECT add_continuous_aggregate_policy('observation_1h',
    start_offset => INTERVAL '3 hours',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes');

-- The daily aggregate is built on top of the hourly one (a hierarchical continuous aggregate), so
-- it survives the removal of raw data older than 30 days.
CREATE MATERIALIZED VIEW observation_1d
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    station_id,
    time_bucket(INTERVAL '1 day', bucket) AS bucket,
    sum(samples)::int8 AS samples,

    sum(temperature_sum) AS temperature_sum, sum(temperature_n)::int8 AS temperature_n,
    min(temperature_min) AS temperature_min, max(temperature_max) AS temperature_max,

    sum(dew_point_sum) AS dew_point_sum, sum(dew_point_n)::int8 AS dew_point_n,
    min(dew_point_min) AS dew_point_min, max(dew_point_max) AS dew_point_max,

    sum(relative_humidity_sum) AS relative_humidity_sum, sum(relative_humidity_n)::int8 AS relative_humidity_n,
    min(relative_humidity_min) AS relative_humidity_min, max(relative_humidity_max) AS relative_humidity_max,

    sum(wind_speed_sum) AS wind_speed_sum, sum(wind_speed_n)::int8 AS wind_speed_n,
    min(wind_speed_min) AS wind_speed_min, max(wind_speed_max) AS wind_speed_max,

    sum(wind_direction_sin_sum) AS wind_direction_sin_sum,
    sum(wind_direction_cos_sum) AS wind_direction_cos_sum,
    sum(wind_direction_n)::int8 AS wind_direction_n,

    sum(pressure_station_sum) AS pressure_station_sum, sum(pressure_station_n)::int8 AS pressure_station_n,
    min(pressure_station_min) AS pressure_station_min, max(pressure_station_max) AS pressure_station_max,

    sum(pressure_msl_sum) AS pressure_msl_sum, sum(pressure_msl_n)::int8 AS pressure_msl_n,
    min(pressure_msl_min) AS pressure_msl_min, max(pressure_msl_max) AS pressure_msl_max,

    sum(visibility_sum) AS visibility_sum, sum(visibility_n)::int8 AS visibility_n,
    min(visibility_min) AS visibility_min, max(visibility_max) AS visibility_max,

    sum(precipitation) AS precipitation,
    count(precipitation)::int8 AS precipitation_hours
FROM observation_1h
GROUP BY station_id, time_bucket(INTERVAL '1 day', bucket)
WITH NO DATA;

SELECT add_continuous_aggregate_policy('observation_1d',
    start_offset => INTERVAL '3 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');
