-- `observation_1h` and `observation_1d` without precipitation: it now has its own aggregates
-- (`20261217000000_precipitation_hour_ending.sql`), and the former columns were not read. A column
-- cannot be dropped from a continuous aggregate, so the aggregates are recreated and recomputed
-- from raw data. Whatever the aggregates hold beyond the raw data (30 days) is lost; as of 12.2026
-- there is no such data: the service has not been in operation yet.
--
-- First come the policies of all aggregates of `observation`, including precipitation: a background
-- refresh of any of them moves the marks of changed data into a log shared by all aggregates of
-- this table. Removing a policy stops a running refresh, but until the migration is committed the
-- TimescaleDB scheduler sees the policies and may start the refresh again. Dropping the aggregate
-- or its log then collides with it: `tuple concurrently deleted` / `... updated` (SQLSTATE XX000)
-- or a deadlock (40P01). The error is temporary, so the whole operation is in a block that rolls
-- back to the start of the attempt and repeats after 0.2 s (the next attempt also stops a refresh
-- that has started again); a permanent error is passed on as is after 50 attempts. The daily
-- aggregate is built on top of the hourly one, so it is recreated together with it, in the same
-- attempt.
--
-- In a transaction: the migration and its mark in `_sqlx_migrations` are written together. The
-- aggregates cannot be refreshed in it (TimescaleDB forbids that in a transaction): the refresh is
-- in the next migrations, one command in each, and the policies are in the last one.

DO $$
DECLARE
    attempt int := 0;
BEGIN
    LOOP
        BEGIN
            PERFORM remove_continuous_aggregate_policy('observation_1d');
            PERFORM remove_continuous_aggregate_policy('observation_1h');
            PERFORM remove_continuous_aggregate_policy('observation_precipitation_1d');
            PERFORM remove_continuous_aggregate_policy('observation_precipitation_1h');
            DROP MATERIALIZED VIEW observation_1d;
            DROP MATERIALIZED VIEW observation_1h;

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
                min(visibility) AS visibility_min, max(visibility) AS visibility_max
            FROM observation
            GROUP BY station_id, bucket
            WITH NO DATA;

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
                min(visibility_min) AS visibility_min, max(visibility_max) AS visibility_max
            FROM observation_1h
            GROUP BY station_id, time_bucket(INTERVAL '1 day', bucket)
            WITH NO DATA;
            EXIT;
        EXCEPTION WHEN internal_error OR deadlock_detected THEN
            attempt := attempt + 1;
            IF attempt >= 50 THEN
                RAISE;
            END IF;
            RAISE NOTICE 'transient error, retrying (%): %', attempt, SQLERRM;
            PERFORM pg_sleep(0.2);
        END;
    END LOOP;
END
$$;
