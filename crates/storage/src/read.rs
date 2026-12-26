//! Reading: restoring the hot state at startup, and history.

use chrono::{DateTime, Utc};
use ventus_core::{
    Measurement, Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo,
};

use futures_util::TryStreamExt;

use crate::aggregate::{Aggregate, Resolution, Sums, mean_direction};
use crate::{Storage, StorageError, UNDEFINED_TABLE};

/// A part of the stations by id in the database order: `[from, until)`, `None`: no boundary. Parts
/// without boundaries at the edges cover all ids, including those of stations that are not in the
/// `station` table (there can be events on them).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StationRange {
    pub from: Option<StationId>,
    pub until: Option<StationId>,
}

impl StationRange {
    /// Lower boundary for SQL: in any order an empty string comes before any id.
    pub(crate) fn lower_bound(&self) -> &str {
        self.from.as_ref().map_or("", StationId::as_str)
    }
}

/// The source of a row; `None`: this weatherd does not know it, we skip the row with a warning.
fn known_source(station: &str, source: &str) -> Option<Source> {
    let known = source.parse().ok();
    if known.is_none() {
        tracing::warn!(%station, %source, "unknown source in db, skipped");
    }
    known
}

/// A row of `observation` as [`Storage::scan_observations`] reads it.
struct ObservationRow {
    station_id: String,
    observed_at: DateTime<Utc>,
    source: String,
    fetched_at: DateTime<Utc>,
    temperature: Option<f32>,
    dew_point: Option<f32>,
    relative_humidity: Option<f32>,
    wind_speed: Option<f32>,
    wind_direction: Option<f32>,
    pressure_station: Option<f32>,
    pressure_msl: Option<f32>,
    visibility: Option<f32>,
    precipitation_1h: Option<f32>,
}

impl ObservationRow {
    /// `None`: the source is unknown ([`known_source`]).
    fn into_observation(self) -> Option<Observation> {
        let source = known_source(&self.station_id, &self.source)?;
        Some(Observation {
            station: StationId::from(self.station_id),
            source,
            observed_at: self.observed_at,
            fetched_at: self.fetched_at,
            metrics: Metrics {
                temperature: self.temperature,
                dew_point: self.dew_point,
                relative_humidity: self.relative_humidity,
                wind_speed: self.wind_speed,
                wind_direction: self.wind_direction,
                pressure_station: self.pressure_station,
                pressure_msl: self.pressure_msl,
                visibility: self.visibility,
                precipitation_1h: self.precipitation_1h,
            },
        })
    }
}

/// Which measurements of a pair [`Storage::measurements_between`] needs: the last `limit` over
/// `[from, before)`.
#[derive(Debug, Clone, PartialEq)]
pub struct Wanted {
    pub station: StationId,
    pub metric: Metric,
    pub from: DateTime<Utc>,
    pub before: DateTime<Utc>,
    pub limit: i64,
}

impl Storage {
    /// All stations by ascending id, in the database order: [`Storage::scan_observations`] compares
    /// range boundaries in the same one. Stations with an unknown source are skipped (with a
    /// warning).
    pub async fn station_infos(&self) -> Result<Vec<StationInfo>, StorageError> {
        let rows = sqlx::query!(
            r#"
            SELECT id, source, name, lat, lon, elevation, icao, wmo, tc
            FROM station
            ORDER BY id
            "#
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let source = known_source(&r.id, &r.source)?;
                Some(StationInfo {
                    id: StationId::from(r.id),
                    source,
                    name: r.name,
                    lat: r.lat,
                    lon: r.lon,
                    elevation: r.elevation,
                    aliases: StationAliases {
                        icao: r.icao,
                        wmo: r.wmo,
                        tc: r.tc,
                    },
                })
            })
            .collect())
    }

    /// Observations of the stations of the part `range` not older than `since`, **in any order**.
    /// Rows are not accumulated: each goes straight to `each`, so a pass over a day of the network
    /// does not keep them in memory. Returns the number of rows read (those with an unknown source
    /// are skipped, with a warning).
    ///
    /// There is no `ORDER BY` on purpose: Postgres takes the rows of the range by a bitmap over the
    /// index and reads the table pages in sequence. With an order by station it would follow the
    /// index, and every row would cost a page of its own (the rows of a station lie by time, mixed
    /// with the others): measured with 30k stations, 1.9 s against 0.16 s for a twelfth of the
    /// network.
    pub async fn scan_observations(
        &self,
        range: &StationRange,
        since: DateTime<Utc>,
        mut each: impl FnMut(Observation) + Send,
    ) -> Result<u64, StorageError> {
        let from = range.lower_bound();
        // Two queries instead of `$2 IS NULL OR …`: in a generic plan (after five executions) such
        // a condition would not become a boundary of the index lookup.
        let mut rows = match &range.until {
            Some(until) => sqlx::query_as!(
                ObservationRow,
                r#"
                SELECT station_id, observed_at, source, fetched_at,
                       temperature, dew_point, relative_humidity, wind_speed, wind_direction,
                       pressure_station, pressure_msl, visibility, precipitation_1h
                FROM observation
                WHERE station_id >= $1 AND station_id < $2 AND observed_at >= $3
                "#,
                from,
                until.as_str(),
                since,
            )
            .fetch(&self.pool),
            None => sqlx::query_as!(
                ObservationRow,
                r#"
                SELECT station_id, observed_at, source, fetched_at,
                       temperature, dew_point, relative_humidity, wind_speed, wind_direction,
                       pressure_station, pressure_msl, visibility, precipitation_1h
                FROM observation
                WHERE station_id >= $1 AND observed_at >= $2
                "#,
                from,
                since,
            )
            .fetch(&self.pool),
        };
        let mut read = 0;
        while let Some(r) = rows.try_next().await? {
            read += 1;
            if let Some(obs) = r.into_observation() {
                each(obs);
            }
        }
        Ok(read)
    }

    /// The latest measurements of the pairs in `wanted`, each in its own period and no more than
    /// its own `limit`, by station, metric and time (oldest first). For pairs that a single pass
    /// over the last day is not enough for: the station has been silent for long, while a rule has
    /// a state on it.
    pub async fn measurements_between(
        &self,
        wanted: &[Wanted],
    ) -> Result<Vec<Measurement>, StorageError> {
        let mut stations = Vec::with_capacity(wanted.len());
        let mut metrics = Vec::with_capacity(wanted.len());
        let mut froms = Vec::with_capacity(wanted.len());
        let mut befores = Vec::with_capacity(wanted.len());
        let mut limits = Vec::with_capacity(wanted.len());
        for w in wanted {
            stations.push(w.station.as_str().to_owned());
            metrics.push(w.metric.name().to_owned());
            froms.push(w.from);
            befores.push(w.before);
            limits.push(w.limit);
        }
        let rows = sqlx::query!(
            r#"
            SELECT p.station AS "station_id!", p.metric AS "metric!", o.observed_at,
                   o.fetched_at, o.source, o.value AS "value!"
            FROM UNNEST($1::text[], $2::text[], $3::timestamptz[], $4::timestamptz[],
                        $5::bigint[]) AS p(station, metric, since, before, lim)
            CROSS JOIN LATERAL (
                SELECT v.observed_at, v.fetched_at, v.source, v.value
                FROM (
                    SELECT observed_at, fetched_at, source,
                           CASE p.metric
                               WHEN 'temperature' THEN temperature
                               WHEN 'dew_point' THEN dew_point
                               WHEN 'relative_humidity' THEN relative_humidity
                               WHEN 'wind_speed' THEN wind_speed
                               WHEN 'wind_direction' THEN wind_direction
                               WHEN 'pressure_station' THEN pressure_station
                               WHEN 'pressure_msl' THEN pressure_msl
                               WHEN 'visibility' THEN visibility
                               WHEN 'precipitation_1h' THEN precipitation_1h
                           END AS value
                    FROM observation
                    WHERE station_id = p.station
                      AND observed_at >= p.since AND observed_at < p.before
                ) v
                WHERE v.value IS NOT NULL
                ORDER BY v.observed_at DESC
                LIMIT p.lim
            ) o
            ORDER BY p.station, p.metric, o.observed_at
            "#,
            &stations,
            &metrics,
            &froms,
            &befores,
            &limits,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let (Some(metric), Ok(source)) =
                    (Metric::from_name(&r.metric), r.source.parse::<Source>())
                else {
                    tracing::warn!(station = %r.station_id, source = %r.source, "unknown source in db, skipped");
                    return None;
                };
                Some(Measurement {
                    station: StationId::from(r.station_id),
                    metric,
                    observed_at: r.observed_at,
                    fetched_at: r.fetched_at,
                    source,
                    value: r.value,
                })
            })
            .collect())
    }

    /// Minutes of the period `[from, to)` that have at least one observation of the source,
    /// ascending. The others are gaps: the collector catches up on them.
    ///
    /// An index lookup for every minute rather than `DISTINCT` over all rows: a week has 10
    /// thousand minutes but millions of rows. `LATERAL … LIMIT 1` rather than `EXISTS`: over a
    /// compressed chunk the planner does not build a lookup per minute for `EXISTS` and goes
    /// through all rows of the range for each one (measured on a week of the network, 3.9 million
    /// rows, one day compressed: over a minute against 1.5 s; without compressed chunks both forms
    /// take 0.35 s). At startup the search does not reach compressed chunks as long as compression
    /// is no earlier than the catch-up depth; this is a safeguard in case the policy is tightened
    /// or the clocks of weatherd and the database drift apart.
    ///
    /// The `ORDER BY` before `LIMIT 1` is not there for the order: without it, when the chunk
    /// statistics say that a minute has thousands of rows, the planner chose a full scan of the
    /// chunk up to the first match (assuming they are scattered over the chunk, while they lie
    /// together, by time), for every minute. Measured (2026-12-20, 30k stations, 6.1 million rows
    /// in a chunk, right after an automatic `ANALYZE`): the startup waited 7.4 min for this query;
    /// with `ORDER BY` it takes 53 ms (26 h) and 0.19 s (7 days) with the same statistics.
    ///
    /// The price is compressed chunks: TimescaleDB finds the earliest row of a minute by
    /// decompressing every batch that overlaps it, while without an order `LIMIT 1` stops at the
    /// first one. Measured on a compressed day of 1,000 stations (a 6 h window): 1.66 s against 44
    /// ms, growing with the number of stations. Accepted: with the current policies the startup
    /// does not reach compressed chunks (compression is no earlier than the catch-up depth, test
    /// `policies_match_the_backfill_depth`), while the plan without an order breaks on uncompressed
    /// ones too, after any `ANALYZE`. The safeguard against compressed chunks (above) is still
    /// there but has become more expensive.
    pub async fn covered_minutes(
        &self,
        source: Source,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<DateTime<Utc>>, StorageError> {
        let minutes = sqlx::query_scalar!(
            r#"
            SELECT m.minute AS "minute!"
            FROM generate_series(
                date_trunc('minute', $2::timestamptz), $3::timestamptz, INTERVAL '1 minute'
            ) AS m(minute)
            CROSS JOIN LATERAL (
                SELECT 1 FROM observation o
                WHERE o.observed_at >= m.minute
                  AND o.observed_at < m.minute + INTERVAL '1 minute'
                  AND o.observed_at >= $2 AND o.observed_at < $3
                  AND o.source = $1
                ORDER BY o.observed_at
                LIMIT 1
            ) AS hit
            WHERE m.minute < $3
            ORDER BY m.minute
            "#,
            source.as_str(),
            from,
            to,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(minutes)
    }

    /// Time of the last observation of the source before `before`; `None`: there are none. A lookup
    /// in the `observed_at` index from the end, chunk by chunk: it goes only as far as the first
    /// non-empty one.
    pub async fn last_observation_before(
        &self,
        source: Source,
        before: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        let last = sqlx::query_scalar!(
            r#"
            SELECT max(observed_at) AS "last"
            FROM observation
            WHERE observed_at < $2 AND source = $1
            "#,
            source.as_str(),
            before,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(last)
    }

    /// Sources of the stations in the database (as written, including unknown ones) and how many
    /// stations each has. The station table is small, so this is cheaper than searching the
    /// observations. It also works before the migrations: no table yet means no stations.
    pub async fn station_sources(&self) -> Result<Vec<(String, i64)>, StorageError> {
        let rows = sqlx::query!(
            r#"SELECT source, count(*) AS "stations!" FROM station GROUP BY source ORDER BY source"#
        )
        .fetch_all(&self.pool)
        .await
        .map_err(StorageError::from);
        match rows {
            Ok(rows) => Ok(rows.into_iter().map(|r| (r.source, r.stations)).collect()),
            Err(error) if error.has_code(|code| code == UNDEFINED_TABLE) => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    /// Whether the station is in the database (to tell "no such station" from "no data for the
    /// period").
    pub async fn station_exists(&self, id: &StationId) -> Result<bool, StorageError> {
        let exists = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM station WHERE id = $1) AS "exists!""#,
            id.as_str(),
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(exists)
    }

    /// Raw observations of a station over `[from, to)`, by time, at most `limit`.
    pub async fn history_raw(
        &self,
        id: &StationId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<Observation>, StorageError> {
        let rows = sqlx::query!(
            r#"
            SELECT observed_at, source, fetched_at,
                   temperature, dew_point, relative_humidity, wind_speed, wind_direction,
                   pressure_station, pressure_msl, visibility, precipitation_1h
            FROM observation
            WHERE station_id = $1 AND observed_at >= $2 AND observed_at < $3
            ORDER BY observed_at
            LIMIT $4
            "#,
            id.as_str(),
            from,
            to,
            limit,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let source = known_source(id.as_str(), &r.source)?;
                Some(Observation {
                    station: id.clone(),
                    source,
                    observed_at: r.observed_at,
                    fetched_at: r.fetched_at,
                    metrics: Metrics {
                        temperature: r.temperature,
                        dew_point: r.dew_point,
                        relative_humidity: r.relative_humidity,
                        wind_speed: r.wind_speed,
                        wind_direction: r.wind_direction,
                        pressure_station: r.pressure_station,
                        pressure_msl: r.pressure_msl,
                        visibility: r.visibility,
                        precipitation_1h: r.precipitation_1h,
                    },
                })
            })
            .collect())
    }

    /// Aggregates of a station over `[from, to)` (by the start of the interval), by time, at most
    /// `limit`.
    ///
    /// Precipitation comes from aggregates of its own, where an hour is `(13:00, 14:00]`: the value
    /// at 14:00 describes the hour that ends with it. An hour that has no measurements but has
    /// precipitation (brought by the report that closes it) comes with `samples = 0`.
    pub async fn history_aggregate(
        &self,
        id: &StationId,
        resolution: Resolution,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<Aggregate>, StorageError> {
        let rows = match resolution {
            Resolution::Hour => {
                sqlx::query_as!(
                    AggRow,
                    r#"
                    WITH a AS (
                        SELECT *
                        FROM observation_1h
                        WHERE station_id = $1 AND bucket >= $2 AND bucket < $3
                    ),
                    -- The interval is (bucket, bucket + length]: the label is a minute after the start.
                    p AS (
                        SELECT bucket - INTERVAL '1 minute' AS bucket, precipitation
                        FROM observation_precipitation_1h
                        WHERE station_id = $1
                          AND bucket >= $2 + INTERVAL '1 minute'
                          AND bucket < $3 + INTERVAL '1 minute'
                          -- Every hour with measurements has a row: without precipitation it would give
                          -- an empty point where there are no measurements.
                          AND precipitation IS NOT NULL
                    )
                    SELECT coalesce(a.bucket, p.bucket) AS "bucket!", coalesce(a.samples, 0) AS "samples!",
                        a.temperature_sum, a.temperature_n, a.temperature_min, a.temperature_max,
                        a.dew_point_sum, a.dew_point_n, a.dew_point_min, a.dew_point_max,
                        a.relative_humidity_sum, a.relative_humidity_n, a.relative_humidity_min, a.relative_humidity_max,
                        a.wind_speed_sum, a.wind_speed_n, a.wind_speed_min, a.wind_speed_max,
                        a.wind_direction_sin_sum, a.wind_direction_cos_sum, a.wind_direction_n,
                        a.pressure_station_sum, a.pressure_station_n, a.pressure_station_min, a.pressure_station_max,
                        a.pressure_msl_sum, a.pressure_msl_n, a.pressure_msl_min, a.pressure_msl_max,
                        a.visibility_sum, a.visibility_n, a.visibility_min, a.visibility_max,
                        p.precipitation, NULL::int8 AS precipitation_hours
                    FROM a FULL JOIN p ON p.bucket = a.bucket
                    ORDER BY 1
                    LIMIT $4
                    "#,
                    id.as_str(),
                    from,
                    to,
                    limit,
                )
                .fetch_all(&self.pool)
                .await?
            }
            Resolution::Day => {
                sqlx::query_as!(
                    AggRow,
                    r#"
                    WITH a AS (
                        SELECT *
                        FROM observation_1d
                        WHERE station_id = $1 AND bucket >= $2 AND bucket < $3
                    ),
                    -- The interval is (bucket, bucket + length]: the label is a minute after the start.
                    p AS (
                        SELECT bucket - INTERVAL '1 minute' AS bucket, precipitation, precipitation_hours
                        FROM observation_precipitation_1d
                        WHERE station_id = $1
                          AND bucket >= $2 + INTERVAL '1 minute'
                          AND bucket < $3 + INTERVAL '1 minute'
                          AND precipitation IS NOT NULL
                    )
                    SELECT coalesce(a.bucket, p.bucket) AS "bucket!", coalesce(a.samples, 0) AS "samples!",
                        a.temperature_sum, a.temperature_n, a.temperature_min, a.temperature_max,
                        a.dew_point_sum, a.dew_point_n, a.dew_point_min, a.dew_point_max,
                        a.relative_humidity_sum, a.relative_humidity_n, a.relative_humidity_min, a.relative_humidity_max,
                        a.wind_speed_sum, a.wind_speed_n, a.wind_speed_min, a.wind_speed_max,
                        a.wind_direction_sin_sum, a.wind_direction_cos_sum, a.wind_direction_n,
                        a.pressure_station_sum, a.pressure_station_n, a.pressure_station_min, a.pressure_station_max,
                        a.pressure_msl_sum, a.pressure_msl_n, a.pressure_msl_min, a.pressure_msl_max,
                        a.visibility_sum, a.visibility_n, a.visibility_min, a.visibility_max,
                        p.precipitation, coalesce(p.precipitation_hours, 0) AS precipitation_hours
                    FROM a FULL JOIN p ON p.bucket = a.bucket
                    ORDER BY 1
                    LIMIT $4
                    "#,
                    id.as_str(),
                    from,
                    to,
                    limit,
                )
                .fetch_all(&self.pool)
                .await?
            }
        };
        Ok(rows.into_iter().map(AggRow::into_aggregate).collect())
    }
}

/// A row of the continuous aggregate as it is in the database (sums and counts).
struct AggRow {
    bucket: DateTime<Utc>,
    samples: i64,
    temperature_sum: Option<f64>,
    temperature_n: Option<i64>,
    temperature_min: Option<f32>,
    temperature_max: Option<f32>,
    dew_point_sum: Option<f64>,
    dew_point_n: Option<i64>,
    dew_point_min: Option<f32>,
    dew_point_max: Option<f32>,
    relative_humidity_sum: Option<f64>,
    relative_humidity_n: Option<i64>,
    relative_humidity_min: Option<f32>,
    relative_humidity_max: Option<f32>,
    wind_speed_sum: Option<f64>,
    wind_speed_n: Option<i64>,
    wind_speed_min: Option<f32>,
    wind_speed_max: Option<f32>,
    wind_direction_sin_sum: Option<f64>,
    wind_direction_cos_sum: Option<f64>,
    wind_direction_n: Option<i64>,
    pressure_station_sum: Option<f64>,
    pressure_station_n: Option<i64>,
    pressure_station_min: Option<f32>,
    pressure_station_max: Option<f32>,
    pressure_msl_sum: Option<f64>,
    pressure_msl_n: Option<i64>,
    pressure_msl_min: Option<f32>,
    pressure_msl_max: Option<f32>,
    visibility_sum: Option<f64>,
    visibility_n: Option<i64>,
    visibility_min: Option<f32>,
    visibility_max: Option<f32>,
    precipitation: Option<f32>,
    precipitation_hours: Option<i64>,
}

impl AggRow {
    fn into_aggregate(self) -> Aggregate {
        let s = |sum, n, min, max| Sums { sum, n, min, max }.stat();
        Aggregate {
            bucket: self.bucket,
            samples: self.samples,
            temperature: s(
                self.temperature_sum,
                self.temperature_n,
                self.temperature_min,
                self.temperature_max,
            ),
            dew_point: s(
                self.dew_point_sum,
                self.dew_point_n,
                self.dew_point_min,
                self.dew_point_max,
            ),
            relative_humidity: s(
                self.relative_humidity_sum,
                self.relative_humidity_n,
                self.relative_humidity_min,
                self.relative_humidity_max,
            ),
            wind_speed: s(
                self.wind_speed_sum,
                self.wind_speed_n,
                self.wind_speed_min,
                self.wind_speed_max,
            ),
            wind_direction: mean_direction(
                self.wind_direction_sin_sum,
                self.wind_direction_cos_sum,
                self.wind_direction_n,
            ),
            pressure_station: s(
                self.pressure_station_sum,
                self.pressure_station_n,
                self.pressure_station_min,
                self.pressure_station_max,
            ),
            pressure_msl: s(
                self.pressure_msl_sum,
                self.pressure_msl_n,
                self.pressure_msl_min,
                self.pressure_msl_max,
            ),
            visibility: s(
                self.visibility_sum,
                self.visibility_n,
                self.visibility_min,
                self.visibility_max,
            ),
            precipitation: self.precipitation,
            precipitation_hours: self.precipitation_hours,
        }
    }
}
