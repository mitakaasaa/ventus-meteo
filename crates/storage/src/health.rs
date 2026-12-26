//! State of stations: hourly delay, outages, sensor faults and the mark that the monitor is
//! working. `ventus-monitor` writes them past the queue of [`run_writer`]: measurements do not wait
//! for its rows.
//!
//! [`run_writer`]: crate::run_writer

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::timeout;
use uuid::Uuid;
use ventus_core::{
    DelayCounts, Delays, FaultKind, HourlyHealth, Metric, Outage, OutageEnd, OutageScope,
    SensorFault, Source, StationId,
};

use crate::{Resolution, Storage, StorageError, WRITE_LOCK_TIMEOUT};

/// Rows in one `INSERT`.
const CHUNK_ROWS: usize = 5_000;
/// A write does not wait longer: a hung connection is an error and a retry.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// What has changed since the previous write.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HealthChanges {
    /// Finished hours. A (station, hour) pair at most once.
    pub hours: Vec<HourlyHealth>,
    /// Outages that started or ended; each once, in its latest state.
    pub outages: Vec<Outage>,
    /// Faults that started or ended, in the same way.
    pub faults: Vec<SensorFault>,
    /// When the monitor was working; `None`: never yet.
    pub alive_at: Option<DateTime<Utc>>,
}

/// What the monitor needs at startup.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SavedHealth {
    /// Ongoing outages and those that ended recently.
    pub outages: Vec<Outage>,
    /// Ongoing sensor faults.
    pub faults: Vec<SensorFault>,
    pub alive_at: Option<DateTime<Utc>>,
}

impl Storage {
    /// Writes everything in one transaction. A retry after an error does not duplicate outages. An
    /// hour that is already in the database (weatherd was restarted in the middle of it) is added
    /// to the existing one; if the connection broke on `COMMIT` itself, a retry counts it twice,
    /// which is acceptable.
    pub async fn record_health(&self, changes: &HealthChanges) -> Result<(), StorageError> {
        timeout(WRITE_TIMEOUT, self.try_record_health(changes))
            .await
            .unwrap_or(Err(StorageError::Timeout))
    }

    async fn try_record_health(&self, changes: &HealthChanges) -> Result<(), StorageError> {
        let mut tx = self.begin(WRITE_LOCK_TIMEOUT).await?;
        for rows in changes.hours.chunks(CHUNK_ROWS) {
            add_hours(&mut tx, rows).await?;
        }
        for rows in changes.outages.chunks(CHUNK_ROWS) {
            upsert_outages(&mut tx, rows).await?;
        }
        for rows in changes.faults.chunks(CHUNK_ROWS) {
            upsert_faults(&mut tx, rows).await?;
        }
        if let Some(alive_at) = changes.alive_at {
            sqlx::query!(
                "INSERT INTO monitor_state (alive_at) VALUES ($1)
                 ON CONFLICT (only_row) DO UPDATE SET alive_at = EXCLUDED.alive_at",
                alive_at,
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Outages that are still going on or ended no earlier than `ended_since`, ongoing faults, and
    /// when the monitor last worked.
    pub async fn saved_health(
        &self,
        ended_since: DateTime<Utc>,
    ) -> Result<SavedHealth, StorageError> {
        let rows = sqlx::query_as!(
            OutageRow,
            "SELECT id, cause, station_id, source, started_at, ended_at, late
             FROM station_outage WHERE ended_at IS NULL OR ended_at >= $1 ORDER BY id",
            ended_since,
        )
        .fetch_all(&self.pool)
        .await?;
        let outages = rows.into_iter().filter_map(OutageRow::parse).collect();
        let faults = sqlx::query_as!(
            FaultRow,
            "SELECT id, station_id, metric, kind, started_at, ended_at, value
             FROM sensor_fault WHERE ended_at IS NULL ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        let alive_at = sqlx::query_scalar!("SELECT alive_at FROM monitor_state")
            .fetch_optional(&self.pool)
            .await?;
        Ok(SavedHealth {
            outages,
            faults: faults.into_iter().filter_map(FaultRow::parse).collect(),
            alive_at,
        })
    }
}

/// State of a station over an hour or a day. The two halves are about different times: measurements
/// are counted by the time they were made, the delay by the time they were received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthPoint {
    /// Start of the interval.
    pub bucket: DateTime<Utc>,
    /// How many measurements were made in the interval, including the caught-up ones.
    pub samples: i64,
    /// `None`: the delay was not measured in the interval, because the station was silent, catching
    /// up was running or weatherd was not working.
    pub received: Option<ReceivedHealth>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivedHealth {
    pub interval_secs: Option<i32>,
    /// Over a day: all of its hours were steady.
    pub steady: bool,
    pub delays: Delays,
}

struct HealthRow {
    bucket: DateTime<Utc>,
    samples: i64,
    interval_s: Option<i32>,
    steady: Option<bool>,
    max_delay_s: Option<i32>,
    delays: Option<Vec<i64>>,
}

impl From<HealthRow> for HealthPoint {
    fn from(row: HealthRow) -> Self {
        Self {
            bucket: row.bucket,
            samples: row.samples,
            received: row.delays.map(|counts| ReceivedHealth {
                interval_secs: row.interval_s,
                steady: row.steady.unwrap_or(false),
                delays: delays(&counts, row.max_delay_s),
            }),
        }
    }
}

/// Buckets in the order of `DELAY_BOUNDS_MIN`.
fn delays(counts: &[i64], max_s: Option<i32>) -> Delays {
    let mut sums = DelayCounts::default();
    for (sum, &n) in sums.0.iter_mut().zip(counts) {
        *sum = u32::try_from(n).unwrap_or(u32::MAX);
    }
    Delays {
        counts: sums,
        max: TimeDelta::seconds(max_s.unwrap_or(0).into()),
    }
}

struct OutageRow {
    id: Uuid,
    cause: String,
    station_id: Option<String>,
    source: Option<String>,
    started_at: DateTime<Utc>,
    ended_at: Option<DateTime<Utc>>,
    late: Option<bool>,
}

impl OutageRow {
    /// `None`: the row cannot be parsed (a source this weatherd does not know).
    fn parse(self) -> Option<Outage> {
        let source = self.source.as_deref().and_then(|s| s.parse().ok());
        let scope = match (self.cause.as_str(), self.station_id, source) {
            ("station", Some(station), _) => OutageScope::Station(StationId::from(station)),
            ("source", _, Some(source)) => OutageScope::Source(source),
            ("weatherd", _, _) => OutageScope::Weatherd,
            _ => {
                tracing::error!(id = %self.id, cause = self.cause, source = self.source,
                    "unreadable outage in database, skipped");
                return None;
            }
        };
        let late = self.late;
        Some(Outage {
            id: self.id,
            scope,
            started_at: self.started_at,
            end: self.ended_at.map(|at| OutageEnd { at, late }),
        })
    }
}

struct FaultRow {
    id: Uuid,
    station_id: String,
    metric: String,
    kind: String,
    started_at: DateTime<Utc>,
    ended_at: Option<DateTime<Utc>>,
    value: Option<f32>,
}

impl FaultRow {
    /// `None`: the row cannot be parsed (a metric or a kind this weatherd does not know).
    fn parse(self) -> Option<SensorFault> {
        let parsed = Metric::from_name(&self.metric).zip(FaultKind::from_name(&self.kind));
        let Some((metric, kind)) = parsed else {
            tracing::error!(id = %self.id, metric = self.metric, kind = self.kind,
                "unreadable sensor fault in database, skipped");
            return None;
        };
        Some(SensorFault {
            id: self.id,
            station: StationId::from(self.station_id),
            metric,
            kind,
            started_at: self.started_at,
            ended_at: self.ended_at,
            value: self.value,
        })
    }
}

/// Reading for the API.
impl Storage {
    /// Sensor faults of a station that were going on for at least a part of `[from, to)`, newest
    /// first, at most `limit`.
    pub async fn station_faults(
        &self,
        id: &StationId,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<SensorFault>, StorageError> {
        let rows = sqlx::query_as!(
            FaultRow,
            "SELECT id, station_id, metric, kind, started_at, ended_at, value
             FROM sensor_fault
             WHERE station_id = $1 AND started_at < $3 AND (ended_at IS NULL OR ended_at > $2)
             ORDER BY started_at DESC, id DESC
             LIMIT $4",
            id.as_str(),
            from,
            to,
            limit,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().filter_map(FaultRow::parse).collect())
    }

    /// Delays of a station received no earlier than `since`; the current hour is not in the
    /// database yet.
    pub async fn station_delays(
        &self,
        id: &StationId,
        since: DateTime<Utc>,
    ) -> Result<Delays, StorageError> {
        let row = sqlx::query!(
            r#"SELECT max(max_delay_s) AS max_delay_s, ARRAY[
                   coalesce(sum(delay_1), 0), coalesce(sum(delay_2), 0),
                   coalesce(sum(delay_3), 0), coalesce(sum(delay_5), 0),
                   coalesce(sum(delay_10), 0), coalesce(sum(delay_15), 0),
                   coalesce(sum(delay_20), 0), coalesce(sum(delay_30), 0),
                   coalesce(sum(delay_45), 0), coalesce(sum(delay_60), 0),
                   coalesce(sum(delay_120), 0), coalesce(sum(delay_more), 0)]::int8[] AS "delays!"
               FROM station_health_1h WHERE station_id = $1 AND hour >= $2"#,
            id.as_str(),
            since,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(delays(&row.delays, row.max_delay_s))
    }

    /// How many measurements of a station were made in each of the periods `[from, to)`; `from` and
    /// `to` are starts of hours.
    pub async fn station_samples(
        &self,
        id: &StationId,
        from: [DateTime<Utc>; 2],
        to: DateTime<Utc>,
    ) -> Result<[i64; 2], StorageError> {
        let row = sqlx::query!(
            r#"SELECT coalesce(sum(samples) FILTER (WHERE bucket >= $2), 0)::int8 AS "first!",
                      coalesce(sum(samples) FILTER (WHERE bucket >= $3), 0)::int8 AS "second!"
               FROM observation_1h
               WHERE station_id = $1 AND bucket >= least($2, $3) AND bucket < $4"#,
            id.as_str(),
            from[0],
            from[1],
            to,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok([row.first, row.second])
    }

    /// State of a station by hours or days that start in `[from, to)`, by time. Intervals for which
    /// there is nothing are absent from the answer.
    pub async fn station_health(
        &self,
        id: &StationId,
        resolution: Resolution,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<HealthPoint>, StorageError> {
        let rows = match resolution {
            Resolution::Hour => {
                sqlx::query_as!(
                    HealthRow,
                    r#"
                    WITH o AS (
                        SELECT bucket, samples FROM observation_1h
                        WHERE station_id = $1 AND bucket >= $2 AND bucket < $3
                    ), h AS (
                        SELECT hour AS bucket, interval_s, steady, max_delay_s,
                            ARRAY[delay_1, delay_2, delay_3, delay_5, delay_10, delay_15, delay_20,
                                delay_30, delay_45, delay_60, delay_120, delay_more]::int8[] AS delays
                        FROM station_health_1h
                        WHERE station_id = $1 AND hour >= $2 AND hour < $3
                    )
                    SELECT coalesce(o.bucket, h.bucket) AS "bucket!",
                        coalesce(o.samples, 0) AS "samples!",
                        h.interval_s, h.steady AS "steady?", h.max_delay_s AS "max_delay_s?",
                        h.delays AS "delays?"
                    FROM o FULL JOIN h ON h.bucket = o.bucket
                    ORDER BY 1
                    "#,
                    id.as_str(),
                    from,
                    to,
                )
                .fetch_all(&self.pool)
                .await?
            }
            Resolution::Day => {
                sqlx::query_as!(
                    HealthRow,
                    r#"
                    WITH o AS (
                        SELECT bucket, samples FROM observation_1d
                        WHERE station_id = $1 AND bucket >= $2 AND bucket < $3
                    ), h AS (
                        SELECT day AS bucket, interval_s, steady_hours = hours AS steady,
                            max_delay_s,
                            ARRAY[delay_1, delay_2, delay_3, delay_5, delay_10, delay_15, delay_20,
                                delay_30, delay_45, delay_60, delay_120, delay_more]::int8[] AS delays
                        FROM station_health_1d
                        WHERE station_id = $1 AND day >= $2 AND day < $3
                    )
                    SELECT coalesce(o.bucket, h.bucket) AS "bucket!",
                        coalesce(o.samples, 0) AS "samples!",
                        h.interval_s, h.steady AS "steady?", h.max_delay_s AS "max_delay_s?",
                        h.delays AS "delays?"
                    FROM o FULL JOIN h ON h.bucket = o.bucket
                    ORDER BY 1
                    "#,
                    id.as_str(),
                    from,
                    to,
                )
                .fetch_all(&self.pool)
                .await?
            }
        };
        Ok(rows.into_iter().map(HealthPoint::from).collect())
    }

    /// Outages because of which the station had no data, its own, those of the source `source` and
    /// of weatherd, that were going on for at least a part of `[from, to)`. Newest first, at most
    /// `limit`.
    pub async fn station_outages(
        &self,
        id: &StationId,
        source: Source,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<Outage>, StorageError> {
        // Two parts, each with an index of its own.
        let rows = sqlx::query_as!(
            OutageRow,
            r#"
            SELECT id AS "id!", cause AS "cause!", station_id, source,
                started_at AS "started_at!", ended_at, late
            FROM (
                SELECT * FROM station_outage
                WHERE station_id = $1
                  AND started_at < $4 AND (ended_at IS NULL OR ended_at > $3)
                UNION ALL
                SELECT * FROM station_outage
                WHERE station_id IS NULL AND (source IS NULL OR source = $2)
                  AND started_at < $4 AND (ended_at IS NULL OR ended_at > $3)
            ) AS o
            ORDER BY started_at DESC, id DESC
            LIMIT $5
            "#,
            id.as_str(),
            source.as_str(),
            from,
            to,
            limit,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().filter_map(OutageRow::parse).collect())
    }
}

/// `u32` into `INTEGER`: there are never that many measurements in an hour.
fn int(n: impl TryInto<i32>) -> i32 {
    n.try_into().unwrap_or(i32::MAX)
}

async fn add_hours(tx: &mut sqlx::PgConnection, rows: &[HourlyHealth]) -> Result<(), StorageError> {
    let column = |i: usize| -> Vec<i32> { rows.iter().map(|r| int(r.delays.0[i])).collect() };
    let station: Vec<String> = rows.iter().map(|r| r.station.as_str().to_owned()).collect();
    let hour: Vec<DateTime<Utc>> = rows.iter().map(|r| r.hour).collect();
    let interval: Vec<Option<i32>> = rows
        .iter()
        .map(|r| r.interval.map(|i| int(i.num_seconds())))
        .collect();
    let steady: Vec<bool> = rows.iter().map(|r| r.steady).collect();
    let max_delay: Vec<i32> = rows
        .iter()
        .map(|r| int(r.max_delay.num_seconds()))
        .collect();
    // Buckets in the order of `DELAY_BOUNDS_MIN`.
    sqlx::query!(
        "INSERT INTO station_health_1h AS h (
             station_id, hour, interval_s, steady, max_delay_s,
             delay_1, delay_2, delay_3, delay_5, delay_10, delay_15,
             delay_20, delay_30, delay_45, delay_60, delay_120, delay_more)
         SELECT * FROM UNNEST(
             $1::text[], $2::timestamptz[], $3::int[], $4::bool[], $5::int[],
             $6::int[], $7::int[], $8::int[], $9::int[], $10::int[], $11::int[],
             $12::int[], $13::int[], $14::int[], $15::int[], $16::int[], $17::int[])
         ON CONFLICT (station_id, hour) DO UPDATE SET
             interval_s = COALESCE(EXCLUDED.interval_s, h.interval_s),
             steady = EXCLUDED.steady,
             max_delay_s = GREATEST(h.max_delay_s, EXCLUDED.max_delay_s),
             delay_1 = h.delay_1 + EXCLUDED.delay_1,
             delay_2 = h.delay_2 + EXCLUDED.delay_2,
             delay_3 = h.delay_3 + EXCLUDED.delay_3,
             delay_5 = h.delay_5 + EXCLUDED.delay_5,
             delay_10 = h.delay_10 + EXCLUDED.delay_10,
             delay_15 = h.delay_15 + EXCLUDED.delay_15,
             delay_20 = h.delay_20 + EXCLUDED.delay_20,
             delay_30 = h.delay_30 + EXCLUDED.delay_30,
             delay_45 = h.delay_45 + EXCLUDED.delay_45,
             delay_60 = h.delay_60 + EXCLUDED.delay_60,
             delay_120 = h.delay_120 + EXCLUDED.delay_120,
             delay_more = h.delay_more + EXCLUDED.delay_more",
        &station,
        &hour,
        &interval as &[Option<i32>],
        &steady,
        &max_delay,
        &column(0),
        &column(1),
        &column(2),
        &column(3),
        &column(4),
        &column(5),
        &column(6),
        &column(7),
        &column(8),
        &column(9),
        &column(10),
        &column(11),
    )
    .execute(tx)
    .await?;
    Ok(())
}

async fn upsert_outages(tx: &mut sqlx::PgConnection, rows: &[Outage]) -> Result<(), StorageError> {
    let id: Vec<_> = rows.iter().map(|o| o.id).collect();
    let cause: Vec<String> = rows.iter().map(|o| o.scope.cause().to_owned()).collect();
    let station: Vec<Option<String>> = rows
        .iter()
        .map(|o| o.scope.station().map(|s| s.as_str().to_owned()))
        .collect();
    let source: Vec<Option<String>> = rows
        .iter()
        .map(|o| o.scope.source().map(|s| s.as_str().to_owned()))
        .collect();
    let started_at: Vec<DateTime<Utc>> = rows.iter().map(|o| o.started_at).collect();
    let ended_at: Vec<Option<DateTime<Utc>>> = rows.iter().map(|o| o.end.map(|e| e.at)).collect();
    let late: Vec<Option<bool>> = rows.iter().map(|o| o.end.and_then(|e| e.late)).collect();
    sqlx::query!(
        "INSERT INTO station_outage (id, cause, station_id, source, started_at, ended_at, late)
         SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[],
                              $5::timestamptz[], $6::timestamptz[], $7::bool[])
         ON CONFLICT (id) DO UPDATE SET ended_at = EXCLUDED.ended_at, late = EXCLUDED.late",
        &id,
        &cause,
        &station as &[Option<String>],
        &source as &[Option<String>],
        &started_at,
        &ended_at as &[Option<DateTime<Utc>>],
        &late as &[Option<bool>],
    )
    .execute(tx)
    .await?;
    Ok(())
}

async fn upsert_faults(
    tx: &mut sqlx::PgConnection,
    rows: &[SensorFault],
) -> Result<(), StorageError> {
    let id: Vec<_> = rows.iter().map(|f| f.id).collect();
    let station: Vec<String> = rows.iter().map(|f| f.station.as_str().to_owned()).collect();
    let metric: Vec<String> = rows.iter().map(|f| f.metric.name().to_owned()).collect();
    let kind: Vec<String> = rows.iter().map(|f| f.kind.name().to_owned()).collect();
    let started_at: Vec<DateTime<Utc>> = rows.iter().map(|f| f.started_at).collect();
    let ended_at: Vec<Option<DateTime<Utc>>> = rows.iter().map(|f| f.ended_at).collect();
    let value: Vec<Option<f32>> = rows.iter().map(|f| f.value).collect();
    sqlx::query!(
        "INSERT INTO sensor_fault (id, station_id, metric, kind, started_at, ended_at, value)
         SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[],
                              $5::timestamptz[], $6::timestamptz[], $7::real[])
         ON CONFLICT (id) DO UPDATE SET ended_at = EXCLUDED.ended_at",
        &id,
        &station,
        &metric,
        &kind,
        &started_at,
        &ended_at as &[Option<DateTime<Utc>>],
        &value as &[Option<f32>],
    )
    .execute(tx)
    .await?;
    Ok(())
}
