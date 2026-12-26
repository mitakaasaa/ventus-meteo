//! Integration tests against Postgres + TimescaleDB from docker compose. `#[sqlx::test]` creates a
//! separate database for each test and applies the migrations. `DATABASE_URL` is required (see
//! `.env.example`).
#![allow(clippy::expect_used)]

use std::time::Duration;

use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use sqlx::PgPool;
use tokio::sync::{mpsc, watch};
use uuid::{NoContext, Timestamp, Uuid};
use ventus_core::{
    Batch, Cause, Event, Metric, Metrics, Observation, RuleId, RuleSet, Source, StationAliases,
    StationId, StationInfo, Transition, Trigger, Window, WindowAggregate, WriterState,
};
use ventus_storage::{
    EVENT_RETENTION, EventFilter, EventPage, Past, Resolution, RetentionSchedule, StationRange,
    Storage, Wanted, Write, WriterConfig, run_event_retention, run_writer,
};

/// Start of the day two days ago: within the 30-day retention and the 7 days before compression.
fn day_start() -> DateTime<Utc> {
    Utc::now()
        .duration_trunc(TimeDelta::days(1))
        .expect("truncatable")
        - TimeDelta::days(2)
}

fn station(id: &str) -> StationInfo {
    StationInfo {
        id: StationId::new("msc", id),
        source: Source::MscSwob,
        name: format!("Station {id}"),
        lat: 45.5,
        lon: -73.6,
        elevation: Some(30.0),
        aliases: StationAliases {
            icao: Some("CYUL".into()),
            wmo: None,
            tc: Some("YUL".into()),
        },
    }
}

fn obs(id: &str, at: DateTime<Utc>, metrics: Metrics) -> Observation {
    Observation {
        station: StationId::new("msc", id),
        source: Source::MscSwob,
        observed_at: at,
        fetched_at: at + TimeDelta::seconds(30),
        metrics,
    }
}

/// Rows of a part of the stations not older than `since`, by station and time (the pass returns
/// them in any order).
async fn scanned(db: &Storage, range: &StationRange, since: DateTime<Utc>) -> Vec<Observation> {
    let mut rows = Vec::new();
    db.scan_observations(range, since, |o| rows.push(o))
        .await
        .expect("scan");
    rows.sort_by(|a, b| (&a.station, a.observed_at).cmp(&(&b.station, b.observed_at)));
    rows
}

/// All stations.
fn all() -> StationRange {
    StationRange::default()
}

fn temp(t: f32) -> Metrics {
    Metrics {
        temperature: Some(t),
        ..Metrics::default()
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn scan_reads_rows_since_the_bound(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let rows = [
        obs("a", t0, temp(1.0)),
        obs("a", t0 + TimeDelta::minutes(1), temp(2.0)),
        obs("b", t0, temp(-5.0)),
    ];
    db.write(&[station("a"), station("b")], &rows)
        .await
        .expect("write");

    assert_eq!(scanned(&db, &all(), t0 - TimeDelta::hours(1)).await, rows);
    // The boundary is included.
    let from_second = scanned(&db, &all(), t0 + TimeDelta::minutes(1)).await;
    assert_eq!(from_second, [rows[1].clone()]);
    assert!(
        scanned(&db, &all(), t0 + TimeDelta::hours(1))
            .await
            .is_empty()
    );
    assert_eq!(
        db.station_infos().await.expect("read"),
        [station("a"), station("b")]
    );
}

/// A part is `[from, until)`; without a boundary, up to the first or after the last.
#[sqlx::test(migrations = "../../migrations")]
async fn scan_reads_one_range_of_stations(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let rows = [
        obs("a", t0, temp(1.0)),
        obs("b", t0, temp(2.0)),
        obs("c", t0, temp(3.0)),
    ];
    let stations = [station("a"), station("b"), station("c")];
    db.write(&stations, &rows).await.expect("write");
    let id = |s: &str| Some(StationId::new("msc", s));
    let part = |from, until| StationRange { from, until };
    let read = async |range| scanned(&db, &range, t0).await;
    assert_eq!(read(part(None, id("b"))).await, [rows[0].clone()]);
    assert_eq!(read(part(id("b"), id("c"))).await, [rows[1].clone()]);
    assert_eq!(read(part(id("c"), None)).await, [rows[2].clone()]);
}

#[sqlx::test(migrations = "../../migrations")]
async fn rewrite_merges_values_instead_of_duplicating(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let first = obs("a", t0, temp(1.0));
    let mut second = obs(
        "a",
        t0,
        Metrics {
            pressure_msl: Some(1013.0),
            ..Metrics::default()
        },
    );
    second.fetched_at = first.fetched_at + TimeDelta::minutes(1);

    db.write(&[station("a")], std::slice::from_ref(&first))
        .await
        .expect("first write");
    db.write(&[station("a")], std::slice::from_ref(&second))
        .await
        .expect("second write");

    let rows = db
        .history_raw(&first.station, t0, t0 + TimeDelta::hours(1), 100)
        .await
        .expect("read");
    assert_eq!(rows.len(), 1);
    // An empty new value does not erase the old one; fetched_at is the later one.
    assert_eq!(rows[0].metrics.temperature, Some(1.0));
    assert_eq!(rows[0].metrics.pressure_msl, Some(1013.0));
    assert_eq!(rows[0].fetched_at, second.fetched_at);
}

#[sqlx::test(migrations = "../../migrations")]
async fn duplicate_keys_in_one_batch_are_merged(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    db.write(
        &[station("a")],
        &[
            obs("a", t0, temp(1.0)),
            obs(
                "a",
                t0,
                Metrics {
                    wind_speed: Some(3.0),
                    ..Metrics::default()
                },
            ),
        ],
    )
    .await
    .expect("write must not fail with 'cannot affect row a second time'");

    let rows = db
        .history_raw(
            &StationId::new("msc", "a"),
            t0,
            t0 + TimeDelta::hours(1),
            100,
        )
        .await
        .expect("read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].metrics.temperature, Some(1.0));
    assert_eq!(rows[0].metrics.wind_speed, Some(3.0));
}

#[sqlx::test(migrations = "../../migrations")]
async fn station_metadata_is_updated(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    db.write(&[station("a")], &[obs("a", t0, temp(1.0))])
        .await
        .expect("write");
    let mut renamed = station("a");
    renamed.name = "Renamed".into();
    db.write(&[renamed], &[]).await.expect("write");

    let stations = db.station_infos().await.expect("read");
    assert_eq!(stations[0].name, "Renamed");
    assert!(
        db.station_exists(&StationId::new("msc", "a"))
            .await
            .expect("query")
    );
    assert!(
        !db.station_exists(&StationId::new("msc", "zzz"))
            .await
            .expect("query")
    );
}

/// Sources are checked before the migrations: a new database does not have the table yet.
#[sqlx::test(migrations = false)]
async fn station_sources_of_an_empty_database(pool: PgPool) {
    let db = Storage::from_pool(pool);
    assert!(db.station_sources().await.expect("query").is_empty());
}

#[sqlx::test(migrations = "../../migrations")]
async fn station_sources_are_counted(pool: PgPool) {
    let db = Storage::from_pool(pool);
    assert!(db.station_sources().await.expect("query").is_empty());
    let synthetic = StationInfo {
        id: StationId::new("syn", "1"),
        source: Source::Synthetic,
        ..station("x")
    };
    db.write(&[station("a"), station("b"), synthetic], &[])
        .await
        .expect("write");
    assert_eq!(
        db.station_sources().await.expect("query"),
        [("msc-swob".to_owned(), 2), ("synthetic".to_owned(), 1)]
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn history_raw_is_half_open_sorted_and_limited(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let rows: Vec<_> = (0..10)
        .rev()
        .map(|i| obs("a", t0 + TimeDelta::minutes(i), temp(i as f32)))
        .collect();
    db.write(&[station("a")], &rows).await.expect("write");
    let id = StationId::new("msc", "a");

    let got = db
        .history_raw(
            &id,
            t0 + TimeDelta::minutes(2),
            t0 + TimeDelta::minutes(5),
            100,
        )
        .await
        .expect("read");
    let temps: Vec<_> = got.iter().map(|o| o.metrics.temperature).collect();
    // [from, to): minute 5 is not included.
    assert_eq!(temps, vec![Some(2.0), Some(3.0), Some(4.0)]);

    let limited = db
        .history_raw(&id, t0, t0 + TimeDelta::hours(1), 4)
        .await
        .expect("read");
    assert_eq!(limited.len(), 4);
    assert_eq!(limited[0].observed_at, t0);
}

/// Of the ten minutes since `t0`, only the first and the sixth have observations; there is one more
/// on each side of the ten.
async fn write_rows_with_gaps(db: &Storage, t0: DateTime<Utc>) {
    let at = |secs| t0 + TimeDelta::seconds(secs);
    let rows = [
        obs("a", at(-60), temp(0.0)),
        obs("a", at(0), temp(0.0)),
        obs("b", at(30), temp(0.0)),
        obs("a", at(5 * 60 + 59), temp(0.0)),
        obs("a", at(10 * 60), temp(0.0)),
    ];
    db.write(&[station("a"), station("b")], &rows)
        .await
        .expect("write");
}

#[sqlx::test(migrations = "../../migrations")]
async fn covered_minutes_are_distinct_and_half_open(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let at = |secs| t0 + TimeDelta::seconds(secs);
    write_rows_with_gaps(&db, t0).await;

    let covered = |from, to| db.covered_minutes(Source::MscSwob, from, to);
    let got = covered(at(0), at(10 * 60)).await.expect("read");
    assert_eq!(got, [at(0), at(5 * 60)]);
    // The start is not on a minute boundary: an observation before it does not count.
    let got = covered(at(40), at(10 * 60 + 1)).await.expect("read");
    assert_eq!(got, [at(5 * 60), at(10 * 60)]);
    let got = covered(at(60), at(60)).await.expect("read");
    assert!(got.is_empty());

    let earlier = |before| db.last_observation_before(Source::MscSwob, before);
    assert_eq!(earlier(at(0)).await.expect("read"), Some(at(-60)));
    assert_eq!(earlier(at(5 * 60)).await.expect("read"), Some(at(30)));
    assert_eq!(earlier(at(-60)).await.expect("read"), None);
}

#[sqlx::test(migrations = "../../migrations")]
async fn hourly_and_daily_aggregates(pool: PgPool) {
    stop_background_jobs(&pool).await;
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let h1 = t0 + TimeDelta::hours(1);
    let m = |t: f32, dir: f32| Metrics {
        temperature: Some(t),
        wind_direction: Some(dir),
        ..Metrics::default()
    };
    db.write(
        &[station("a")],
        &[
            // Hour 0: the directions 350° and 10° give a mean of 0°, not 180°.
            obs("a", t0, m(1.0, 350.0)),
            obs("a", t0 + TimeDelta::minutes(30), m(3.0, 10.0)),
            obs("a", t0 + TimeDelta::minutes(59), m(2.0, 0.0)),
            // Hour 1: one measurement.
            obs("a", h1, m(10.0, 0.0)),
        ],
    )
    .await
    .expect("write");
    let id = StationId::new("msc", "a");

    let hours = db
        .history_aggregate(&id, Resolution::Hour, t0, t0 + TimeDelta::days(1), 100)
        .await
        .expect("hourly");
    assert_eq!(hours.len(), 2);
    let h = &hours[0];
    assert_eq!(h.bucket, t0);
    assert_eq!(h.samples, 3);
    assert_eq!(h.temperature.avg, Some(2.0));
    assert_eq!(h.temperature.min, Some(1.0));
    assert_eq!(h.temperature.max, Some(3.0));
    let dir = h.wind_direction.expect("direction");
    assert!(dir < 0.01 || dir > 359.99, "{dir}");
    assert_eq!(h.precipitation, None);
    assert_eq!(h.precipitation_hours, None);
    // Metrics without data are null, not 0.
    assert_eq!(h.wind_speed.avg, None);

    let days = db
        .history_aggregate(&id, Resolution::Day, t0, t0 + TimeDelta::days(1), 100)
        .await
        .expect("daily");
    assert_eq!(days.len(), 1);
    let d = &days[0];
    assert_eq!(d.bucket, t0);
    assert_eq!(d.samples, 4);
    // The mean of all 4 measurements (16 / 4), not the mean of hourly means ((2 + 10) / 2).
    assert_eq!(d.temperature.avg, Some(4.0));
    assert_eq!(d.temperature.max, Some(10.0));
    assert_eq!(d.precipitation, None);
    assert_eq!(d.precipitation_hours, Some(0));
}

/// Precipitation belongs to the hour that the report closes: at an hourly station the report of
/// 14:00 is the rain of 13:00–14:00, at a one-minute station it is the running sum over the same
/// hour. One-minute values must not be added up (~60 times too much): the last one in the hour is
/// taken.
#[sqlx::test(migrations = "../../migrations")]
async fn precipitation_belongs_to_the_hour_it_ends(pool: PgPool) {
    stop_background_jobs(&pool).await;
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let at = |minutes: i64| t0 + TimeDelta::minutes(minutes);
    let rain = |mm: f32| Metrics {
        precipitation_1h: Some(mm),
        ..Metrics::default()
    };
    let rows = [
        // An hourly station; 00:00 is the last hour of the previous day, 24:00 of this one.
        obs("h", at(0), rain(0.5)),
        obs("h", at(60), rain(1.0)),
        obs("h", at(120), rain(2.0)),
        obs("h", at(24 * 60), rain(8.0)),
        // A one-minute station: the last value in the hour.
        obs("m", at(90), rain(3.0)),
        obs("m", at(120), rain(4.0)),
        obs("m", at(179), rain(5.0)),
        // A station without a precipitation sensor, with a gap: there are no empty points.
        obs("d", at(0), temp(1.0)),
        obs("d", at(60), temp(2.0)),
        obs("d", at(300), temp(3.0)),
    ];
    db.write(&[station("h"), station("m"), station("d")], &rows)
        .await
        .expect("write");
    let db = &db;
    let history = |id, resolution, from: i64, to: i64| async move {
        let id = StationId::new("msc", id);
        let points = db.history_aggregate(&id, resolution, at(from), at(to), 100);
        let points = points.await.expect("read");
        let points = points.into_iter().map(|a| {
            let minutes = (a.bucket - t0).num_minutes();
            (minutes, a.samples, a.precipitation, a.precipitation_hours)
        });
        points.collect::<Vec<_>>()
    };

    // The hour 23:00–24:00 has no measurements, but it has precipitation.
    let hourly = history("h", Resolution::Hour, -60, 24 * 60).await;
    assert_eq!(
        hourly,
        [
            (-60, 0, Some(0.5), None),
            (0, 1, Some(1.0), None),
            (60, 1, Some(2.0), None),
            (120, 1, None, None),
            (23 * 60, 0, Some(8.0), None),
        ]
    );
    let minutely = history("m", Resolution::Hour, 0, 24 * 60).await;
    assert_eq!(
        minutely,
        [(60, 1, Some(4.0), None), (120, 2, Some(5.0), None)]
    );

    let dry = history("d", Resolution::Hour, -60, 24 * 60).await;
    assert_eq!(
        dry,
        [
            (0, 1, None, None),
            (60, 1, None, None),
            (300, 1, None, None)
        ]
    );

    let day = 24 * 60;
    let dry = history("d", Resolution::Day, -day, 2 * day).await;
    assert_eq!(dry, [(0, 3, None, Some(0))]);
    let daily = history("h", Resolution::Day, -day, 2 * day).await;
    assert_eq!(
        daily,
        [
            (-day, 0, Some(0.5), Some(1)),
            (0, 3, Some(11.0), Some(3)),
            (day, 1, None, Some(0)),
        ]
    );
}

/// The policies of `observation` and the catch-up depth (up to 7 days, `MAX_BACKFILL_HOURS` in
/// weatherd):
/// - compression no earlier than that depth: the search for gaps at startup (`covered_minutes`)
///   looks through all of it, and each lookup in compressed chunks is more expensive;
/// - the refresh window of an aggregate covers the catch-up depth, the aggregate bucket that its
///   start falls into, and the pause between refreshes: only buckets that lie entirely in the
///   window are refreshed, and a change mark in a bucket on the edge would leave the window for
///   good, so the caught-up past would not get into the aggregate;
/// - and it is narrower than the retention of raw data: otherwise a refresh would erase aggregates
///   whose raw data is already gone;
/// - compression of an aggregate begins past its refresh window: a refresh would have to change
///   compressed chunks again and again.
#[sqlx::test(migrations = "../../migrations")]
async fn policies_match_the_backfill_depth(pool: PgPool) {
    let rows: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT hypertable_name::text, proc_name::text,
             CASE proc_name
                 WHEN 'policy_compression' THEN
                     (config->>'compress_after')::interval >= INTERVAL '7 days'
                     AND NOT EXISTS (
                         SELECT FROM timescaledb_information.jobs r
                         WHERE r.hypertable_name = j.hypertable_name
                             AND r.proc_name = 'policy_refresh_continuous_aggregate'
                             AND (r.config->>'start_offset')::interval
                                 >= (j.config->>'compress_after')::interval
                     )
                 WHEN 'policy_retention' THEN
                     (config->>'drop_after')::interval = INTERVAL '30 days'
                 WHEN 'policy_refresh_continuous_aggregate' THEN
                     (config->>'start_offset')::interval >= INTERVAL '7 days'
                         + CASE WHEN hypertable_name LIKE '%_1d' THEN INTERVAL '1 day'
                                ELSE INTERVAL '1 hour' END
                         + schedule_interval
                     AND (config->>'start_offset')::interval < INTERVAL '30 days'
             END
         FROM timescaledb_information.jobs j
         WHERE hypertable_name LIKE 'observation%'
         ORDER BY hypertable_name, proc_name",
    )
    .fetch_all(&pool)
    .await
    .expect("jobs");
    let names: Vec<(&str, &str)> = rows
        .iter()
        .map(|(table, proc, _)| (table.as_str(), proc.as_str()))
        .collect();
    let refresh = "policy_refresh_continuous_aggregate";
    let compression = "policy_compression";
    assert_eq!(
        names,
        [
            ("observation", compression),
            ("observation", "policy_retention"),
            ("observation_1d", compression),
            ("observation_1d", refresh),
            ("observation_1h", compression),
            ("observation_1h", refresh),
            ("observation_precipitation_1d", compression),
            ("observation_precipitation_1d", refresh),
            ("observation_precipitation_1h", compression),
            ("observation_precipitation_1h", refresh),
        ]
    );
    for (table, proc, ok) in &rows {
        assert!(ok, "{table}: {proc} does not match the backfill depth");
    }
}

/// Compressed hours and days read the same as before, and a measurement that comes late still gets
/// into them.
#[sqlx::test(migrations = "../../migrations")]
async fn compressed_aggregates_read_and_refresh_as_before(pool: PgPool) {
    stop_background_jobs(&pool).await;
    let db = Storage::from_pool(pool.clone());
    let t0 = day_start() - TimeDelta::days(3);
    let hour = |h| t0 + TimeDelta::hours(h);
    let report = |h: i64| Metrics {
        temperature: Some(h as f32),
        precipitation_1h: Some(0.5),
        ..Metrics::default()
    };
    let rows: Vec<_> = (0..48)
        .flat_map(|h| ["a", "b"].map(|id| obs(id, hour(h), report(h))))
        .collect();
    db.write(&[station("a"), station("b")], &rows)
        .await
        .expect("write");
    run_refresh_policies(&pool).await;

    let id = StationId::new("msc", "a");
    let read = async || {
        let hours = db.history_aggregate(&id, Resolution::Hour, hour(-1), hour(72), 100);
        let days = db.history_aggregate(&id, Resolution::Day, hour(-24), hour(72), 100);
        (hours.await.expect("hours"), days.await.expect("days"))
    };
    let before = read().await;
    // 48 hours and the one that the report of 00:00 closes; the same for the days.
    assert_eq!((before.0.len(), before.1.len()), (49, 3));

    let compressed: i64 = sqlx::query_scalar(
        "SELECT count(compress_chunk(c)) FROM unnest(ARRAY['observation_1h', 'observation_1d',
             'observation_precipitation_1h', 'observation_precipitation_1d']) AS v,
             show_chunks(v::regclass) AS c",
    )
    .fetch_one(&pool)
    .await
    .expect("compress");
    assert!(compressed >= 4, "{compressed}");
    assert_eq!(read().await, before);

    let late = [obs("a", hour(5) + TimeDelta::minutes(30), temp(99.0))];
    db.write(&[], &late).await.expect("write");
    run_refresh_policies(&pool).await;
    let (hours, days) = read().await;
    assert_eq!((hours.len(), days.len()), (49, 3));
    let max = |points: &[ventus_storage::Aggregate], bucket| {
        let point = points.iter().find(|p| p.bucket == bucket).expect("point");
        (point.samples, point.temperature.max)
    };
    assert_eq!(max(&hours, hour(5)), (2, Some(99.0)));
    assert_eq!(max(&hours, hour(6)), (1, Some(6.0)));
    assert_eq!(max(&days, t0), (25, Some(99.0)));
}

/// Compressed chunks give the same minutes and the same last observation as uncompressed ones (the
/// lookup takes a different path there).
#[sqlx::test(migrations = "../../migrations")]
async fn covered_minutes_read_compressed_chunks_too(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let t0 = day_start() - TimeDelta::days(10);
    let at = |secs| t0 + TimeDelta::seconds(secs);
    write_rows_with_gaps(&db, t0).await;
    let compressed: Vec<String> =
        sqlx::query_scalar("SELECT compress_chunk(c)::text FROM show_chunks('observation') AS c")
            .fetch_all(&pool)
            .await
            .expect("compress");
    assert!(!compressed.is_empty());

    let covered = |from, to| db.covered_minutes(Source::MscSwob, from, to);
    let got = covered(at(0), at(10 * 60)).await.expect("read");
    assert_eq!(got, [at(0), at(5 * 60)]);
    let got = covered(at(40), at(10 * 60 + 1)).await.expect("read");
    assert_eq!(got, [at(5 * 60), at(10 * 60)]);
    let earlier = |before| db.last_observation_before(Source::MscSwob, before);
    assert_eq!(earlier(at(5 * 60)).await.expect("read"), Some(at(30)));
    assert_eq!(earlier(at(-60)).await.expect("read"), None);
}

/// Stops the TimescaleDB scheduler of the test database and waits for its running jobs. It starts
/// the policies right after the migrations, and while an aggregate is being refreshed, a read may
/// miss some of its hours.
async fn stop_background_jobs(pool: &PgPool) {
    let stopped: bool =
        sqlx::query_scalar("SELECT _timescaledb_functions.stop_background_workers()")
            .fetch_one(pool)
            .await
            .expect("stop background jobs");
    assert!(stopped);
}

/// Runs the background refresh policies of the `observation` aggregates in the order of creation:
/// the hourly aggregate before the daily one on top of it. The scheduler has to be stopped
/// ([`stop_background_jobs`]): two refreshes at once are impossible.
async fn run_refresh_policies(pool: &PgPool) {
    let jobs: Vec<i32> = sqlx::query_scalar(
        "SELECT job_id FROM timescaledb_information.jobs
         WHERE proc_name = 'policy_refresh_continuous_aggregate'
             AND hypertable_name LIKE 'observation%' ORDER BY job_id",
    )
    .fetch_all(pool)
    .await
    .expect("jobs");
    assert_eq!(jobs.len(), 4);
    for job in jobs {
        sqlx::query("CALL run_job($1)")
            .bind(job)
            .execute(pool)
            .await
            .expect("refresh policy");
    }
}

/// Data caught up after downtime is older than what has already been computed: without a refresh it
/// would not be in the aggregates although the raw rows are there.
#[sqlx::test(migrations = "../../migrations")]
async fn aggregates_include_rows_written_a_week_late(pool: PgPool) {
    stop_background_jobs(&pool).await;
    let db = Storage::from_pool(pool.clone());
    let id = StationId::new("msc", "a");
    let now = Utc::now();
    db.write(
        &[station("a")],
        &[obs("a", now - TimeDelta::hours(1), temp(1.0))],
    )
    .await
    .expect("live rows");
    run_refresh_policies(&pool).await;

    // The oldest that catching up takes is a week ago. The middle of an hour: for precipitation an
    // hour is (H, H+1], and a value on the hour boundary would fall into the neighbouring point.
    let old = (now - TimeDelta::days(7))
        .duration_trunc(TimeDelta::hours(1))
        .expect("truncatable")
        + TimeDelta::minutes(90);
    let late = Metrics {
        precipitation_1h: Some(1.5),
        ..temp(5.0)
    };
    db.write(&[], &[obs("a", old, late)])
        .await
        .expect("late rows");
    run_refresh_policies(&pool).await;

    for resolution in [Resolution::Hour, Resolution::Day] {
        let first = db
            .history_aggregate(&id, resolution, now - TimeDelta::days(9), now, 100)
            .await
            .expect("aggregates")
            .first()
            .map(|a| (a.samples, a.temperature.avg, a.precipitation));
        assert_eq!(first, Some((1, Some(5.0), Some(1.5))), "{resolution:?}");
    }
}

fn event(station: &str, rule: &str, transition: Transition, at: DateTime<Utc>) -> Event {
    Event {
        id: Uuid::now_v7(),
        rule: RuleId::new(rule).expect("valid rule id"),
        station: StationId::new("msc", station),
        transition,
        observed_at: at,
        metric: Metric::Temperature,
        window: None,
        cause: Cause::Threshold(Trigger {
            value: -0.4,
            previous_value: Some(0.3),
            threshold: 0.0,
            fetched_at: at + TimeDelta::seconds(31),
            source: Source::MscSwob,
        }),
    }
}

/// The table constraints allow everything that the code can create: otherwise an event with a new
/// aggregate or cause would be lost on writing.
#[sqlx::test(migrations = "../../migrations")]
async fn every_kind_of_event_can_be_stored(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let base = event("a", "frost", Transition::Ended, t0);
    let trigger = *base.cause.trigger().expect("has a measurement");
    let mut events = vec![
        Event {
            cause: Cause::RuleChanged(trigger),
            ..event("a", "changed", Transition::Ended, t0)
        },
        Event {
            cause: Cause::RuleDisabled,
            ..event("a", "disabled", Transition::Ended, t0)
        },
        base,
    ];
    for aggregate in [
        WindowAggregate::Min,
        WindowAggregate::Max,
        WindowAggregate::Avg,
        WindowAggregate::Sum,
        WindowAggregate::Rise,
        WindowAggregate::Drop,
    ] {
        let rule = format!("window_{}", events.len());
        events.push(Event {
            window: Some(Window {
                aggregate,
                secs: 3_600,
            }),
            ..event("a", &rule, Transition::Started, t0)
        });
    }
    for metric in Metric::ALL {
        events.push(Event {
            metric,
            ..event("a", metric.name(), Transition::Started, t0)
        });
    }
    db.write_events(&events).await.expect("write");
    let stored = db.events_after(&EventFilter::default(), None, 100).await;
    let mut stored = stored.expect("read").events;
    stored.sort_by_key(|e| e.id);
    events.sort_by_key(|e| e.id);
    assert_eq!(stored, events);
}

/// A row that Postgres will not accept is dropped by the writer, the rest is written.
#[sqlx::test(migrations = "../../migrations")]
async fn one_bad_station_does_not_stop_the_writer(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let bad = StationInfo {
        name: "with a \0 byte".to_owned(),
        ..station("bad")
    };
    let (tx, rx) = mpsc::channel(4);
    let (_history, batches) = mpsc::channel(1);
    let (state, receiver) = watch::channel(WriterState::default());
    let past = Past { batches, state };
    let writer = tokio::spawn(run_writer(
        db.clone(),
        rx,
        past,
        WriterConfig::default(),
        watch::channel(false).1,
    ));
    let batch = Batch {
        stations: vec![station("a"), bad, station("b")],
        observations: vec![
            obs("a", t0, temp(1.0)),
            obs("bad", t0, temp(2.0)),
            obs("b", t0, temp(3.0)),
        ],
        ..Batch::new(Source::MscSwob)
    };
    tx.send(Write::Batch(batch.into())).await.expect("running");
    drop(tx);
    writer.await.expect("no panic");
    assert_ne!(*receiver.borrow(), WriterState::Failing);
    let stored = scanned(&db, &all(), t0).await;
    let stations: Vec<_> = stored.iter().map(|o| o.station.as_str()).collect();
    assert_eq!(stations, ["msc-a", "msc-b"]);
}

#[sqlx::test(migrations = "../../migrations")]
async fn events_round_trip_and_rewrite_is_idempotent(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let e = event("a", "frost", Transition::Started, t0);
    let rain = Event {
        metric: Metric::Precipitation1h,
        window: Some(Window {
            aggregate: WindowAggregate::Sum,
            secs: 86_400,
        }),
        ..event("a", "alice-rain", Transition::Started, t0)
    };
    let written = [e, rain];
    db.write_events(&written).await.expect("write");
    // A repeat after a write error is the same event, without a duplicate and without an error.
    db.write_events(&written).await.expect("rewrite");
    let last = db.last_transitions_in(&all()).await.expect("read");
    assert_eq!(last.len(), 2);
    assert!(last.iter().all(|e| written.contains(e)), "{last:?}");

    let filter = EventFilter {
        viewer: Some("alice".parse().expect("valid user name")),
        ..EventFilter::default()
    };
    let page = db.events_after(&filter, None, 100).await.expect("read");
    assert_eq!(
        page,
        EventPage {
            last_id: Some(written[1].id),
            events: written.to_vec(),
            has_more: false,
            expired: false,
        }
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn events_page_by_id_with_filters(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let events: Vec<Event> = (0..5)
        .map(|i| {
            let station = if i % 2 == 0 { "a" } else { "b" };
            event(
                station,
                "frost",
                Transition::Started,
                t0 + TimeDelta::minutes(i),
            )
        })
        .collect();
    // The order of writing does not matter: pages are ordered by id (= the order of creation).
    let mut shuffled = events.clone();
    shuffled.reverse();
    db.write_events(&shuffled).await.expect("write");
    let ids = |page: &[Event]| page.iter().map(|e| e.id).collect::<Vec<_>>();

    let filter = EventFilter::default();
    let first = db.events_after(&filter, None, 2).await.expect("page 1");
    assert_eq!(ids(&first.events), ids(&events[..2]));
    assert_eq!((first.last_id, first.has_more), (Some(events[1].id), true));
    let second = db
        .events_after(&filter, first.last_id, 2)
        .await
        .expect("page 2");
    assert_eq!(ids(&second.events), ids(&events[2..4]));
    assert!(second.has_more);
    let last = db
        .events_after(&filter, second.last_id, 2)
        .await
        .expect("page 3");
    assert_eq!(ids(&last.events), ids(&events[4..]));
    assert_eq!((last.last_id, last.has_more), (Some(events[4].id), false));
    // Exactly `limit` until the end: there is no continuation.
    let exact = db
        .events_after(&filter, Some(events[2].id), 2)
        .await
        .expect("exact");
    assert_eq!(ids(&exact.events), ids(&events[3..]));
    assert!(!exact.has_more);
    let past_end = db
        .events_after(&filter, last.last_id, 2)
        .await
        .expect("past end");
    assert_eq!(past_end, EventPage::default());

    let only_b = EventFilter {
        station: Some(StationId::new("msc", "b")),
        ..EventFilter::default()
    };
    let b = db.events_after(&only_b, None, 100).await.expect("station");
    assert_eq!(ids(&b.events), [events[1].id, events[3].id]);

    // Period by `observed_at`: [1 min, 3 min).
    let period = EventFilter {
        from: Some(t0 + TimeDelta::minutes(1)),
        to: Some(t0 + TimeDelta::minutes(3)),
        ..EventFilter::default()
    };
    let p = db.events_after(&period, None, 100).await.expect("period");
    assert_eq!(ids(&p.events), ids(&events[1..3]));

    let other_rule = EventFilter {
        rule: Some(RuleId::new("gust").expect("valid rule id")),
        ..EventFilter::default()
    };
    assert_eq!(
        db.events_after(&other_rule, None, 100).await.expect("rule"),
        EventPage::default()
    );
}

/// An event created at `at`: the age of an event is taken from its id.
fn event_created(station: &str, rule: &str, transition: Transition, at: DateTime<Utc>) -> Event {
    let secs = u64::try_from(at.timestamp()).expect("after 1970");
    let created = Timestamp::from_unix(NoContext, secs, at.timestamp_subsec_nanos());
    Event {
        id: Uuid::new_v7(created),
        ..event(station, rule, transition, at)
    }
}

async fn event_ids(db: &Storage) -> Vec<Uuid> {
    let filter = EventFilter::default();
    let page = db.events_after(&filter, None, 10_000).await.expect("read");
    assert!(!page.has_more);
    page.events.iter().map(|e| e.id).collect()
}

#[sqlx::test(migrations = "../../migrations")]
async fn old_events_are_deleted_except_the_last_transitions(pool: PgPool) {
    use Transition::{Ended, Started};
    let db = Storage::from_pool(pool);
    let now = Utc::now();
    let edge = now - EVENT_RETENTION;
    let old = |minutes: i64| edge - TimeDelta::minutes(minutes);
    // `true`: must stay.
    let events = [
        // All transitions of the pair are old: the last one stays, the frost is still on.
        (event_created("a", "frost", Started, old(50)), false),
        (event_created("a", "frost", Ended, old(40)), false),
        (event_created("a", "frost", Started, old(30)), true),
        // The same rule at another station and another rule at the same one are different pairs.
        (event_created("b", "frost", Started, old(20)), false),
        (event_created("a", "gust", Ended, old(20)), true),
        // The boundary: a millisecond earlier is deleted, exactly on it is not.
        (
            event_created("b", "frost", Ended, edge - TimeDelta::milliseconds(1)),
            false,
        ),
        (event_created("b", "frost", Started, edge), true),
        (
            event_created("b", "frost", Ended, now - TimeDelta::days(1)),
            true,
        ),
    ];
    let all_events: Vec<Event> = events.iter().map(|(e, _)| e.clone()).collect();
    db.write_events(&all_events).await.expect("write");
    let states = db.last_transitions_in(&all()).await.expect("states");

    let deleted = db.delete_old_events(now).await.expect("delete");

    let mut kept: Vec<Uuid> = events
        .iter()
        .filter(|(_, k)| *k)
        .map(|(e, _)| e.id)
        .collect();
    kept.sort();
    assert_eq!(event_ids(&db).await, kept);
    assert_eq!(deleted, 4);
    // This is what the last transitions are kept for: a restart restores the same state.
    assert_eq!(
        db.last_transitions_in(&all()).await.expect("states"),
        states
    );
    assert_eq!(db.delete_old_events(now).await.expect("again"), 0);
}

/// Deletion goes in portions of 5,000 examined rows. A portion with nothing to delete (nothing but
/// last transitions) is not the end.
#[sqlx::test(migrations = "../../migrations")]
async fn deletion_goes_past_a_chunk_of_last_transitions(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let now = Utc::now();
    let first = now - EVENT_RETENTION - TimeDelta::hours(1);
    let at = |i: i64| first + TimeDelta::milliseconds(i);
    let mut events: Vec<Event> = (0..6_000)
        .map(|i| event_created(&format!("s{i}"), "frost", Transition::Started, at(i)))
        .collect();
    events.extend((6_000..12_000).map(|i| event_created("a", "gust", Transition::Started, at(i))));
    db.write_events(&events).await.expect("write");

    assert_eq!(db.delete_old_events(now).await.expect("delete"), 5_999);
    assert_eq!(event_ids(&db).await.len(), 6_001);
}

#[sqlx::test(migrations = "../../migrations")]
async fn retention_task_deletes_by_schedule_until_shutdown(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let old = |minutes: i64| Utc::now() - EVENT_RETENTION - TimeDelta::minutes(minutes);
    let write = async |minutes: i64| {
        let e = event_created("a", "frost", Transition::Started, old(minutes));
        db.write_events(std::slice::from_ref(&e))
            .await
            .expect("write");
        e.id
    };
    let until_only = async |id: Uuid| {
        let deleted = async {
            while event_ids(&db).await != [id] {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), deleted)
            .await
            .expect("only the last transition is left");
    };
    write(30).await;
    let second = write(20).await;
    let (stop, stopped) = watch::channel(false);
    let schedule = RetentionSchedule {
        first_after: Duration::ZERO,
        period: Duration::from_millis(50),
        ..RetentionSchedule::default()
    };
    let task = tokio::spawn(run_event_retention(db.clone(), schedule, stopped));
    until_only(second).await;
    // The cleanup is repeated, not done just once at startup.
    let third = write(10).await;
    until_only(third).await;

    stop.send(true).expect("task is alive");
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stops on signal")
        .expect("no panic");
}

/// Someone else's transaction holds the table: the cleanup gives up and retries after
/// `retry_after`, not a day later.
#[sqlx::test(migrations = "../../migrations")]
async fn failed_retention_is_retried_soon(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let old = |minutes: i64| Utc::now() - EVENT_RETENTION - TimeDelta::minutes(minutes);
    db.write_events(&[
        event_created("a", "frost", Transition::Started, old(20)),
        event_created("a", "frost", Transition::Ended, old(10)),
    ])
    .await
    .expect("write");
    let mut foreign = pool.begin().await.expect("begin");
    sqlx::query("LOCK TABLE event IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *foreign)
        .await
        .expect("lock");

    let (_stop, stopped) = watch::channel(false);
    let schedule = RetentionSchedule {
        first_after: Duration::ZERO,
        retry_after: Duration::from_millis(50),
        ..RetentionSchedule::default()
    };
    let task = tokio::spawn(run_event_retention(db.clone(), schedule, stopped));
    // Longer than a write waits for someone else's lock (2 s): the first attempt has time to fail.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(event_ids(&db).await.len(), 2);
    foreign.rollback().await.expect("unlock");
    tokio::time::timeout(Duration::from_secs(10), async {
        while event_ids(&db).await.len() > 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("deleted by the retry");
    task.abort();
}

#[sqlx::test(migrations = "../../migrations")]
async fn last_transition_per_station_and_rule(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let a_started = event("a", "frost", Transition::Started, t0);
    // A rule was disabled (the time is that of the closing) and enabled at once: it started on a
    // measurement made before the closing that arrived after it.
    let a_disabled = Event {
        cause: Cause::RuleDisabled,
        ..event("a", "frost", Transition::Ended, t0 + TimeDelta::hours(3))
    };
    let a_gust = event("a", "gust", Transition::Started, t0 + TimeDelta::hours(1));
    let b_started = event("b", "frost", Transition::Started, t0 + TimeDelta::hours(2));
    let a_restarted = event("a", "frost", Transition::Started, t0 + TimeDelta::hours(2));
    db.write_events(&[
        a_started,
        a_restarted.clone(),
        a_gust.clone(),
        b_started.clone(),
        a_disabled,
    ])
    .await
    .expect("write");

    let mut last = db.last_transitions_in(&all()).await.expect("read");
    last.sort_by(|x, y| (&x.station, &x.rule).cmp(&(&y.station, &y.rule)));
    assert_eq!(last, vec![a_restarted, a_gust.clone(), b_started.clone()]);
    // A part of the stations: only its transitions.
    let b = StationRange {
        from: Some(StationId::new("msc", "b")),
        until: None,
    };
    assert_eq!(db.last_transitions_in(&b).await.expect("read"), [b_started]);
}

#[sqlx::test(migrations = "../../migrations")]
async fn system_rules_from_migration_are_loaded_and_valid(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let RuleSet { rules, broken, .. } = db.rules().await.expect("read");
    let ids: Vec<&str> = rules.iter().map(|r| r.id.as_str()).collect();
    // By ascending id.
    assert_eq!(ids, ["fog", "frost", "strong_wind"]);
    assert!(broken.is_empty(), "{broken:?}");
    let frost = &rules[1];
    let t = frost.spec.condition();
    assert_eq!(t.metric, Metric::Temperature);
    assert_eq!((t.threshold, t.exit_threshold()), (0.0, 0.5));
    assert!(t.stations.is_none(), "system rules apply to all stations");
}

/// Changes the `definition` of a rule and returns the database error, if any.
async fn set_field(pool: &PgPool, rule: &str, field: &str, value: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE rule SET definition = jsonb_set(definition, ARRAY[$2], $3::jsonb) WHERE id = $1",
    )
    .bind(rule)
    .bind(field)
    .bind(value)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn customized(pool: &PgPool, rule: &str) -> bool {
    sqlx::query_scalar("SELECT customized FROM rule WHERE id = $1")
        .bind(rule)
        .fetch_one(pool)
        .await
        .expect("rule exists")
}

#[sqlx::test(migrations = "../../migrations")]
async fn applied_definitions_are_what_was_loaded_not_what_is_current(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let set = db.rules().await.expect("read");
    assert!(
        db.applied_rules().await.expect("read").is_empty(),
        "never applied"
    );
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");
    let touched: i64 =
        sqlx::query_scalar("SELECT count(*) FROM rule WHERE updated_at > created_at")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(touched, 0, "applying a rule is not an edit");
    assert_eq!(db.applied_rules().await.expect("read"), set.rules);

    set_field(&pool, "frost", "threshold", "-2.0")
        .await
        .expect("threshold may change");
    let set = db.rules().await.expect("read");

    // While the change was being applied, the rule was changed again: what is applied is the
    // definition that was loaded, and the new one waits for the next load.
    set_field(&pool, "frost", "threshold", "-3.0")
        .await
        .expect("threshold may change");
    let changed = event("a", "frost", Transition::Ended, day_start());
    let trigger = *changed.cause.trigger().expect("measurement");
    let closed = [
        Event {
            cause: Cause::RuleChanged(trigger),
            ..changed
        },
        Event {
            cause: Cause::RuleDisabled,
            ..event("b", "frost", Transition::Ended, day_start())
        },
    ];
    db.commit_rule_changes(&closed, &set.rules)
        .await
        .expect("commit");
    let applied = db.applied_rules().await.expect("read");
    assert_eq!(applied, set.rules, "-2.0, as loaded");
    assert_ne!(applied, db.rules().await.expect("read").rules);
    // Events of both causes are read back the same.
    assert_eq!(db.last_transitions_in(&all()).await.expect("read"), closed);
}

#[sqlx::test(migrations = "../../migrations")]
async fn broken_and_disabled_rules_keep_their_applied_definition(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let set = db.rules().await.expect("read");
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");
    let loaded = set.rules;

    // A typo such that the number does not fit into f64: the other rules work.
    set_field(&pool, "frost", "threshold", "1e400")
        .await
        .expect("postgres accepts any number");
    let set = db.rules().await.expect("other rules are readable");
    assert_eq!(broken_ids(&set), ["frost"]);
    assert_eq!(set.rules.len(), 2);
    sqlx::query("UPDATE rule SET enabled = false WHERE id = 'fog'")
        .execute(&pool)
        .await
        .expect("disable");
    let set = db.rules().await.expect("read");
    assert_eq!(set.rules.len(), 1);
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");
    // From the previous definitions the engine decides what to do with their states.
    assert_eq!(db.applied_rules().await.expect("read"), loaded);

    // The previous definition cannot be parsed (the format has changed): it is just unknown.
    sqlx::query("UPDATE rule SET applied_definition = '{\"kind\": \"old\"}' WHERE id = 'fog'")
        .execute(&pool)
        .await
        .expect("update");
    let applied = db.applied_rules().await.expect("other rules are readable");
    assert_eq!(applied.len(), 2);
}

fn broken_ids(set: &RuleSet) -> Vec<&str> {
    set.broken.iter().map(|b| b.id.as_str()).collect()
}

#[sqlx::test(migrations = "../../migrations")]
async fn rule_changes_are_committed_together_or_not_at_all(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let set = db.rules().await.expect("read");
    // A `started` without a measurement violates the CHECK: the event will not be written.
    let invalid = Event {
        cause: Cause::RuleDisabled,
        ..event("a", "frost", Transition::Started, day_start())
    };
    db.commit_rule_changes(&[invalid], &set.rules)
        .await
        .expect_err("event violates the constraint");
    let applied: i64 =
        sqlx::query_scalar("SELECT count(*) FROM rule WHERE applied_definition IS NOT NULL")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(applied, 0);
}

#[sqlx::test(migrations = "../../migrations")]
async fn typo_in_a_rule_that_never_ran_can_be_fixed(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let deep_frost = RuleId::new("deep_frost").expect("valid id");
    sqlx::query(
        r#"INSERT INTO rule (id, name, definition) VALUES ('deep_frost', 'x',
           '{"kind": "threshold", "metric": "temprature", "direction": "below", "threshold": -20}')"#,
    )
    .execute(&pool)
    .await
    .expect("insert");
    // weatherd has started, but the broken rule does not count as applied.
    let set = db.rules().await.expect("read");
    assert_eq!(broken_ids(&set), ["deep_frost"]);
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");

    set_field(&pool, "deep_frost", "metric", r#""temperature""#)
        .await
        .expect("the rule has never run");
    let set = db.rules().await.expect("read");
    assert!(set.broken.is_empty());
    assert!(set.rules.iter().any(|r| r.id == deep_frost));
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");
    // The rule works now: its metric is fixed.
    set_field(&pool, "deep_frost", "metric", r#""wind_speed""#)
        .await
        .expect_err("the rule is in use");
}

#[sqlx::test(migrations = "../../migrations")]
async fn identity_of_a_rule_cannot_change(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let set = db.rules().await.expect("read");
    db.commit_rule_changes(&[], &set.rules)
        .await
        .expect("commit");
    for (field, value) in [
        ("metric", r#""wind_speed""#),
        ("direction", r#""above""#),
        ("kind", r#""window""#),
    ] {
        let error = set_field(&pool, "frost", field, value)
            .await
            .expect_err(field);
        assert!(error.to_string().contains("cannot be changed"), "{error}");
    }
    let rename = "UPDATE rule SET id = 'ice' WHERE id = 'frost'";
    assert!(sqlx::query(rename).execute(&pool).await.is_err(), "rename");
    // `TRUNCATE` does not fire row triggers: it has a ban of its own.
    for sql in ["DELETE FROM rule WHERE id = 'frost'", "TRUNCATE rule"] {
        let error = sqlx::query(sql).execute(&pool).await.expect_err(sql);
        assert!(
            error.to_string().contains("never deleted"),
            "{sql}: {error}"
        );
    }

    // Deletion is a mark: the rule is not loaded, but its id stays taken.
    sqlx::query("UPDATE rule SET deleted_at = now() WHERE id = 'frost'")
        .execute(&pool)
        .await
        .expect("soft delete");
    let set = db.rules().await.expect("read");
    assert!(set.rules.iter().all(|r| r.id.as_str() != "frost"));
    let reuse = "INSERT INTO rule (id, name, definition) VALUES ('frost', 'x', '{\"kind\": \"threshold\"}')";
    assert!(sqlx::query(reuse).execute(&pool).await.is_err());
}

#[sqlx::test(migrations = "../../migrations")]
async fn new_system_default_keeps_manual_changes(pool: PgPool) {
    assert!(!customized(&pool, "frost").await);
    set_field(&pool, "frost", "hysteresis", "1.5")
        .await
        .expect("hysteresis may change");
    assert!(customized(&pool, "frost").await);

    // This is how a migration changes defaults (the template is in
    // `docs/develop/internals/rules.md` and in the `rule` migration).
    for rule in ["frost", "fog"] {
        sqlx::query(
            "UPDATE rule SET
                 definition = CASE WHEN customized THEN definition
                              ELSE jsonb_set(default_definition, '{cooldown_secs}', '3600') END,
                 default_definition = jsonb_set(default_definition, '{cooldown_secs}', '3600')
             WHERE id = $1",
        )
        .bind(rule)
        .execute(&pool)
        .await
        .expect("new default");
    }
    let set = Storage::from_pool(pool.clone())
        .rules()
        .await
        .expect("read");
    let spec = |id: &str| {
        let rule = set.rules.iter().find(|r| r.id.as_str() == id);
        let rule = rule.expect("rule loaded");
        let t = rule.spec.condition();
        (t.hysteresis, t.cooldown_secs)
    };
    assert_eq!(spec("frost"), (1.5, 1800), "manual change survives");
    assert_eq!(
        spec("fog"),
        (200.0, 3600),
        "untouched rule gets the new default"
    );
    assert!(customized(&pool, "frost").await);
    assert!(!customized(&pool, "fog").await);
}

/// The latest measurements of the pairs, each in its own period `[from, before)` and no more than
/// its own `limit`, by station, metric and time.
#[sqlx::test(migrations = "../../migrations")]
async fn measurements_between_are_the_last_of_each_pair(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let t0 = day_start();
    let minute = |m| t0 + TimeDelta::minutes(m);
    let mut observations: Vec<Observation> = (0..5)
        .map(|m| obs("a", minute(m), temp(m as f32)))
        .collect();
    // Visibility is in one report only, and not the last one.
    observations[1].metrics.visibility = Some(900.0);
    observations.push(obs("b", t0, temp(-5.0)));
    db.write(&[station("a"), station("b")], &observations)
        .await
        .expect("write");

    let wanted = |id: &str, metric, from, before, limit| Wanted {
        station: StationId::new("msc", id),
        metric,
        from,
        before,
        limit,
    };
    let got = db
        .measurements_between(&[
            wanted("b", Metric::Temperature, t0, minute(5), 3),
            // The boundary `before` is excluded, `from` is included.
            wanted("a", Metric::Temperature, minute(1), minute(4), 2),
            wanted("a", Metric::Visibility, t0, minute(5), 3),
            // Nothing in the period.
            wanted("a", Metric::Temperature, minute(5), minute(9), 3),
        ])
        .await
        .expect("read");
    let got: Vec<(&str, Metric, i64, f32)> = got
        .iter()
        .map(|m| {
            let minute = (m.observed_at - t0).num_minutes();
            (m.station.as_str(), m.metric, minute, m.value)
        })
        .collect();
    assert_eq!(
        got,
        [
            ("msc-a", Metric::Temperature, 2, 2.0),
            ("msc-a", Metric::Temperature, 3, 3.0),
            ("msc-a", Metric::Visibility, 1, 900.0),
            ("msc-b", Metric::Temperature, 0, -5.0),
        ]
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn locked_table_fails_the_write_instead_of_hanging(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let t0 = day_start();
    let mut manual = pool.begin().await.expect("begin");
    sqlx::query("LOCK TABLE observation, event")
        .execute(&mut *manual)
        .await
        .expect("lock");
    let patience = Duration::from_secs(10);
    let (stations, rows) = ([station("a")], [obs("a", t0, temp(1.0))]);
    let events = [event("a", "frost", Transition::Started, t0)];
    let observations = tokio::time::timeout(patience, db.write(&stations, &rows));
    let events = tokio::time::timeout(patience, db.write_events(&events));
    for result in [observations.await, events.await] {
        let error = result.expect("gives up by itself").expect_err("locked");
        assert!(error.is_lock_timeout(), "{error}");
    }
    manual.rollback().await.expect("rollback");
    db.write(&stations, &rows).await.expect("retry");
}

#[sqlx::test(migrations = "../../migrations")]
async fn rule_locked_by_an_open_transaction_fails_the_write_instead_of_hanging(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let rules = db.rules().await.expect("read").rules;
    // Someone is editing a rule by hand and has not finished the transaction.
    let mut edit = pool.begin().await.expect("begin");
    sqlx::query("UPDATE rule SET name = 'editing' WHERE id = 'frost'")
        .execute(&mut *edit)
        .await
        .expect("update");
    let write = db.commit_rule_changes(&[], &rules);
    let result = tokio::time::timeout(Duration::from_secs(10), write).await;
    result
        .expect("gives up by itself")
        .expect_err("row is locked");
    assert!(db.applied_rules().await.expect("read").is_empty());

    edit.commit().await.expect("commit");
    db.commit_rule_changes(&[], &rules).await.expect("retry");
    assert_eq!(db.applied_rules().await.expect("read"), rules);
}
