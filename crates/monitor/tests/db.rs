//! The monitor and its tables against Postgres from docker compose: each test has its own database.
#![allow(clippy::expect_used)]

use std::sync::Arc;

use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use sqlx::PgPool;
use tokio::sync::mpsc;
use uuid::Uuid;
use ventus_core::{
    Batch, DelayCounts, FaultKind, HourlyHealth, Metric, Metrics, Observation, Origin, Outage,
    OutageEnd, OutageScope, SensorFault, Source, StationId,
};
use ventus_monitor::{Monitor, query_channel};
use ventus_storage::{HealthChanges, SavedHealth, Storage};

fn station() -> StationId {
    StationId::new("msc", "a")
}

fn hour(hours_ago: i64) -> DateTime<Utc> {
    let now = Utc::now().duration_trunc(TimeDelta::hours(1));
    now.expect("truncatable") - TimeDelta::hours(hours_ago)
}

fn health(at: DateTime<Utc>, delays_min: &[i64]) -> HourlyHealth {
    let mut delays = DelayCounts::default();
    for &m in delays_min {
        delays.add(TimeDelta::minutes(m));
    }
    HourlyHealth {
        station: station(),
        hour: at,
        interval: Some(TimeDelta::minutes(1)),
        steady: true,
        delays,
        max_delay: TimeDelta::minutes(delays_min.iter().copied().max().unwrap_or(0)),
    }
}

/// Each bucket goes to its own column: all twelve are different.
#[sqlx::test(migrations = "../../migrations")]
async fn hour_written_in_two_parts_is_added_up(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let at = hour(3);
    let mut first = health(at, &[7]);
    first.delays = DelayCounts(std::array::from_fn(|i| 10 * (i as u32 + 1)));
    let mut second = health(at, &[3]);
    second.delays = DelayCounts(std::array::from_fn(|i| i as u32 + 1));
    second.interval = None;
    second.steady = false;
    for part in [first, second] {
        let changes = HealthChanges {
            hours: vec![part],
            ..HealthChanges::default()
        };
        db.record_health(&changes).await.expect("write");
    }
    let row: (i32, bool, i32, Vec<i32>) = sqlx::query_as(
        "SELECT interval_s, steady, max_delay_s, ARRAY[delay_1, delay_2, delay_3, delay_5,
             delay_10, delay_15, delay_20, delay_30, delay_45, delay_60, delay_120, delay_more]
         FROM station_health_1h",
    )
    .fetch_one(&pool)
    .await
    .expect("one row");
    let sums: Vec<i32> = (1..=12).map(|i| 11 * i).collect();
    assert_eq!(row, (60, false, 7 * 60, sums));
}

#[sqlx::test(migrations = "../../migrations")]
async fn day_adds_up_its_hours(pool: PgPool) {
    // The TimescaleDB scheduler refreshes the aggregate by itself; two refreshes at once are
    // impossible, and a read during one may miss some rows.
    sqlx::query("SELECT _timescaledb_functions.stop_background_workers()")
        .execute(&pool)
        .await
        .expect("stop background jobs");
    let db = Storage::from_pool(pool.clone());
    let day = Utc::now().duration_trunc(TimeDelta::days(1));
    let day = day.expect("truncatable") - TimeDelta::days(2);
    let mut unsteady = health(day + TimeDelta::hours(5), &[1, 200]);
    unsteady.steady = false;
    unsteady.interval = Some(TimeDelta::minutes(10));
    let changes = HealthChanges {
        hours: vec![health(day, &[1, 1, 4]), unsteady],
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("write");
    let read = || async {
        sqlx::query_as::<_, (DateTime<Utc>, i64, i64, i32, i32, i64, i64, i64)>(
            "SELECT day, hours, steady_hours, interval_s, max_delay_s, delay_1, delay_5, delay_more
             FROM station_health_1d",
        )
        .fetch_all(&pool)
        .await
        .expect("read")
    };
    let expected = [(day, 2, 1, 600, 200 * 60, 3, 1, 1)];
    assert_eq!(read().await, expected);
    // What was refreshed equals what was computed on the fly.
    sqlx::query("CALL refresh_continuous_aggregate('station_health_1d', NULL, NULL)")
        .execute(&pool)
        .await
        .expect("refresh");
    assert_eq!(read().await, expected);
}

/// Hourly rows live for 90 days, daily ones forever: a refresh must not reach where the hourly rows
/// are already gone, it would erase the daily ones.
#[sqlx::test(migrations = "../../migrations")]
async fn daily_health_outlives_the_hourly_one(pool: PgPool) {
    let rows: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT hypertable_name::text, proc_name::text,
             CASE proc_name
                 WHEN 'policy_compression' THEN
                     (config->>'compress_after')::interval >= INTERVAL '2 days'
                 WHEN 'policy_retention' THEN
                     (config->>'drop_after')::interval = INTERVAL '90 days'
                 WHEN 'policy_refresh_continuous_aggregate' THEN
                     (config->>'start_offset')::interval
                         BETWEEN INTERVAL '60 days' AND INTERVAL '89 days'
             END
         FROM timescaledb_information.jobs
         WHERE hypertable_name LIKE 'station_health%'
         ORDER BY hypertable_name, proc_name",
    )
    .fetch_all(&pool)
    .await
    .expect("jobs");
    let expected = [
        ("station_health_1d", "policy_refresh_continuous_aggregate"),
        ("station_health_1h", "policy_compression"),
        ("station_health_1h", "policy_retention"),
    ];
    let expected = expected.map(|(table, job)| (table.to_owned(), job.to_owned(), true));
    assert_eq!(rows, expected);
}

#[sqlx::test(migrations = "../../migrations")]
async fn only_open_outages_are_loaded(pool: PgPool) {
    let db = Storage::from_pool(pool);
    assert_eq!(
        db.saved_health(Utc::now()).await.expect("read"),
        SavedHealth::default()
    );
    let outage = |scope, end| Outage {
        id: Uuid::now_v7(),
        scope,
        started_at: hour(5),
        end,
    };
    let end = |late| Some(OutageEnd { at: hour(1), late });
    let mut silent = outage(OutageScope::Station(station()), None);
    let source = outage(OutageScope::Source(Source::ESoh), None);
    let changes = HealthChanges {
        hours: Vec::new(),
        outages: vec![
            silent.clone(),
            source.clone(),
            outage(OutageScope::Weatherd, end(None)),
            outage(OutageScope::Station(station()), end(Some(true))),
        ],
        alive_at: Some(hour(1)),
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("write");
    let saved = db.saved_health(Utc::now()).await.expect("read");
    assert_eq!(saved.outages, [silent.clone(), source.clone()]);
    assert_eq!(saved.alive_at, Some(hour(1)));

    // The same outage has ended: the same row.
    silent.end = end(Some(false));
    let changes = HealthChanges {
        outages: vec![silent],
        alive_at: Some(hour(0)),
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("write");
    let saved = db.saved_health(Utc::now()).await.expect("read");
    assert_eq!(saved.outages, [source]);
    assert_eq!(saved.alive_at, Some(hour(0)));
}

/// Every kind of fault goes through the table; the ones that have ended are not needed at startup.
#[sqlx::test(migrations = "../../migrations")]
async fn open_faults_are_loaded_and_all_are_listed(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let mut faults: Vec<_> = FaultKind::ALL
        .into_iter()
        .enumerate()
        .map(|(i, kind)| SensorFault {
            id: Uuid::now_v7(),
            station: station(),
            metric: Metric::ALL[i],
            kind,
            started_at: hour(10 - i as i64),
            ended_at: None,
            value: (kind != FaultKind::Silent).then_some(-59.7),
        })
        .collect();
    let write = |faults: &[SensorFault]| {
        let changes = HealthChanges {
            faults: faults.to_vec(),
            ..HealthChanges::default()
        };
        let db = db.clone();
        async move { db.record_health(&changes).await.expect("write") }
    };
    write(&faults).await;
    let saved = db.saved_health(Utc::now()).await.expect("read");
    assert_eq!(saved.faults, faults);

    // Ended: the same row.
    faults[1].ended_at = Some(hour(5));
    write(&faults[1..2]).await;
    let saved = db.saved_health(Utc::now()).await.expect("read");
    assert_eq!(saved.faults, [&faults[..1], &faults[2..]].concat());

    let read = |from: i64, to: i64, limit| {
        let db = db.clone();
        async move {
            let id = station();
            let found = db.station_faults(&id, hour(from), hour(to), limit);
            found.await.expect("read")
        }
    };
    faults.reverse();
    assert_eq!(read(20, 0, 10).await, faults);
    assert_eq!(read(20, 0, 2).await, faults[..2]);
    // Ended at the start of the period: no longer in it; began at its end: not in it yet.
    let kinds = |found: Vec<SensorFault>| found.iter().map(|f| f.kind).collect::<Vec<_>>();
    assert_eq!(
        kinds(read(5, 0, 10).await),
        [FaultKind::Implausible, FaultKind::Spikes, FaultKind::Silent]
    );
    assert_eq!(kinds(read(20, 9, 10).await), [FaultKind::Silent]);
}

/// The channel is closed, which means shutdown: the unfinished hour is in the database by the time
/// the monitor returns.
#[sqlx::test(migrations = "../../migrations")]
async fn unfinished_hour_is_saved_on_stop(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let started = Utc::now();
    let monitor = Monitor::new([Source::MscSwob], &[], SavedHealth::default(), started);
    let (tx, rx) = mpsc::channel(4);
    let running = tokio::spawn(ventus_monitor::run(
        db.clone(),
        monitor,
        rx,
        query_channel().1,
    ));
    for minutes_ago in [3, 2] {
        let batch = Batch {
            source: Source::MscSwob,
            origin: Origin::Live,
            stations: Vec::new(),
            observations: vec![Observation {
                station: station(),
                source: Source::MscSwob,
                observed_at: started - TimeDelta::minutes(minutes_ago),
                fetched_at: started,
                metrics: Metrics::default(),
            }],
        };
        tx.send(Arc::new(batch)).await.expect("running");
    }
    drop(tx);
    running.await.expect("stops");
    // The first poll after startup does not count towards the delay.
    let rows: Vec<(String, i32, i32)> =
        sqlx::query_as("SELECT station_id, delay_2, max_delay_s FROM station_health_1h")
            .fetch_all(&pool)
            .await
            .expect("read");
    assert_eq!(rows, [("msc-a".to_owned(), 1, 120)]);
    let saved = db.saved_health(Utc::now()).await.expect("read");
    assert!(
        saved
            .alive_at
            .is_some_and(|at| at >= started - TimeDelta::seconds(1))
    );
}
