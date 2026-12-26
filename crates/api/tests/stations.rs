//! Station overview: the real monitor and Postgres + TimescaleDB from docker compose.

#![allow(clippy::expect_used)]

mod common;

use std::sync::{Arc, LazyLock};

use axum::Router;
use axum::http::StatusCode;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::mpsc;
use uuid::Uuid;
use ventus_core::{
    Batch, DelayCounts, FaultKind, HourlyHealth, Metric, Metrics, Observation, Outage, OutageEnd,
    OutageScope, SensorFault, Source, StationAliases, StationId, StationInfo,
};
use ventus_monitor::{Monitor, query_channel};
use ventus_storage::{HealthChanges, SavedHealth, Storage};

use common::get;

/// Start of the hour in which the tests were started: the same for all, so that a change of the
/// hour in the middle of a test does not shift what is expected.
static THIS_HOUR: LazyLock<DateTime<Utc>> = LazyLock::new(|| {
    let hour = Utc::now().duration_trunc(TimeDelta::hours(1));
    hour.expect("truncatable")
});

fn hour(hours_ago: i64) -> DateTime<Utc> {
    *THIS_HOUR - TimeDelta::hours(hours_ago)
}

fn id(name: &str) -> StationId {
    StationId::new("msc", name)
}

fn info(name: &str) -> StationInfo {
    StationInfo {
        id: id(name),
        source: Source::MscSwob,
        name: format!("Station {name}"),
        lat: 45.0,
        lon: -75.0,
        elevation: Some(12.0),
        aliases: StationAliases {
            icao: Some("CYXX".into()),
            ..StationAliases::default()
        },
    }
}

fn obs(name: &str, observed_at: DateTime<Utc>, delay: TimeDelta) -> Observation {
    Observation {
        station: id(name),
        source: Source::MscSwob,
        observed_at,
        fetched_at: observed_at + delay,
        metrics: Metrics {
            temperature: Some(1.0),
            ..Metrics::default()
        },
    }
}

/// Wind as it never is.
fn storm(at: DateTime<Utc>) -> Observation {
    let mut obs = obs("b", at, TimeDelta::seconds(40));
    obs.metrics.wind_speed = Some(51.5);
    obs
}

/// A monitor that has seen ten minutes of station `msc-a` (delay 40 s) and knows about `msc-b`.
fn monitor() -> Monitor {
    let now = Utc::now();
    let start = now - TimeDelta::minutes(12);
    let mut monitor = Monitor::new([Source::MscSwob], &[], SavedHealth::default(), start);
    monitor.describe([info("a"), info("b")]);
    for minute in 0..10 {
        let at = start + TimeDelta::minutes(minute);
        let batch = Batch {
            observations: vec![obs("a", at, TimeDelta::seconds(40))],
            ..Batch::new(Source::MscSwob)
        };
        monitor.apply(&batch, at + TimeDelta::seconds(40));
    }
    monitor
}

/// `api`: what the API works with; only the overview of "now" does without a database.
fn router(storage: Storage, api: Option<Storage>) -> Router {
    router_of(monitor(), storage, api)
}

fn router_of(monitor: Monitor, storage: Storage, api: Option<Storage>) -> Router {
    let (batches, rx) = mpsc::channel::<Arc<Batch>>(1);
    let (handle, queries) = query_channel();
    tokio::spawn(ventus_monitor::run(storage, monitor, rx, queries));
    // The monitor runs while the batch channel is open.
    tokio::spawn(async move { batches.closed().await });
    let (processor, _) = ventus_processor::query_channel(1);
    let reloader = ventus_processor::reload_channel().0;
    ventus_api::router(processor, handle, api, reloader, common::no_limits())
}

fn app(storage: Storage) -> Router {
    router(storage.clone(), Some(storage))
}

#[sqlx::test(migrations = "../../migrations")]
async fn overview_lists_every_known_station(pool: PgPool) {
    let app = app(Storage::from_pool(pool));
    let (status, body) = get(&app, "/v1/stations?limit=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["next_after"], "msc-a");
    assert_eq!(body["has_more"], true);
    let mut a = body["data"][0].clone();
    let observed_at = a["last_observed_at"].take();
    assert!(observed_at.is_string());
    assert_eq!(
        a,
        json!({
            "station": "msc-a", "name": "Station a", "source": "msc-swob",
            "lat": 45.0, "lon": -75.0, "elevation": 12.0,
            "status": "ok", "last_observed_at": null, "interval_secs": 60, "steady": true,
            "delay_secs": 40, "faults": [], "outage": null
        })
    );

    let (_, body) = get(&app, "/v1/stations?after=msc-a").await;
    assert_eq!(body["data"][0]["station"], "msc-b");
    assert_eq!(body["data"][0]["status"], "unknown");
    assert_eq!(body["data"][0]["last_observed_at"], Value::Null);
    assert_eq!(body["has_more"], false);
    let (_, body) = get(&app, "/v1/stations?status=unknown&source=msc-swob").await;
    assert_eq!(body["data"].as_array().map(Vec::len), Some(1));
    // An empty page does not move the cursor.
    let (_, body) = get(&app, "/v1/stations?after=msc-b").await;
    assert_eq!(body["next_after"], "msc-b");
    let (_, body) = get(&app, "/v1/stations?status=silent").await;
    assert_eq!(body["next_after"], Value::Null);

    let (status, body) = get(&app, "/v1/sources").await;
    assert_eq!(status, StatusCode::OK);
    let source = &body["data"][0];
    assert_eq!(source["source"], "msc-swob");
    assert_eq!(source["status"], "ok");
    assert_eq!(
        source["stations"],
        json!({"total": 2, "ok": 1, "partial": 0, "suspect": 0, "silent": 0, "source_down": 0, "unknown": 1})
    );
    // No one waited longer than 40 seconds, although the bucket boundary is a minute.
    assert_eq!(source["delay"]["p95_secs"], 40);
    let attribution = &source["attribution"];
    assert_eq!(
        attribution["provider"],
        "Environment and Climate Change Canada"
    );
    for field in ["url", "license", "license_url", "notice", "changes"] {
        assert!(attribution[field].is_string(), "{field}: {attribution}");
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn wrong_requests_are_explained(pool: PgPool) {
    let app = app(Storage::from_pool(pool));
    for (uri, expected) in [
        ("/v1/stations?limit=0", StatusCode::BAD_REQUEST),
        ("/v1/stations?limit=1001", StatusCode::BAD_REQUEST),
        ("/v1/stations?after=", StatusCode::BAD_REQUEST),
        ("/v1/stations?source=nope", StatusCode::BAD_REQUEST),
        ("/v1/stations?status=nope", StatusCode::BAD_REQUEST),
        ("/v1/stations/msc-x", StatusCode::NOT_FOUND),
        ("/v1/stations/msc-x/health", StatusCode::NOT_FOUND),
        ("/v1/stations/msc-x/outages", StatusCode::NOT_FOUND),
        ("/v1/stations/msc-x/faults", StatusCode::NOT_FOUND),
        (
            "/v1/stations/msc-a/faults?from=2010-01-01T00:00:00Z&to=2026-01-01T00:00:00Z",
            StatusCode::BAD_REQUEST,
        ),
        ("/v1/stations/%FF", StatusCode::BAD_REQUEST),
        ("/v1/stations/a%00b", StatusCode::NOT_FOUND),
        (
            "/v1/stations/msc-a/health?resolution=raw",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/v1/stations/msc-a/health?from=2026-01-01T00:00:00Z&to=2026-06-01T00:00:00Z",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/v1/stations/msc-a/outages?from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, body) = get(&app, uri).await;
        assert_eq!(status, expected, "{uri}: {body}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
}

fn stored_hour(at: DateTime<Utc>, delays: [u32; 12], max_secs: i64) -> HourlyHealth {
    HourlyHealth {
        station: id("a"),
        hour: at,
        interval: Some(TimeDelta::minutes(1)),
        steady: true,
        delays: DelayCounts(delays),
        max_delay: TimeDelta::seconds(max_secs),
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn details_and_history_come_from_the_database(pool: PgPool) {
    common::stop_background_jobs(&pool).await;
    let db = Storage::from_pool(pool);
    // A day ago and earlier there is nothing, after that every second minute of two hours.
    let rows: Vec<_> = (0..60)
        .map(|i| {
            obs(
                "a",
                hour(5) + TimeDelta::minutes(2 * i),
                TimeDelta::seconds(40),
            )
        })
        .collect();
    db.write(&[info("a")], &rows).await.expect("seed");
    let changes = HealthChanges {
        // 20 measurements within 2 minutes, 10 from 5 to 10.
        hours: vec![
            stored_hour(hour(5), [0, 20, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0], 400),
            // The delay was measured, but no measurements were made in this hour.
            stored_hour(hour(2), [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 30),
        ],
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("seed health");
    let app = app(db);

    let (status, body) = get(&app, "/v1/stations/msc-a").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["station"], "msc-a");
    assert_eq!(body["icao"], "CYXX");
    assert_eq!(body["wmo"], Value::Null);
    assert_eq!(body["metrics"]["temperature"]["interval_secs"], 60);
    // 31 from the database and 9 (without the first poll) from memory; if the hour has changed, a
    // part of the memory is lost.
    let delay = &body["delay_24h"];
    assert_eq!(delay["max_secs"], 400);
    assert_eq!(delay["p95_secs"], 400);
    // 60 measurements out of 1440 and out of 10,080.
    assert_eq!(body["completeness_24h"], 0.042);
    assert_eq!(body["completeness_7d"], 0.006);

    let (status, body) = get(&app, "/v1/stations/msc-b").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["delay_24h"], Value::Null);
    assert_eq!(body["completeness_24h"], Value::Null);
    assert_eq!(body["metrics"], json!({}));

    let (status, body) = get(&app, "/v1/stations/msc-a/health").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["resolution"], "1h");
    let points = body["data"].as_array().expect("points");
    assert_eq!(points.len(), 3, "{body}");
    let time = |p: &Value| p["time"].as_str().and_then(|t| t.parse().ok());
    assert_eq!(time(&points[0]), Some(hour(5)));
    assert_eq!(points[0]["samples"], 30);
    assert_eq!(points[0]["steady"], true);
    assert_eq!(
        points[0]["delay"],
        json!({"measurements": 30, "p50_secs": 120, "p95_secs": 400, "max_secs": 400})
    );
    // There are measurements, but the delay was not measured.
    assert_eq!(time(&points[1]), Some(hour(4)));
    assert_eq!(points[1]["samples"], 30);
    assert_eq!(points[1]["delay"], Value::Null);
    assert_eq!(points[1]["steady"], Value::Null);
    assert_eq!(time(&points[2]), Some(hour(2)));
    assert_eq!(points[2]["samples"], 0);

    // Days are made of the same hours (there may be two of them if it is night now).
    let (status, body) = get(&app, "/v1/stations/msc-a/health?resolution=1d").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let days = body["data"].as_array().expect("points");
    let sum = |f: &dyn Fn(&Value) -> Option<i64>| days.iter().filter_map(f).sum::<i64>();
    assert_eq!(sum(&|d| d["samples"].as_i64()), 60);
    assert_eq!(sum(&|d| d["delay"]["measurements"].as_i64()), 31);
}

#[sqlx::test(migrations = "../../migrations")]
async fn outages_are_of_the_station_its_source_and_ours(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let outage = |scope, from: i64, to: Option<(i64, Option<bool>)>| Outage {
        id: Uuid::now_v7(),
        scope,
        started_at: hour(from),
        end: to.map(|(at, late)| OutageEnd { at: hour(at), late }),
    };
    let changes = HealthChanges {
        outages: vec![
            outage(OutageScope::Station(id("a")), 50, Some((40, Some(false)))),
            outage(
                OutageScope::Source(Source::MscSwob),
                30,
                Some((28, Some(true))),
            ),
            outage(OutageScope::Weatherd, 20, Some((18, None))),
            outage(OutageScope::Station(id("a")), 5, None),
            // Not its own.
            outage(OutageScope::Station(id("b")), 5, None),
            outage(OutageScope::Source(Source::Shmu), 5, None),
        ],
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("seed");
    let app = app(db);
    let rows = |body: &Value| -> Vec<(String, Value, Value)> {
        let data = body["data"].as_array().expect("outages");
        let row = |o: &Value| {
            let cause = o["cause"].as_str().expect("cause").to_owned();
            (cause, o["ended_at"].is_null().into(), o["outcome"].clone())
        };
        data.iter().map(row).collect()
    };
    let row = |cause: &str, open: bool, outcome: Value| (cause.to_owned(), open.into(), outcome);

    let (status, body) = get(&app, "/v1/stations/msc-a/outages").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["truncated"], false);
    assert_eq!(
        rows(&body),
        [
            row("station", true, Value::Null),
            row("weatherd", false, Value::Null),
            row("source", false, "late".into()),
            row("station", false, "gap".into()),
        ]
    );

    // Only the edge of the source outage touches the period; one that ended at `from` does not
    // count.
    let span = |from: i64, to: i64| {
        let text = |h| hour(h).format("%Y-%m-%dT%H:%M:%SZ");
        format!(
            "/v1/stations/msc-a/outages?from={}&to={}",
            text(from),
            text(to)
        )
    };
    let (_, body) = get(&app, &span(29, 21)).await;
    assert_eq!(rows(&body), [row("source", false, "late".into())]);
    let (_, body) = get(&app, &span(28, 20)).await;
    assert_eq!(rows(&body), []);
}

#[sqlx::test(migrations = "../../migrations")]
async fn faults_are_shown_now_and_in_the_past(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let past = SensorFault {
        id: Uuid::now_v7(),
        station: id("b"),
        metric: Metric::Temperature,
        kind: FaultKind::Stuck,
        started_at: hour(50),
        ended_at: Some(hour(20)),
        value: Some(0.0),
    };
    let changes = HealthChanges {
        faults: vec![past.clone()],
        ..HealthChanges::default()
    };
    db.record_health(&changes).await.expect("seed");

    let mut monitor = monitor();
    let start = Utc::now() - TimeDelta::minutes(5);
    for minute in 0..4 {
        let at = start + TimeDelta::minutes(minute);
        let batch = Batch {
            observations: vec![storm(at)],
            ..Batch::new(Source::MscSwob)
        };
        monitor.apply(&batch, at + TimeDelta::seconds(40));
    }
    let app = router_of(monitor, db.clone(), Some(db));

    let (status, body) = get(&app, "/v1/stations?status=suspect").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"].as_array().map(Vec::len), Some(1));
    let mut fault = body["data"][0]["faults"][0].clone();
    assert!(fault["started_at"].take().is_string());
    assert_eq!(
        fault,
        json!({"metric": "wind_speed", "kind": "implausible", "started_at": null, "value": 51.5})
    );

    let (status, body) = get(&app, "/v1/stations/msc-b/faults").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["truncated"], false);
    let time = |t: &Value| t.as_str().and_then(|t| t.parse::<DateTime<Utc>>().ok());
    let row = &body["data"][0];
    assert_eq!(row["id"], past.id.to_string());
    assert_eq!(
        (&row["metric"], &row["kind"]),
        (&json!("temperature"), &json!("stuck"))
    );
    assert_eq!(time(&row["started_at"]), Some(hour(50)));
    assert_eq!(time(&row["ended_at"]), Some(hour(20)));
    assert_eq!(row["value"], 0.0);
    let (_, body) = get(&app, "/v1/stations/msc-a/faults").await;
    assert_eq!(body["data"], json!([]), "of another station");
}

#[sqlx::test(migrations = "../../migrations")]
async fn overview_works_without_the_database(pool: PgPool) {
    let app = router(Storage::from_pool(pool), None);
    for uri in ["/v1/stations", "/v1/sources"] {
        let (status, body) = get(&app, uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }
    for uri in ["", "/health", "/outages", "/faults"] {
        let (status, body) = get(&app, &format!("/v1/stations/msc-a{uri}")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
    }
}

/// A stopped monitor gives an answer at once instead of hanging.
#[tokio::test]
async fn stopped_monitor_answers_503() {
    let app = common::router(None);
    for uri in ["/v1/stations", "/v1/stations/msc-a", "/v1/sources"] {
        let (status, body) = get(&app, uri).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {body}");
    }
}
