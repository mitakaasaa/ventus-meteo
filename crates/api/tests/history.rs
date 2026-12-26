//! `GET /v1/history` against Postgres + TimescaleDB from docker compose. `#[sqlx::test]` creates a
//! separate database for each test and applies the migrations.

#![allow(clippy::expect_used)]

mod common;

use axum::Router;
use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta, Utc};
use sqlx::PgPool;
use ventus_core::{Metrics, Observation, Source, StationId};
use ventus_storage::Storage;

use common::{day_start, get, router, station, stop_background_jobs, ts};

fn obs(at: DateTime<Utc>, temperature: f32) -> Observation {
    Observation {
        station: StationId::new("msc", "a"),
        source: Source::MscSwob,
        observed_at: at,
        fetched_at: at + TimeDelta::seconds(30),
        metrics: Metrics {
            temperature: Some(temperature),
            ..Metrics::default()
        },
    }
}

/// Station `msc-a` with observations every 10 minutes in the first 2 hours of the day
/// `day_start()`.
async fn app(pool: PgPool) -> Router {
    let storage = Storage::from_pool(pool);
    let t0 = day_start();
    let rows: Vec<_> = (0..12)
        .map(|i| obs(t0 + TimeDelta::minutes(10 * i), i as f32))
        .collect();
    storage.write(&[station("a")], &rows).await.expect("seed");
    router(Some(storage))
}

#[sqlx::test(migrations = "../../migrations")]
async fn raw_history_in_range(pool: PgPool) {
    let t0 = day_start();
    let uri = format!(
        "/v1/history/msc-a?from={}&to={}",
        ts(t0 + TimeDelta::minutes(20)),
        ts(t0 + TimeDelta::minutes(50)),
    );
    let (status, body) = get(&app(pool).await, &uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["station"], "msc-a");
    assert_eq!(body["resolution"], "raw");
    assert_eq!(body["truncated"], false);
    let data = body["data"].as_array().expect("data array");
    // 20, 30, 40 minutes; 50 is the boundary and is excluded.
    let temps: Vec<_> = data.iter().map(|p| p["temperature"].as_f64()).collect();
    assert_eq!(temps, vec![Some(2.0), Some(3.0), Some(4.0)]);
    assert_eq!(data[0]["source"], "msc-swob");
    assert!(data[0]["observed_at"].is_string() && data[0]["fetched_at"].is_string());
    assert!(data[0]["wind_speed"].is_null());
}

#[sqlx::test(migrations = "../../migrations")]
async fn hourly_and_daily_history(pool: PgPool) {
    stop_background_jobs(&pool).await;
    let t0 = day_start();
    let app = app(pool).await;
    let range = format!("from={}&to={}", ts(t0), ts(t0 + TimeDelta::days(1)));

    let (status, body) = get(&app, &format!("/v1/history/msc-a?resolution=1h&{range}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["resolution"], "1h");
    let hours = body["data"].as_array().expect("data array");
    assert_eq!(hours.len(), 2);
    assert_eq!(hours[0]["start"], ts(t0));
    assert_eq!(hours[0]["samples"], 6);
    // 0..=5 gives a mean of 2.5.
    assert_eq!(hours[0]["temperature_avg"], 2.5);
    assert_eq!(hours[0]["temperature_min"], 0.0);
    assert_eq!(hours[1]["temperature_max"], 11.0);
    assert!(hours[0]["precipitation_hours"].is_null());

    let (status, body) = get(&app, &format!("/v1/history/msc-a?resolution=1d&{range}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let days = body["data"].as_array().expect("data array");
    assert_eq!(days.len(), 1);
    assert_eq!(days[0]["samples"], 12);
    assert_eq!(days[0]["temperature_avg"], 5.5);
}

#[sqlx::test(migrations = "../../migrations")]
async fn unknown_station_is_404_but_empty_period_is_200(pool: PgPool) {
    let app = app(pool).await;
    let (status, _) = get(&app, "/v1/history/msc-zzz").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let t0 = day_start();
    let uri = format!(
        "/v1/history/msc-a?from={}&to={}",
        ts(t0 - TimeDelta::days(1)),
        ts(t0),
    );
    let (status, body) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"].as_array().map(Vec::len), Some(0));
}

#[sqlx::test(migrations = "../../migrations")]
async fn invalid_parameters_are_400(pool: PgPool) {
    let app = app(pool).await;
    let t0 = day_start();
    for uri in [
        // from after to
        format!(
            "/v1/history/msc-a?from={}&to={}",
            ts(t0),
            ts(t0 - TimeDelta::hours(1))
        ),
        // raw longer than 7 days
        format!(
            "/v1/history/msc-a?from={}&to={}",
            ts(t0 - TimeDelta::days(8)),
            ts(t0)
        ),
        "/v1/history/msc-a?resolution=5m".to_owned(),
        "/v1/history/msc-a?from=yesterday".to_owned(),
        // Does not fit into the date type or into the database
        "/v1/history/msc-a?to=-262143-01-01T00:00:00Z".to_owned(),
        "/v1/history/msc-a?from=-9000-01-01T00:00:00Z&to=-9000-01-02T00:00:00Z".to_owned(),
        "/v1/history/%00".to_owned(),
        "/v1/history/%FF".to_owned(),
    ] {
        let (status, body) = get(&app, &uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
    // The resolution as it is written in the request.
    let uri = format!(
        "/v1/history/msc-a?resolution=1h&from={}&to={}",
        ts(t0 - TimeDelta::days(91)),
        ts(t0)
    );
    let (status, body) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        "period too long for resolution `1h`: max 90 days"
    );
}
