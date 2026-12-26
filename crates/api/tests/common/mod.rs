//! Setup shared by the tests of the API.

// Each test file is a separate crate and uses only a part of this module.
#![allow(dead_code)]

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use chrono::{DateTime, DurationRound, SecondsFormat, TimeDelta, Utc};
use serde_json::Value;
use sqlx::PgPool;
use tower::ServiceExt;
use ventus_api::{Limits, RateLimiter, rate_limiter};
use ventus_core::{Source, StationAliases, StationId, StationInfo};
use ventus_processor::{query_channel, reload_channel};
use ventus_storage::Storage;

/// The API for tests of what comes from the database: the processor, the monitor and the engine are
/// handles without a running task.
pub fn router(storage: Option<Storage>) -> Router {
    ventus_api::router(
        query_channel(1).0,
        ventus_monitor::query_channel().0,
        storage,
        reload_channel().0,
        no_limits(),
    )
}

pub fn no_limits() -> RateLimiter {
    rate_limiter(Limits::off()).0
}

/// The response to a `GET`: status and body. The body is JSON for any status, errors included.
pub async fn get(app: &Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::get(uri)
        .body(Body::empty())
        .expect("valid request");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("router never fails");
    let status = response.status();
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let body = to_bytes(response.into_body(), 4 << 20)
        .await
        .expect("body readable");
    assert_eq!(
        content_type.as_ref().and_then(|v| v.to_str().ok()),
        Some("application/json"),
        "{uri}"
    );
    (status, serde_json::from_slice(&body).expect("json body"))
}

/// Station `msc-{id}`.
pub fn station(id: &str) -> StationInfo {
    StationInfo {
        id: StationId::new("msc", id),
        source: Source::MscSwob,
        name: format!("Station {id}"),
        lat: 45.0,
        lon: -75.0,
        elevation: None,
        aliases: StationAliases::default(),
    }
}

/// Stops the TimescaleDB scheduler of the test database and waits for its running jobs: while an
/// aggregate is being refreshed, a read may miss some of its hours.
pub async fn stop_background_jobs(pool: &PgPool) {
    let stopped: bool =
        sqlx::query_scalar("SELECT _timescaledb_functions.stop_background_workers()")
            .fetch_one(pool)
            .await
            .expect("stop background jobs");
    assert!(stopped);
}

/// Start of the day two days ago (within the retention of raw data).
pub fn day_start() -> DateTime<Utc> {
    Utc::now()
        .duration_trunc(TimeDelta::days(1))
        .expect("truncatable")
        - TimeDelta::days(2)
}

/// Time as the API writes it. It fits into a URL too: a `+` in the offset would have to be encoded,
/// `Z` does not.
pub fn ts(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}
