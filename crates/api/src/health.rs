//! `/healthz`: whether the service is alive and its data fresh.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use utoipa::{OpenApi, ToSchema};
use ventus_core::Source;
use ventus_processor::{ProcessorHandle, SourceSummary};

use crate::error::{ErrorBody, processor_unavailable};

/// Threshold of the hourly networks.
const HOURLY: Duration = Duration::minutes(120);

#[derive(OpenApi)]
#[openapi(paths(healthz))]
pub(crate) struct Docs;

pub(crate) fn router(processor: ProcessorHandle) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .with_state(processor)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    /// The data is fresh.
    Ok,
    /// The latest observation is older than 15 minutes, which is a lot for `msc-swob` and `shmu`;
    /// the others send data less often: 45 for `dwd-synop`, `metar`, `imgw`, `hungaromet` and
    /// `meteohub`, 120 for the hourly ones (`smhi`, `meteoromania`, `dhmz`, `ipma`, `lvgmc`,
    /// `lhmt`, `chmi`, `wis2`), 30 for the rest.
    Stale,
    /// There are no observations yet (right after startup).
    NoData,
}

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct Health {
    pub status: HealthStatus,
    /// Number of stations with observations.
    pub stations: usize,
    /// When the processor last received data from the collector; `null`: nothing received since
    /// startup (values restored from the database do not count).
    pub last_batch_at: Option<DateTime<Utc>>,
    /// The latest observation time among all stations.
    pub newest_observed_at: Option<DateTime<Utc>>,
    /// Data missed during downtime is still being caught up: current values are fresh, while rule
    /// events, `alerts/...` and `/v1/history` lag behind (for at least one source). Does not affect
    /// `status`.
    pub catching_up: bool,
    /// Data sources one by one. The overall `status` is `ok` while at least one of them has fresh
    /// data (hourly networks count only if there are no other sources), so a silent source is
    /// visible only here.
    pub sources: Vec<SourceHealth>,
}

/// State of one data source.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct SourceHealth {
    /// The source, as in the `source` of measurements.
    #[schema(example = "msc-swob")]
    pub source: String,
    pub status: HealthStatus,
    /// Number of stations with observations.
    pub stations: usize,
    pub newest_observed_at: Option<DateTime<Utc>>,
    pub catching_up: bool,
}

impl SourceHealth {
    fn new(summary: SourceSummary, now: DateTime<Utc>) -> Self {
        Self {
            source: summary.source.as_str().to_owned(),
            status: freshness(summary, now),
            stations: summary.stations,
            newest_observed_at: summary.newest_observed_at,
            catching_up: summary.catching_up,
        }
    }
}

fn freshness(summary: SourceSummary, now: DateTime<Utc>) -> HealthStatus {
    match summary.newest_observed_at {
        None => HealthStatus::NoData,
        Some(t) if now - t > summary.source.stale_after() => HealthStatus::Stale,
        Some(_) => HealthStatus::Ok,
    }
}

/// A source that has something new only once an hour.
fn is_hourly(source: Source) -> bool {
    source.stale_after() >= HOURLY
}

/// The state of the service is the best of the states of its sources. Hourly ones decide only if
/// there are no others: their data is fresh for two hours, and they would hide that collecting has
/// stopped.
fn overall(sources: &[SourceHealth]) -> HealthStatus {
    let hourly = |s: &SourceHealth| s.source.parse().is_ok_and(is_hourly);
    let only_hourly = sources.iter().all(hourly);
    let counted = || sources.iter().filter(|s| only_hourly || !hourly(s));
    let any = |status| counted().any(|s| s.status == status);
    if any(HealthStatus::Ok) {
        HealthStatus::Ok
    } else if any(HealthStatus::Stale) {
        HealthStatus::Stale
    } else {
        HealthStatus::NoData
    }
}

/// Body of the 503 of `/healthz` (for OpenAPI only): [`Health`] if there is no data or it is stale,
/// or [`ErrorBody`] if the processor is overloaded or unavailable.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(untagged)]
pub enum HealthUnavailable {
    Health(Health),
    Error(ErrorBody),
}

/// Whether the service is alive and its data fresh.
#[utoipa::path(
    get,
    path = "/healthz",
    responses(
        (status = 200, description = "The data is fresh", body = Health),
        (status = 503, description = "There is no data or it is stale (the body is `Health`), or the processor \
                                       is overloaded or unavailable (the body is `ErrorBody`)", body = HealthUnavailable),
    )
)]
async fn healthz(State(processor): State<ProcessorHandle>) -> Result<Response, Response> {
    let summary = processor.summary().await.map_err(processor_unavailable)?;
    let now = Utc::now();
    let sources: Vec<_> = summary
        .sources
        .into_iter()
        .map(|s| SourceHealth::new(s, now))
        .collect();
    let status = overall(&sources);
    let code = if status == HealthStatus::Ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = Health {
        status,
        stations: summary.stations,
        last_batch_at: summary.last_applied_at,
        newest_observed_at: summary.newest_observed_at,
        catching_up: summary.catching_up,
        sources,
    };
    Ok((code, Json(body)).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_is_as_fresh_as_its_best_source() {
        let now = Utc::now();
        let status = |sources: &[(Source, Option<i64>)]| {
            let sources: Vec<_> = sources
                .iter()
                .map(|&(source, age)| SourceSummary {
                    source,
                    stations: 1,
                    newest_observed_at: age.map(|minutes| now - Duration::minutes(minutes)),
                    catching_up: false,
                })
                .map(|summary| SourceHealth::new(summary, now))
                .collect();
            overall(&sources)
        };
        assert_eq!(status(&[(Source::MscSwob, Some(20))]), HealthStatus::Stale);
        // The usual delay of a ten-minute network.
        assert_eq!(status(&[(Source::ESoh, Some(20))]), HealthStatus::Ok);
        assert_eq!(status(&[(Source::ESoh, Some(31))]), HealthStatus::Stale);
        assert_eq!(
            status(&[(Source::MscSwob, None), (Source::Shmu, Some(1))]),
            HealthStatus::Ok
        );
        assert_eq!(
            status(&[(Source::MscSwob, None), (Source::Shmu, Some(60))]),
            HealthStatus::Stale
        );
        assert_eq!(status(&[(Source::MscSwob, None)]), HealthStatus::NoData);
        assert_eq!(status(&[]), HealthStatus::NoData);
        // An hourly network: by the time the next hour is published, the previous one is over an
        // hour and a half old.
        assert_eq!(status(&[(Source::Ipma, Some(100))]), HealthStatus::Ok);
        assert_eq!(status(&[(Source::Ipma, Some(121))]), HealthStatus::Stale);
        // But next to frequent sources it does not hide that collecting has stopped.
        assert_eq!(
            status(&[(Source::MscSwob, Some(50)), (Source::Ipma, Some(50))]),
            HealthStatus::Stale
        );
    }
}
