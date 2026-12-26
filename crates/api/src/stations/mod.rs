//! Station overview: delay, rate, outages, sensor faults. The state "now" comes from the monitor's
//! memory ([`MonitorHandle`]), the past from the database.

mod model;

use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use serde::Deserialize;
use utoipa::OpenApi;
use ventus_core::{Source, StationId};
use ventus_monitor::{MonitorHandle, StationFilter, StationHealth};
use ventus_storage::Storage;

use crate::error::{
    ErrorBody, bad_request, db_error, monitor_unavailable, no_database, station_not_found,
};
use crate::request;

pub use model::{
    Attribution, CurrentFault, CurrentOutage, DelayStats, FaultItem, FaultKind, FaultList,
    HealthResolution, MetricState, OutageCause, OutageItem, OutageList, OutageOutcome, SourceItem,
    SourceList, SourceStatus, StationCounts, StationDetails, StationHealthHistory,
    StationHealthPoint, StationList, StationStatus, StationSummary,
};

const STATIONS_DEFAULT_LIMIT: u32 = 100;
pub const STATIONS_MAX_LIMIT: u32 = 1_000;
/// How many outages or faults are returned at once; if there are more, `truncated: true`.
pub const OUTAGES_MAX: usize = 1_000;
const OUTAGES_DEFAULT_SPAN: TimeDelta = TimeDelta::days(30);
const OUTAGES_MAX_SPAN: TimeDelta = TimeDelta::days(3660);

#[derive(OpenApi)]
#[openapi(paths(list, details, health, outages, faults, sources))]
pub(crate) struct Docs;

#[derive(Clone)]
struct Stations {
    monitor: MonitorHandle,
    /// `None`: the service runs without a database, only the overview of "now" is available.
    storage: Option<Storage>,
}

pub(crate) fn router(monitor: MonitorHandle, storage: Option<Storage>) -> Router {
    Router::new()
        .route("/v1/stations", get(list))
        .route("/v1/stations/{station}", get(details))
        .route("/v1/stations/{station}/health", get(health))
        .route("/v1/stations/{station}/outages", get(outages))
        .route("/v1/stations/{station}/faults", get(faults))
        .route("/v1/sources", get(sources))
        .with_state(Stations { monitor, storage })
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    source: Option<String>,
    status: Option<StationStatus>,
    after: Option<String>,
    limit: Option<u32>,
}

/// Station overview: description, delay, rate and ongoing outages, in pages, by ascending station
/// id (compared bytewise: `msc-10` before `msc-9`).
///
/// The reading loop is `after = next_after` while `has_more`. The state changes while you read too:
/// with a `status` filter, a station that changed its state between pages may appear on none of
/// them. All stations of the source directories are here, including those that have sent no data
/// yet (`unknown`).
#[utoipa::path(
    get,
    path = "/v1/stations",
    params(
        ("source" = Option<String>, Query, description = "Only stations of the source, for example `msc-swob`"),
        ("status" = Option<StationStatus>, Query, description = "Only stations in this state"),
        ("after" = Option<String>, Query,
            description = "Cursor: stations with an id greater than this, the `next_after` of the previous page"),
        ("limit" = Option<u32>, Query, description = "Page size: 1–1000, 100 by default"),
    ),
    responses(
        (status = 200, description = "A page of stations", body = StationList),
        (status = 400, description = "Invalid parameters", body = ErrorBody),
        (status = 503, description = "The station monitor is overloaded or unavailable", body = ErrorBody),
    )
)]
async fn list(
    State(app): State<Stations>,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Json<StationList>, Response> {
    let q = request::query(query)?;
    let limit = q.limit.unwrap_or(STATIONS_DEFAULT_LIMIT);
    if !(1..=STATIONS_MAX_LIMIT).contains(&limit) {
        return Err(bad_request(format!(
            "`limit` must be in 1..={STATIONS_MAX_LIMIT}"
        )));
    }
    if q.after.as_deref() == Some("") {
        return Err(bad_request("`after` is empty"));
    }
    let source = q
        .source
        .map(|s| s.parse::<Source>())
        .transpose()
        .map_err(|e| bad_request(e.to_string()))?;
    let filter = StationFilter {
        source,
        status: q.status.map(Into::into),
    };
    let after = q.after.clone().map(StationId::from);
    let page = app
        .monitor
        .page(filter, after, limit as usize)
        .await
        .map_err(monitor_unavailable)?;
    // An empty page does not move the cursor.
    let next_after = page.data.last().map(|s| s.info.id.to_string()).or(q.after);
    Ok(Json(StationList {
        data: page.data.into_iter().map(StationSummary::from).collect(),
        next_after,
        has_more: page.has_more,
    }))
}

/// A station from the monitor's memory, or a ready response that tells why there is none.
async fn find(
    app: &Stations,
    station: Result<Path<String>, PathRejection>,
) -> Result<StationHealth, Response> {
    let id = request::station_id(station)?;
    let found = app
        .monitor
        .station(id.clone())
        .await
        .map_err(monitor_unavailable)?;
    found.ok_or_else(|| station_not_found(&id))
}

/// One station: description, current state, metrics, delay and completeness over a day and a week.
#[utoipa::path(
    get,
    path = "/v1/stations/{station}",
    params(("station" = String, Path, description = "Station identifier, for example `msc-1096453`")),
    responses(
        (status = 200, description = "The station", body = StationDetails),
        (status = 400, description = "Invalid station identifier", body = ErrorBody),
        (status = 404, description = "The station is unknown or its source is not being polled now", body = ErrorBody),
        (status = 503, description = "The database or the station monitor is unavailable", body = ErrorBody),
    )
)]
async fn details(
    State(app): State<Stations>,
    station: Result<Path<String>, PathRejection>,
) -> Result<Json<StationDetails>, Response> {
    let station = find(&app, station).await?;
    let storage = app.storage.as_ref().ok_or_else(no_database)?;
    let now = Utc::now();
    let id = &station.info.id;
    let end = complete_until(station.info.source, now);
    let (day, week) = (TimeDelta::days(1), TimeDelta::days(7));
    let (saved, [day_samples, week_samples]) = tokio::try_join!(
        storage.station_delays(id, now - day),
        storage.station_samples(id, [end - day, end - week], end),
    )
    .map_err(db_error)?;
    // The current hour is not in the database yet.
    let mut delays = station.delays;
    delays.merge(&saved);
    let interval = station.interval.filter(|_| station.steady);
    let completeness = [
        completeness(day_samples, day, interval),
        completeness(week_samples, week, interval),
    ];
    Ok(Json(StationDetails::new(station, &delays, completeness)))
}

/// End of the last hour whose data should have arrived by now.
fn complete_until(source: Source, now: DateTime<Utc>) -> DateTime<Utc> {
    let at = now - source.max_delay();
    // An error is possible only for dates outside the nanosecond range.
    at.duration_trunc(TimeDelta::hours(1)).unwrap_or(at)
}

/// Share of what was received in what was expected, to a thousandth. Special reports do not take it
/// above one.
fn completeness(samples: i64, span: TimeDelta, interval: Option<TimeDelta>) -> Option<f64> {
    let interval = interval.filter(|i| *i > TimeDelta::zero())?;
    let expected = span.num_seconds() as f64 / interval.num_seconds() as f64;
    Some((samples as f64 / expected * 1000.0).round().min(1000.0) / 1000.0)
}

/// Period of the request, not longer than `max_span`.
fn limited_period(
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    default_span: TimeDelta,
    max_span: TimeDelta,
) -> Result<(DateTime<Utc>, DateTime<Utc>), Response> {
    let (from, to) = request::period(from, to, default_span)?;
    if to - from > max_span {
        return Err(bad_request(format!(
            "period too long: max {} days",
            max_span.num_days()
        )));
    }
    Ok((from, to))
}

#[derive(Debug, Deserialize)]
struct HealthQuery {
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    #[serde(default)]
    resolution: HealthResolution,
}

/// How the station worked before: how many measurements came for each hour or day, and with what
/// delay.
#[utoipa::path(
    get,
    path = "/v1/stations/{station}/health",
    params(
        ("station" = String, Path, description = "Station identifier, for example `msc-1096453`"),
        ("from" = Option<DateTime<Utc>>, Query,
            description = "Start of the period, RFC 3339 (inclusive). By default `to` minus 7 days (1h) or 90 days (1d)."),
        ("to" = Option<DateTime<Utc>>, Query,
            description = "End of the period, RFC 3339 (exclusive). Now by default."),
        ("resolution" = Option<HealthResolution>, Query,
            description = "`1h` (default; hourly delays are kept for 90 days) or `1d`. The period \
                           includes the intervals that start in `[from, to)`. Maximum period: \
                           90 days (1h), 3660 days (1d)."),
    ),
    responses(
        (status = 200, description = "Intervals by ascending time", body = StationHealthHistory),
        (status = 400, description = "Invalid parameters or too long a period", body = ErrorBody),
        (status = 404, description = "The station is unknown or its source is not being polled now", body = ErrorBody),
        (status = 503, description = "The database or the station monitor is unavailable", body = ErrorBody),
    )
)]
async fn health(
    State(app): State<Stations>,
    station: Result<Path<String>, PathRejection>,
    query: Result<Query<HealthQuery>, QueryRejection>,
) -> Result<Json<StationHealthHistory>, Response> {
    let q = request::query(query)?;
    let resolution = q.resolution;
    let (from, to) = limited_period(
        q.from,
        q.to,
        resolution.default_span(),
        resolution.max_span(),
    )?;
    let station = find(&app, station).await?.info;
    let storage = app.storage.as_ref().ok_or_else(no_database)?;
    let points = storage
        .station_health(&station.id, resolution.stored(), from, to)
        .await
        .map_err(db_error)?;
    Ok(Json(StationHealthHistory {
        station: station.id.to_string(),
        resolution,
        from,
        to,
        data: points.into_iter().map(StationHealthPoint::from).collect(),
    }))
}

#[derive(Debug, Deserialize)]
struct PeriodQuery {
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
}

/// Outages of a station: its own, those of its source and of the service itself (`cause`), newest
/// first.
///
/// Outages are kept forever, recording lags by up to a minute. The failure of a single sensor is
/// not an outage: it is in `/v1/stations/{station}/faults`. An airport closed for the night is an
/// outage too: the service does not know the schedules of stations.
#[utoipa::path(
    get,
    path = "/v1/stations/{station}/outages",
    params(
        ("station" = String, Path, description = "Station identifier, for example `msc-1096453`"),
        ("from" = Option<DateTime<Utc>>, Query,
            description = "Start of the period, RFC 3339. By default `to` minus 30 days."),
        ("to" = Option<DateTime<Utc>>, Query,
            description = "End of the period, RFC 3339 (exclusive). Now by default. \
                           The maximum period is 3660 days."),
    ),
    responses(
        (status = 200, description = "Outages", body = OutageList),
        (status = 400, description = "Invalid parameters or too long a period", body = ErrorBody),
        (status = 404, description = "The station is unknown or its source is not being polled now", body = ErrorBody),
        (status = 503, description = "The database or the station monitor is unavailable", body = ErrorBody),
    )
)]
async fn outages(
    State(app): State<Stations>,
    station: Result<Path<String>, PathRejection>,
    query: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Json<OutageList>, Response> {
    let q = request::query(query)?;
    let (from, to) = limited_period(q.from, q.to, OUTAGES_DEFAULT_SPAN, OUTAGES_MAX_SPAN)?;
    let station = find(&app, station).await?.info;
    let storage = app.storage.as_ref().ok_or_else(no_database)?;
    // +1: the extra row tells that there are more outages than the limit.
    let limit = OUTAGES_MAX as i64 + 1;
    let mut found = storage
        .station_outages(&station.id, station.source, from, to, limit)
        .await
        .map_err(db_error)?;
    let truncated = request::truncate(&mut found, OUTAGES_MAX);
    Ok(Json(OutageList {
        station: station.id.to_string(),
        from,
        to,
        truncated,
        data: found.into_iter().map(OutageItem::from).collect(),
    }))
}

/// Sensor faults of a station: a metric has disappeared or its values cannot be trusted (`kind`),
/// newest first.
///
/// They are kept forever, recording lags by up to a minute. A fault that began and ended while the
/// service was not running may be missing here. The service does not notice an error with plausible
/// values (a sensor that reads a few degrees too high).
#[utoipa::path(
    get,
    path = "/v1/stations/{station}/faults",
    params(
        ("station" = String, Path, description = "Station identifier, for example `msc-1096453`"),
        ("from" = Option<DateTime<Utc>>, Query,
            description = "Start of the period, RFC 3339. By default `to` minus 30 days."),
        ("to" = Option<DateTime<Utc>>, Query,
            description = "End of the period, RFC 3339 (exclusive). Now by default. \
                           The maximum period is 3660 days."),
    ),
    responses(
        (status = 200, description = "Faults", body = FaultList),
        (status = 400, description = "Invalid parameters or too long a period", body = ErrorBody),
        (status = 404, description = "The station is unknown or its source is not being polled now", body = ErrorBody),
        (status = 503, description = "The database or the station monitor is unavailable", body = ErrorBody),
    )
)]
async fn faults(
    State(app): State<Stations>,
    station: Result<Path<String>, PathRejection>,
    query: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Json<FaultList>, Response> {
    let q = request::query(query)?;
    let (from, to) = limited_period(q.from, q.to, OUTAGES_DEFAULT_SPAN, OUTAGES_MAX_SPAN)?;
    let station = find(&app, station).await?.info;
    let storage = app.storage.as_ref().ok_or_else(no_database)?;
    // +1: the extra row tells that there are more faults than the limit.
    let limit = OUTAGES_MAX as i64 + 1;
    let mut found = storage
        .station_faults(&station.id, from, to, limit)
        .await
        .map_err(db_error)?;
    let truncated = request::truncate(&mut found, OUTAGES_MAX);
    Ok(Json(FaultList {
        station: station.id.to_string(),
        from,
        to,
        truncated,
        data: found.into_iter().map(FaultItem::from).collect(),
    }))
}

/// Data sources: how many stations are in which state, delay and outage.
///
/// A source is considered down if not even one in twenty of its stations has fresh data; `/healthz`
/// judges by the freshest one.
///
/// `attribution` is here too: whose data it is, on what terms, and which text to show next to it.
#[utoipa::path(
    get,
    path = "/v1/sources",
    responses(
        (status = 200, description = "Sources", body = SourceList),
        (status = 503, description = "The station monitor is overloaded or unavailable", body = ErrorBody),
    )
)]
async fn sources(State(app): State<Stations>) -> Result<Json<SourceList>, Response> {
    let found = app.monitor.sources().await.map_err(monitor_unavailable)?;
    Ok(Json(SourceList {
        data: found.into_iter().map(SourceItem::from).collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completeness_is_a_share_of_expected_measurements() {
        let day = TimeDelta::days(1);
        let ten_minutes = Some(TimeDelta::minutes(10));
        assert_eq!(completeness(144, day, ten_minutes), Some(1.0));
        assert_eq!(completeness(36, day, ten_minutes), Some(0.25));
        // Special reports.
        assert_eq!(completeness(150, day, ten_minutes), Some(1.0));
        assert_eq!(completeness(144, day, None), None);
    }

    #[test]
    fn completeness_ends_with_an_hour_that_had_time_to_arrive() {
        let at = |s: &str| s.parse::<DateTime<Utc>>().expect("valid time");
        let now = at("2026-12-24T14:15:00Z");
        assert_eq!(
            complete_until(Source::MscSwob, now),
            at("2026-12-24T14:00:00Z")
        );
        // Czech data comes up to 100 minutes later.
        assert_eq!(
            complete_until(Source::Chmi, now),
            at("2026-12-24T12:00:00Z")
        );
    }
}
