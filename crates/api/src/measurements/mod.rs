//! Station measurements: current values from the processor's hot state, history from the database.

mod model;

use std::collections::{BTreeSet, HashSet};

use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;
use utoipa::OpenApi;
use ventus_core::StationId;
use ventus_processor::{MAX_STATIONS_PER_QUERY, ProcessorHandle};
use ventus_storage::{Resolution, Storage};

use crate::error::{
    ErrorBody, bad_request, db_error, no_database, processor_unavailable, station_not_found,
};
use crate::request;

pub use model::{
    AggregatePoint, CurrentList, CurrentObservation, History, HistoryResolution, HistoryResponse,
    RawPoint,
};

/// The default page of `/v1/current`; the maximum is [`MAX_STATIONS_PER_QUERY`].
const CURRENT_DEFAULT_LIMIT: u32 = 100;

/// How many history points are returned at once; if there are more, `truncated: true`. A week of
/// one-minute data (10,080) fits as a whole.
pub const HISTORY_MAX_POINTS: usize = 11_000;

#[derive(OpenApi)]
#[openapi(paths(current_one, current_many, history))]
pub(crate) struct Docs;

#[derive(Clone)]
struct Measurements {
    processor: ProcessorHandle,
    /// `None`: the service runs without a database, history is unavailable (503).
    storage: Option<Storage>,
}

pub(crate) fn router(processor: ProcessorHandle, storage: Option<Storage>) -> Router {
    Router::new()
        .route("/v1/current", get(current_many))
        .route("/v1/current/{station}", get(current_one))
        .route("/v1/history/{station}", get(history))
        .with_state(Measurements { processor, storage })
}

/// Current observation of one station.
#[utoipa::path(
    get,
    path = "/v1/current/{station}",
    params(("station" = String, Path, description = "Station identifier, for example `msc-1096453`")),
    responses(
        (status = 200, description = "The latest observation of the station", body = CurrentObservation),
        (status = 400, description = "Invalid station identifier", body = ErrorBody),
        (status = 404, description = "The station is unknown or has no observations yet", body = ErrorBody),
        (status = 503, description = "The processor is overloaded or unavailable", body = ErrorBody),
    )
)]
async fn current_one(
    State(app): State<Measurements>,
    station: Result<Path<String>, PathRejection>,
) -> Result<Json<CurrentObservation>, Response> {
    let id = request::station_id(station)?;
    let mut found = app
        .processor
        .current(vec![id.clone()])
        .await
        .map_err(processor_unavailable)?;
    let current = found.pop().ok_or_else(|| station_not_found(&id))?;
    Ok(Json(CurrentObservation::from(current)))
}

#[derive(Debug, Deserialize)]
struct CurrentQuery {
    stations: Option<String>,
    after: Option<String>,
    limit: Option<u32>,
}

/// Current observations: a page of the whole network by ascending station id, or a list of
/// stations.
///
/// Without `stations`, a page: up to `limit` stations after `after`. The loop for reading the
/// network is `after = next_after` while `has_more`. The whole network at once is in MQTT, retained
/// `weather/#`, but that is a different thing: the last value of each metric with its own
/// `observed_at` rather than a whole report (see `CurrentObservation`). Ids are ordered bytewise
/// (`msc-10` before `msc-9`). With `stations`, only these stations (at most 1000), `after` and
/// `limit` are not needed.
#[utoipa::path(
    get,
    path = "/v1/current",
    params(
        ("stations" = Option<String>, Query,
            description = "Comma-separated list of stations (at most 1000). Without the parameter, \
                           a page of the whole network"),
        ("after" = Option<String>, Query,
            description = "Page cursor: stations with an id greater than this (compared bytewise: \
                           `msc-10` before `msc-9`), the `next_after` of the previous page. Without \
                           the parameter, from the beginning"),
        ("limit" = Option<u32>, Query, description = "Page size: 1–1000, 100 by default"),
    ),
    responses(
        (status = 200, description = "A page of stations, or the stations found and a list of those not found", body = CurrentList),
        (status = 400, description = "An empty or too long list of stations, invalid `after` or `limit`, `after`/`limit` together with `stations`", body = ErrorBody),
        (status = 503, description = "The processor is overloaded or unavailable", body = ErrorBody),
    )
)]
async fn current_many(
    State(app): State<Measurements>,
    query: Result<Query<CurrentQuery>, QueryRejection>,
) -> Result<Json<CurrentList>, Response> {
    let q = request::query(query)?;
    if let Some(raw) = q.stations {
        if q.after.is_some() || q.limit.is_some() {
            return Err(bad_request(
                "`after` and `limit` page the whole network: omit them with `stations`",
            ));
        }
        let requested = parse_station_list(&raw)?;
        return current_list(&app.processor, requested).await;
    }
    let limit = q.limit.unwrap_or(CURRENT_DEFAULT_LIMIT);
    if !(1..=MAX_STATIONS_PER_QUERY as u32).contains(&limit) {
        return Err(bad_request(format!(
            "`limit` must be in 1..={MAX_STATIONS_PER_QUERY}; read the network page \
             by page with `after`"
        )));
    }
    if q.after.as_deref() == Some("") {
        return Err(bad_request("`after` is empty"));
    }
    current_page(&app.processor, q.after, limit).await
}

async fn current_list(
    processor: &ProcessorHandle,
    requested: Vec<StationId>,
) -> Result<Json<CurrentList>, Response> {
    let found = processor
        .current(requested.clone())
        .await
        .map_err(processor_unavailable)?;
    let found_ids: HashSet<&StationId> = found.iter().map(|c| &c.station.id).collect();
    let missing = requested
        .iter()
        .filter(|id| !found_ids.contains(id))
        .map(|id| id.to_string())
        .collect();
    Ok(Json(CurrentList {
        data: found.into_iter().map(CurrentObservation::from).collect(),
        missing,
        next_after: None,
        has_more: false,
    }))
}

async fn current_page(
    processor: &ProcessorHandle,
    after: Option<String>,
    limit: u32,
) -> Result<Json<CurrentList>, Response> {
    let cursor = after.clone().map(StationId::from);
    let page = processor
        .current_page(cursor, limit as usize)
        .await
        .map_err(processor_unavailable)?;
    // An empty page does not move the cursor.
    let next_after = page.data.last().map(|c| c.station.id.to_string()).or(after);
    Ok(Json(CurrentList {
        data: page
            .data
            .into_iter()
            .map(CurrentObservation::from)
            .collect(),
        missing: Vec::new(),
        next_after,
        has_more: page.has_more,
    }))
}

/// `a, b,,a` → `[a, b]`: spaces and empty elements are removed, repeats are collapsed.
fn parse_station_list(raw: &str) -> Result<Vec<StationId>, Response> {
    let ids: BTreeSet<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if ids.is_empty() {
        return Err(bad_request("stations list is empty"));
    }
    if ids.len() > MAX_STATIONS_PER_QUERY {
        return Err(bad_request(format!(
            "too many stations: {} > {MAX_STATIONS_PER_QUERY}; split the list or page the \
             network with `after` and `limit`",
            ids.len()
        )));
    }
    Ok(ids
        .into_iter()
        .map(|s| StationId::from(s.to_owned()))
        .collect())
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    #[serde(default)]
    resolution: HistoryResolution,
}

impl HistoryResolution {
    /// As in a request: `raw`, `1h`, `1d`.
    fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Hour => "1h",
            Self::Day => "1d",
        }
    }

    /// The default period if `from` is not given.
    fn default_span(self) -> Duration {
        match self {
            Self::Raw => Duration::hours(24),
            Self::Hour => Duration::days(7),
            Self::Day => Duration::days(90),
        }
    }

    /// Resolution of the aggregate in the database; `None`: raw data.
    fn aggregate(self) -> Option<Resolution> {
        match self {
            Self::Raw => None,
            Self::Hour => Some(Resolution::Hour),
            Self::Day => Some(Resolution::Day),
        }
    }

    /// The longest period allowed: limits the load that one request puts on the database.
    fn max_span(self) -> Duration {
        match self {
            Self::Raw => Duration::days(7),
            Self::Hour => Duration::days(90),
            Self::Day => Duration::days(3660),
        }
    }
}

/// History of a station: raw observations or hourly/daily aggregates.
#[utoipa::path(
    get,
    path = "/v1/history/{station}",
    params(
        ("station" = String, Path, description = "Station identifier, for example `msc-1096453`"),
        ("from" = Option<DateTime<Utc>>, Query,
            description = "Start of the period, RFC 3339 (inclusive). By default `to` minus 24 h (raw), 7 days (1h), 90 days (1d)."),
        ("to" = Option<DateTime<Utc>>, Query,
            description = "End of the period, RFC 3339 (exclusive). Now by default."),
        ("resolution" = Option<HistoryResolution>, Query,
            description = "`raw` (default; raw data is kept for 30 days), `1h` or `1d`. \
                           For aggregates the period includes the intervals that start in `[from, to)`. \
                           Maximum period: 7 days (raw), 90 days (1h), 3660 days (1d)."),
    ),
    responses(
        (status = 200, description = "Points by ascending time", body = HistoryResponse),
        (status = 400, description = "Invalid parameters or too long a period", body = ErrorBody),
        (status = 404, description = "The station is unknown", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
async fn history(
    State(app): State<Measurements>,
    station: Result<Path<String>, PathRejection>,
    query: Result<Query<HistoryQuery>, QueryRejection>,
) -> Result<Json<HistoryResponse>, Response> {
    let id = request::station_id(station)?;
    let q = request::query(query)?;
    let storage = app.storage.as_ref().ok_or_else(no_database)?;
    let resolution = q.resolution;
    let (from, to) = request::period(q.from, q.to, resolution.default_span())?;
    if to - from > resolution.max_span() {
        return Err(bad_request(format!(
            "period too long for resolution `{}`: max {} days",
            resolution.as_str(),
            resolution.max_span().num_days()
        )));
    }

    // +1: the extra row tells that there are more points than the limit.
    let limit = HISTORY_MAX_POINTS as i64 + 1;
    let body = match resolution.aggregate() {
        None => {
            let mut rows = storage
                .history_raw(&id, from, to, limit)
                .await
                .map_err(db_error)?;
            let truncated = request::truncate(&mut rows, HISTORY_MAX_POINTS);
            let points = rows.into_iter().map(RawPoint::from).collect();
            HistoryResponse::Raw(History::new(&id, resolution, from, to, points, truncated))
        }
        Some(aggregate) => {
            let mut rows = storage
                .history_aggregate(&id, aggregate, from, to, limit)
                .await
                .map_err(db_error)?;
            let truncated = request::truncate(&mut rows, HISTORY_MAX_POINTS);
            let points = rows.into_iter().map(AggregatePoint::from).collect();
            HistoryResponse::Aggregated(History::new(&id, resolution, from, to, points, truncated))
        }
    };
    if body.is_empty() {
        request::check_station_exists(storage, &id).await?;
    }
    Ok(Json(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The error text names the resolution in the same way as the request parameter.
    #[test]
    fn resolution_is_named_as_in_the_query() {
        for r in [
            HistoryResolution::Raw,
            HistoryResolution::Hour,
            HistoryResolution::Day,
        ] {
            assert_eq!(serde_json::to_value(r).ok(), Some(r.as_str().into()));
        }
    }
}
