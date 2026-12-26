//! Steps that handlers of several modules share. The error is a ready response, so a handler passes
//! it on with `?`.
//!
//! These are functions and not extractors: the handler decides when a check happens, and so which
//! error the client sees if a request has several.

use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query};
use axum::response::Response;
use chrono::{DateTime, TimeDelta, Utc};
use ventus_core::StationId;
use ventus_storage::Storage;

use crate::error::{bad_request, db_error, station_not_found};

/// Query parameters; an error has the common body and not the text of axum.
pub(crate) fn query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, Response> {
    let Query(query) = query.map_err(|e| bad_request(e.body_text()))?;
    Ok(query)
}

/// The station from the path. Whether it exists is not checked.
pub(crate) fn station_id(path: Result<Path<String>, PathRejection>) -> Result<StationId, Response> {
    let Path(id) = path.map_err(|e| bad_request(e.body_text()))?;
    Ok(StationId::from(id))
}

/// Period of the request: `to` defaults to now, `from` to `default_span` before `to`.
pub(crate) fn period(
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    default_span: TimeDelta,
) -> Result<(DateTime<Utc>, DateTime<Utc>), Response> {
    let to = to.unwrap_or_else(Utc::now);
    let from = from
        .or_else(|| to.checked_sub_signed(default_span))
        .ok_or_else(|| bad_request("`to` is too far in the past"))?;
    if from >= to {
        return Err(bad_request("`from` must be before `to`"));
    }
    Ok((from, to))
}

/// For an empty result: tells "no such station" (404) from "the station has no data".
pub(crate) async fn check_station_exists(
    storage: &Storage,
    id: &StationId,
) -> Result<(), Response> {
    if storage.station_exists(id).await.map_err(db_error)? {
        Ok(())
    } else {
        Err(station_not_found(id))
    }
}

/// Trims rows to the limit; `true`: there were more. For this the database is asked for one row
/// more than the limit.
pub(crate) fn truncate<T>(rows: &mut Vec<T>, limit: usize) -> bool {
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    truncated
}
