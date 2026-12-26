//! Error responses, of the same shape for all endpoints.

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use utoipa::ToSchema;
use ventus_core::StationId;
use ventus_monitor::QueryError as MonitorError;
use ventus_processor::QueryError as ProcessorError;
use ventus_storage::StorageError;

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct ErrorBody {
    pub error: String,
}

pub(crate) fn error(status: StatusCode, message: String) -> Response {
    (status, Json(ErrorBody { error: message })).into_response()
}

pub(crate) fn bad_request(message: impl Into<String>) -> Response {
    error(StatusCode::BAD_REQUEST, message.into())
}

pub(crate) fn station_not_found(id: &StationId) -> Response {
    error(StatusCode::NOT_FOUND, format!("station {id} not found"))
}

/// No such path: the body is the same as in other errors, not an empty one (the axum default).
pub(crate) async fn not_found() -> Response {
    error(StatusCode::NOT_FOUND, "no such endpoint".into())
}

/// The path exists but has no such method. axum adds the `Allow` header itself.
pub(crate) async fn method_not_allowed() -> Response {
    error(
        StatusCode::METHOD_NOT_ALLOWED,
        "method is not allowed for this endpoint".into(),
    )
}

/// The processor is overloaded or unavailable.
pub(crate) fn processor_unavailable(e: ProcessorError) -> Response {
    if e == ProcessorError::Busy {
        return retry_soon(e.to_string());
    }
    error(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
}

/// The station monitor is overloaded or unavailable.
pub(crate) fn monitor_unavailable(e: MonitorError) -> Response {
    if e == MonitorError::Busy {
        return retry_soon(e.to_string());
    }
    error(StatusCode::SERVICE_UNAVAILABLE, e.to_string())
}

fn retry_soon(message: String) -> Response {
    let mut response = error(StatusCode::SERVICE_UNAVAILABLE, message);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

/// The service runs without a database (this happens only in tests and when debugging).
pub(crate) fn no_database() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "not available: service runs without a database".into(),
    )
}

/// The database query failed. The details are in the log, not in the response.
pub(crate) fn db_error(e: StorageError) -> Response {
    if e.is_lock_timeout() {
        tracing::warn!(error = %e, "row is locked by another transaction");
        return retry_soon("the resource is being changed, try again".into());
    }
    // The database is fine, the client is wrong: the year -9000, a zero byte in a station id.
    if e.is_invalid_value() {
        tracing::debug!(error = %e, "invalid value in a request");
        return bad_request("a parameter has a value that cannot be stored or compared");
    }
    tracing::error!(error = %e, "database query failed");
    database_unavailable()
}

pub(crate) fn database_unavailable() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "database is unavailable".into(),
    )
}
