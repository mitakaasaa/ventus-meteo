//! REST API (axum) and its OpenAPI description (utoipa).
//!
//! Current values come from the processor's hot state through [`ProcessorHandle`], the state of
//! stations from the monitor through [`MonitorHandle`], history, rules and their events from the
//! database through [`Storage`]. Each module has a router and a state of its own: it sees only what
//! it needs. Who is making the request is decided by `auth`.

mod auth;
mod error;
mod health;
mod measurements;
mod request;
mod rules;
mod stations;

use std::future::Future;
use std::sync::LazyLock;

use axum::Router;
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tokio::net::TcpListener;
use utoipa::OpenApi;
use ventus_monitor::MonitorHandle;
use ventus_processor::{ProcessorHandle, RuleReloader};
use ventus_storage::Storage;

pub use auth::ApiKey;
pub use error::ErrorBody;
pub use health::{Health, HealthStatus, HealthUnavailable};
pub use measurements::{
    AggregatePoint, CurrentList, CurrentObservation, HISTORY_MAX_POINTS, History,
    HistoryResolution, HistoryResponse, RawPoint,
};
pub use rules::{
    CreateRule, EVENTS_MAX_LIMIT, EventItem, EventList, EventReason, EventTransition,
    MAX_RULES_PER_USER, RuleAggregate, RuleDefinition, RuleDirection, RuleItem, RuleList,
    ThresholdDefinition, UpdateRule, WindowDefinition,
};

pub use stations::{
    Attribution, CurrentFault, CurrentOutage, DelayStats, FaultItem, FaultKind, FaultList,
    HealthResolution, MetricState, OUTAGES_MAX, OutageCause, OutageItem, OutageList, OutageOutcome,
    STATIONS_MAX_LIMIT, SourceItem, SourceList, SourceStatus, StationCounts, StationDetails,
    StationHealthHistory, StationHealthPoint, StationList, StationStatus, StationSummary,
};

#[derive(OpenApi)]
#[openapi(info(
    title = "ventus-meteo",
    description = "Current and historical measurements of weather stations. All values are in SI, \
                       time is in UTC. The data belongs to the weather services, and almost all licences \
                       require naming the source: whose measurement it is, is in the `source` field, and which \
                       text to show next to it and on what terms is in `attribution` of `/v1/sources`."
))]
struct ApiDoc;

/// The overall description and the paths of all modules.
fn openapi_document() -> utoipa::openapi::OpenApi {
    let mut document = ApiDoc::openapi();
    document.merge(measurements::Docs::openapi());
    document.merge(auth::Docs::openapi());
    document.merge(rules::openapi());
    document.merge(stations::Docs::openapi());
    document.merge(health::Docs::openapi());
    document
}

/// `storage` is `None` if the service runs without a database: history, rules and events are
/// unavailable (503).
pub fn router(
    processor: ProcessorHandle,
    monitor: MonitorHandle,
    storage: Option<Storage>,
    reloader: RuleReloader,
) -> Router {
    Router::new()
        .merge(measurements::router(processor.clone(), storage.clone()))
        .merge(auth::router(storage.clone()))
        .merge(stations::router(monitor, storage.clone()))
        .merge(rules::router(storage, reloader))
        .merge(health::router(processor))
        .route("/openapi.json", get(openapi))
        .fallback(error::not_found)
        // Applies to the routes already added, so it comes last. Layers of the subrouters do not
        // cover this 405: routes with layers (`rules`) set theirs before the layer.
        .method_not_allowed_fallback(error::method_not_allowed)
}

/// Serves the API on `listener` until `shutdown` completes; requests in progress are finished.
pub async fn serve(
    listener: TcpListener,
    processor: ProcessorHandle,
    monitor: MonitorHandle,
    storage: Option<Storage>,
    reloader: RuleReloader,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router(processor, monitor, storage, reloader))
        .with_graceful_shutdown(shutdown)
        .await
}

/// The document does not change during the life of the process: it is built and serialized once.
static OPENAPI_JSON: LazyLock<String> = LazyLock::new(|| {
    openapi_document().to_json().unwrap_or_else(|e| {
        tracing::error!(error = %e, "cannot serialize openapi document");
        String::from("{}")
    })
});

async fn openapi() -> Response {
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        OPENAPI_JSON.as_str(),
    )
        .into_response()
}
