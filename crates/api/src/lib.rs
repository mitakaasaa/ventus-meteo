//! REST API (axum) and its OpenAPI description (utoipa).
//!
//! Current values come from the processor's hot state through [`ProcessorHandle`], the state of
//! stations from the monitor through [`MonitorHandle`], history, rules and their events from the
//! database through [`Storage`]. Each module has a router and a state of its own: it sees only what
//! it needs. Who is making the request is decided by `auth`, and how often one may ask by `limits`.

mod auth;
mod error;
mod health;
mod limits;
mod measurements;
mod request;
mod rules;
mod stations;

use std::future::{Future, IntoFuture};
use std::net::SocketAddr;
use std::sync::LazyLock;

use axum::Router;
use axum::http::{HeaderValue, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tokio::net::TcpListener;
use utoipa::OpenApi;
use utoipa::openapi::security::SecurityRequirement;
use utoipa::openapi::{Content, Header, Ref, Response as ResponseDoc, ResponseBuilder};
use ventus_monitor::MonitorHandle;
use ventus_processor::{ProcessorHandle, RuleReloader};
use ventus_storage::Storage;

pub use auth::ApiKey;
pub use error::ErrorBody;
pub use health::{Health, HealthStatus, HealthUnavailable};
pub use limits::{Limits, Questions, RateLimiter, rate_limiter, run as run_rate_limiter};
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
                       text to show next to it and on what terms is in `attribution` of `/v1/sources`. \
                       The number of requests a minute is limited: per address without a key, and higher, \
                       per user, with one. Above it the answer is 429, and `Retry-After` says how many \
                       seconds to wait."
))]
struct ApiDoc;

/// The overall description and the paths of all modules.
fn openapi_document() -> utoipa::openapi::OpenApi {
    let mut document = ApiDoc::openapi();
    document.merge(measurements::Docs::openapi());
    document.merge(auth::Docs::openapi());
    document.merge(rules::openapi());
    document.merge(stations::Docs::openapi());
    describe_limits(&mut document);
    document.merge(health::Docs::openapi());
    document
}

/// What [`limits::check`] adds to every endpoint: the 429, a 401 for a wrong key, and a key as an
/// option where none is needed.
fn describe_limits(document: &mut utoipa::openapi::OpenApi) {
    let body = || Content::new(Some(Ref::from_schema_name("ErrorBody")));
    let too_many: ResponseDoc = ResponseBuilder::new()
        .description("Too many requests: try again after `Retry-After` seconds")
        .header("Retry-After", Header::default())
        .content("application/json", body())
        .build();
    let wrong_key: ResponseDoc = ResponseBuilder::new()
        .description("The key is invalid, expired or revoked")
        .content("application/json", body())
        .build();
    let operations = document.paths.paths.values_mut().flat_map(|item| {
        [
            &mut item.get,
            &mut item.post,
            &mut item.patch,
            &mut item.delete,
        ]
        .into_iter()
        .flatten()
    });
    for operation in operations {
        let responses = &mut operation.responses.responses;
        responses.insert("429".into(), too_many.clone().into());
        responses
            .entry("401".into())
            .or_insert_with(|| wrong_key.clone().into());
        operation.security.get_or_insert_with(|| {
            vec![
                SecurityRequirement::default(),
                SecurityRequirement::new(auth::SCHEME, Vec::<String>::new()),
            ]
        });
    }
}

/// `storage` is `None` if the service runs without a database: history, rules and events are
/// unavailable (503). `limiter` needs a running [`run_rate_limiter`], unless its limits are off.
pub fn router(
    processor: ProcessorHandle,
    monitor: MonitorHandle,
    storage: Option<Storage>,
    reloader: RuleReloader,
    limiter: RateLimiter,
) -> Router {
    let gate = limits::Gate {
        limiter,
        storage: storage.clone(),
    };
    let limited = Router::new()
        .merge(measurements::router(processor.clone(), storage.clone()))
        .merge(auth::router(storage.clone()))
        .merge(stations::router(monitor, storage.clone()))
        .merge(rules::router(storage, reloader))
        .route_layer(from_fn_with_state(gate, limits::check));
    Router::new()
        .merge(limited)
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
    limits: Limits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let (limiter, questions) = rate_limiter(limits);
    let app = router(processor, monitor, storage, reloader, limiter)
        .into_make_service_with_connect_info::<SocketAddr>();
    let server = axum::serve(listener, app).with_graceful_shutdown(shutdown);
    tokio::select! {
        result = server.into_future() => result,
        () = run_rate_limiter(questions) => Err(std::io::Error::other("rate limiter stopped")),
    }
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
