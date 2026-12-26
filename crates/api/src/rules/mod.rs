//! User rules and rule events. Has nothing to do with station measurements (`measurements`): there
//! is no access to the hot state here.

mod crud;
mod events;
mod model;

use axum::Router;
use axum::extract::{DefaultBodyLimit, FromRef};
use axum::http::{HeaderValue, header};
use axum::middleware::map_response;
use axum::response::Response;
use axum::routing::get;
use utoipa::OpenApi;
use ventus_processor::RuleReloader;
use ventus_storage::Storage;

pub use crud::MAX_RULES_PER_USER;
pub use events::EVENTS_MAX_LIMIT;
pub use model::{
    CreateRule, EventItem, EventList, EventReason, EventTransition, RuleAggregate, RuleDefinition,
    RuleDirection, RuleItem, RuleList, ThresholdDefinition, UpdateRule, WindowDefinition,
};

/// The largest request body: a rule with a list of several thousand stations.
const MAX_BODY_BYTES: usize = 64 * 1024;

#[derive(Clone)]
struct RulesState {
    storage: Option<Storage>,
    reloader: RuleReloader,
}

impl FromRef<RulesState> for Option<Storage> {
    fn from_ref(state: &RulesState) -> Self {
        state.storage.clone()
    }
}

impl FromRef<RulesState> for RuleReloader {
    fn from_ref(state: &RulesState) -> Self {
        state.reloader.clone()
    }
}

/// `storage` is `None` if the service runs without a database: then everything here answers 503.
pub(crate) fn router(storage: Option<Storage>, reloader: RuleReloader) -> Router {
    let item = get(crud::get).patch(crud::update).delete(crud::delete);
    Router::new()
        .route("/v1/rules", get(crud::list).post(crud::create))
        .route("/v1/rules/{id}", item)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .route("/v1/events", get(events::events))
        // Before the layer: otherwise the 405 would come from the common router, without
        // `no-store`.
        .method_not_allowed_fallback(crate::error::method_not_allowed)
        .layer(map_response(no_store))
        .with_state(RulesState { storage, reloader })
}

/// The response depends on the key: a proxy cache that ignores `Authorization` (nginx by default)
/// would give one user's rules to another.
async fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub(crate) fn openapi() -> utoipa::openapi::OpenApi {
    let mut document = crud::Docs::openapi();
    document.merge(events::Docs::openapi());
    document
}
