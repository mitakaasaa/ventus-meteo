//! `/v1/events`: rule events from the database, in pages.

use axum::Json;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use utoipa::OpenApi;
use uuid::Uuid;
use ventus_core::{RuleId, StationId};
use ventus_storage::{EventFilter, Storage};

use super::model::{EventItem, EventList};
use crate::auth::MaybeUser;
use crate::error::{ErrorBody, bad_request, db_error, no_database};
use crate::request;

/// Default and largest page size of `/v1/events`.
const EVENTS_DEFAULT_LIMIT: u32 = 100;
pub const EVENTS_MAX_LIMIT: u32 = 1_000;

#[derive(OpenApi)]
#[openapi(paths(events))]
pub(super) struct Docs;

#[derive(Debug, Deserialize)]
pub(super) struct EventsQuery {
    station: Option<String>,
    rule: Option<String>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    after: Option<Uuid>,
    limit: Option<u32>,
}

/// Rule events (`started`/`ended` transitions) by ascending `id`, in pages.
///
/// Without a key, events of system rules; with a key, events of your own rules too. Those of others
/// are never visible: a `rule` with someone else's rule gives the same empty response as with a
/// non-existent one.
///
/// The reading loop is `after = next_after` while `has_more`. To catch up after a break in the MQTT
/// connection: remember the `id` of the last event processed **before** the break, subscribe to
/// `events/...` (and `users/{owner}/events/...`) again and read pages with `after` = that id.
/// Events that come over MQTT while you catch up do not move the cursor (otherwise you would miss
/// those older than them); drop duplicates (an event that came both over MQTT and here) by `id`.
///
/// An event does not get here atomically with its publication to MQTT: usually it takes seconds,
/// but if the database is down, the event appears only when it is back, with an `id` smaller than
/// those already published. So it is worth catching up once more, for example in a minute, with the
/// last `next_after`.
///
/// Events are kept for 90 days, after that only the last transition of each rule at each station.
/// `expired: true` means that older events were requested and some of them may have been deleted:
/// take the current state of the rules from `alerts/...`.
#[utoipa::path(
    get,
    path = "/v1/events",
    security((), ("api_key" = [])),
    params(
        ("station" = Option<String>, Query, description = "Only events of the station, for example `msc-2202578`"),
        ("rule" = Option<String>, Query, description = "Only events of the rule, for example `frost`"),
        ("from" = Option<DateTime<Utc>>, Query,
            description = "Start of the period by `observed_at`, RFC 3339 (inclusive)"),
        ("to" = Option<DateTime<Utc>>, Query,
            description = "End of the period by `observed_at`, RFC 3339 (exclusive)"),
        ("after" = Option<Uuid>, Query,
            description = "Cursor: only events with an `id` greater than this, the `next_after` of the previous \
                           page or the `id` of the last event processed before the break in the MQTT connection"),
        ("limit" = Option<u32>, Query, description = "Page size: 1–1000, 100 by default"),
    ),
    responses(
        (status = 200, description = "A page of events", body = EventList),
        (status = 400, description = "Invalid parameters", body = ErrorBody),
        (status = 401, description = "The key is invalid, expired or revoked", body = ErrorBody),
        (status = 404, description = "The station is unknown", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn events(
    viewer: MaybeUser,
    State(storage): State<Option<Storage>>,
    query: Result<Query<EventsQuery>, QueryRejection>,
) -> Result<Json<EventList>, Response> {
    let q = request::query(query)?;
    let storage = storage.as_ref().ok_or_else(no_database)?;
    let limit = q.limit.unwrap_or(EVENTS_DEFAULT_LIMIT);
    if !(1..=EVENTS_MAX_LIMIT).contains(&limit) {
        return Err(bad_request(format!(
            "`limit` must be in 1..={EVENTS_MAX_LIMIT}"
        )));
    }
    if let (Some(from), Some(to)) = (q.from, q.to)
        && from >= to
    {
        return Err(bad_request("`from` must be before `to`"));
    }
    let rule = q
        .rule
        .map(RuleId::new)
        .transpose()
        .map_err(|e| bad_request(e.to_string()))?;
    let filter = EventFilter {
        viewer: viewer.into_name(),
        station: q.station.map(StationId::from),
        rule,
        from: q.from,
        to: q.to,
    };

    let page = storage
        .events_after(&filter, q.after, limit)
        .await
        .map_err(db_error)?;
    if let (None, Some(id)) = (page.last_id, &filter.station) {
        request::check_station_exists(storage, id).await?;
    }
    Ok(Json(EventList {
        data: page.events.into_iter().map(EventItem::from).collect(),
        // An empty page does not move the cursor.
        next_after: page.last_id.or(q.after),
        has_more: page.has_more,
        expired: page.expired,
    }))
}
