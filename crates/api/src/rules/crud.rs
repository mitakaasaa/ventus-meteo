//! `/v1/rules`: view, create, change and delete one's own rules.
//!
//! Someone else's rule, a system one and a non-existent one give the same response: the owner is in
//! the condition of the database query, so this module cannot tell them apart either. For the same
//! reason the request body is checked before the database is consulted: a 400 does not depend on
//! whether such a rule exists.

use std::time::Duration;

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{FromRef, FromRequestParts, Path, State};
use axum::http::request::Parts;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use utoipa::OpenApi;
use utoipa::openapi::{RefOr, Schema};
use ventus_core::{RuleId, RuleSpec, StationId};
use ventus_processor::RuleReloader;
use ventus_storage::{CreateOutcome, NewUserRule, Storage, UpdateOutcome, UserRule, UserRulePatch};

use super::model::{CreateRule, RuleDefinition, RuleItem, RuleList, UpdateRule};
use crate::auth::User;
use crate::error::{ErrorBody, bad_request, db_error, error, no_database};

/// How many rules a user may have (deleted ones do not count).
pub const MAX_RULES_PER_USER: i64 = 20;
/// How long to wait until the engine applies an edit. Running out of time is not an error: the rule
/// is already in the database, and the next pass of the reloader applies it.
const APPLY_TIMEOUT: Duration = Duration::from_secs(2);
const NAME_MAX_CHARS: usize = 100;
const DESCRIPTION_MAX_CHARS: usize = 1_000;

#[derive(OpenApi)]
#[openapi(paths(list, get, create, update, delete), modifiers(&DefinitionSchema))]
pub(super) struct Docs;

/// The schema of a rule is an `allOf` of `ThresholdDefinition` (`WindowDefinition`) and an object
/// with `kind`. In such a schema a ban on unknown fields (`additionalProperties: false` from
/// `deny_unknown_fields`) also bans `kind` itself: no rule would match it. The server rejects
/// unknown fields anyway.
struct DefinitionSchema;

impl utoipa::Modify for DefinitionSchema {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let Some(components) = openapi.components.as_mut() else {
            return;
        };
        for kind in ["ThresholdDefinition", "WindowDefinition"] {
            if let Some(RefOr::T(Schema::Object(object))) = components.schemas.get_mut(kind) {
                object.additional_properties = None;
            }
        }
    }
}

/// A database that the service may not have.
pub(super) struct Db(Storage);

impl<S> FromRequestParts<S> for Db
where
    S: Send + Sync,
    Option<Storage>: FromRef<S>,
{
    type Rejection = Response;

    async fn from_request_parts(_: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Option::<Storage>::from_ref(state)
            .map(Self)
            .ok_or_else(no_database)
    }
}

/// Your own rules.
#[utoipa::path(
    get,
    path = "/v1/rules",
    security(("api_key" = [])),
    responses(
        (status = 200, description = "Rules of the owner of the key", body = RuleList),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn list(user: User, Db(storage): Db) -> Result<Json<RuleList>, Response> {
    let rules = storage.user_rules(user.name()).await.map_err(db_error)?;
    let stations: Vec<StationId> = rules.iter().flat_map(stations_of).cloned().collect();
    let unknown = storage
        .unknown_stations(&stations)
        .await
        .map_err(db_error)?;
    let data = rules
        .into_iter()
        .map(|rule| RuleItem::new(rule, &unknown))
        .collect();
    Ok(Json(RuleList { data }))
}

/// Your own rule.
#[utoipa::path(
    get,
    path = "/v1/rules/{id}",
    security(("api_key" = [])),
    params(("id" = String, Path, description = "For example `alice-gale`")),
    responses(
        (status = 200, description = "The rule", body = RuleItem),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 404, description = "You have no such rule", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn get(
    user: User,
    Db(storage): Db,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<RuleItem>, Response> {
    let id = rule_id(path)?;
    let rule = storage
        .user_rule(user.name(), &id)
        .await
        .map_err(db_error)?
        .ok_or_else(not_found)?;
    with_unknown_stations(&storage, rule).await
}

/// Create a rule.
///
/// The service builds the `id`: the name of the owner of the key and the `slug`, for example
/// `alice-gale`. Usually the rule is already being checked by the time of the response, at worst it
/// starts within a minute. It counts from the next measurement of each station.
#[utoipa::path(
    post,
    path = "/v1/rules",
    security(("api_key" = [])),
    request_body = CreateRule,
    responses(
        (status = 201, description = "Created", body = RuleItem,
            headers(("Location" = String, description = "Path of the rule"))),
        (status = 400, description = "Invalid rule", body = ErrorBody),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 409, description = "You already have or had such a `slug`, or you already have 20 rules",
            body = ErrorBody),
        (status = 413, description = "The body is larger than 64 KiB", body = ErrorBody),
        (status = 415, description = "The body is not `application/json`", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn create(
    user: User,
    Db(storage): Db,
    State(reloader): State<RuleReloader>,
    body: Result<Json<CreateRule>, JsonRejection>,
) -> Result<Response, Response> {
    let Json(request) = body.map_err(bad_body)?;
    let rule = checked_rule(&user, request)?;
    // Before writing: an error after it would look as if the rule had not been created.
    let stations = rule.definition.stations().unwrap_or_default();
    let unknown = storage.unknown_stations(stations).await.map_err(db_error)?;
    let outcome = storage
        .create_user_rule(user.name(), &rule, MAX_RULES_PER_USER)
        .await
        .map_err(db_error)?;
    match outcome {
        CreateOutcome::Created(rule) => {
            reloader.apply(APPLY_TIMEOUT).await;
            let location = format!("/v1/rules/{}", rule.id);
            let item = Json(RuleItem::new(rule, &unknown));
            Ok((StatusCode::CREATED, [(header::LOCATION, location)], item).into_response())
        }
        CreateOutcome::IdTaken => Err(error(
            StatusCode::CONFLICT,
            format!(
                "rule {} exists or existed: choose another slug, ids are never reused",
                rule.id
            ),
        )),
        CreateOutcome::LimitReached => Err(error(
            StatusCode::CONFLICT,
            format!("you already have {MAX_RULES_PER_USER} rules, delete one first"),
        )),
    }
}

/// Change your own rule.
///
/// If the new condition does not hold at a station, an active rule ends there with an event with
/// `reason: "rule_changed"`; if the rule is disabled or the station is removed from `stations`,
/// with `rule_disabled`.
#[utoipa::path(
    patch,
    path = "/v1/rules/{id}",
    security(("api_key" = [])),
    params(("id" = String, Path, description = "For example `alice-gale`")),
    request_body = UpdateRule,
    responses(
        (status = 200, description = "The rule after the edit", body = RuleItem),
        (status = 400, description = "Invalid edit", body = ErrorBody),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 404, description = "You have no such rule", body = ErrorBody),
        (status = 409, description = "The kind, metric, aggregate and direction cannot be changed", body = ErrorBody),
        (status = 413, description = "The body is larger than 64 KiB", body = ErrorBody),
        (status = 415, description = "The body is not `application/json`", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn update(
    user: User,
    Db(storage): Db,
    State(reloader): State<RuleReloader>,
    path: Result<Path<String>, PathRejection>,
    body: Result<Json<UpdateRule>, JsonRejection>,
) -> Result<Json<RuleItem>, Response> {
    let Json(request) = body.map_err(bad_body)?;
    let patch = checked_patch(request)?;
    let id = rule_id(path)?;
    let outcome = storage
        .update_user_rule(user.name(), &id, &patch)
        .await
        .map_err(db_error)?;
    match outcome {
        UpdateOutcome::Updated(rule) => {
            reloader.apply(APPLY_TIMEOUT).await;
            // It failed: a 503 although the edit is saved, repeating it does no harm.
            with_unknown_stations(&storage, rule).await
        }
        UpdateOutcome::NotFound => Err(not_found()),
        UpdateOutcome::Rejected(reason) => Err(error(StatusCode::CONFLICT, reason)),
    }
}

/// Delete your own rule.
///
/// Where the rule was on, an `ended` with `reason: "rule_disabled"` comes, and the messages
/// `users/{owner}/alerts/...` are cleared. Events of a deleted rule stay in `/v1/events` for the
/// retention period (90 days), after that only the last transition at each station.
#[utoipa::path(
    delete,
    path = "/v1/rules/{id}",
    security(("api_key" = [])),
    params(("id" = String, Path, description = "For example `alice-gale`")),
    responses(
        (status = 204, description = "Deleted"),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 404, description = "You have no such rule", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
pub(super) async fn delete(
    user: User,
    Db(storage): Db,
    State(reloader): State<RuleReloader>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, Response> {
    let id = rule_id(path)?;
    let deleted = storage
        .delete_user_rule(user.name(), &id)
        .await
        .map_err(db_error)?;
    if !deleted {
        return Err(not_found());
    }
    reloader.apply(APPLY_TIMEOUT).await;
    Ok(StatusCode::NO_CONTENT)
}

/// The id from the request does not get into the response: there is one response for all cases.
fn not_found() -> Response {
    error(StatusCode::NOT_FOUND, "rule not found".into())
}

/// An id that cannot exist gives the same response as one that does not: there is no such rule.
fn rule_id(path: Result<Path<String>, PathRejection>) -> Result<RuleId, Response> {
    let Path(id) = path.map_err(|_| not_found())?;
    RuleId::new(id).map_err(|_| not_found())
}

fn stations_of(rule: &UserRule) -> &[StationId] {
    let spec = rule.definition.as_ref().ok();
    spec.and_then(RuleSpec::stations).unwrap_or_default()
}

async fn with_unknown_stations(
    storage: &Storage,
    rule: UserRule,
) -> Result<Json<RuleItem>, Response> {
    let unknown = storage
        .unknown_stations(stations_of(&rule))
        .await
        .map_err(db_error)?;
    Ok(Json(RuleItem::new(rule, &unknown)))
}

fn bad_body(e: JsonRejection) -> Response {
    match e {
        // An unknown field, a wrong type: axum would answer 422, while here any error in a request
        // is a 400.
        JsonRejection::JsonDataError(e) => bad_request(e.body_text()),
        e => error(e.status(), e.body_text()),
    }
}

fn checked_rule(user: &User, rule: CreateRule) -> Result<NewUserRule, Response> {
    Ok(NewUserRule {
        id: RuleId::for_user(user.name(), &rule.slug).map_err(|e| bad_request(e.to_string()))?,
        name: checked_name(rule.name)?,
        description: rule.description.map(checked_description).transpose()?,
        enabled: rule.enabled,
        definition: checked_definition(rule.definition)?,
    })
}

fn checked_patch(patch: UpdateRule) -> Result<UserRulePatch, Response> {
    Ok(UserRulePatch {
        name: patch.name.map(checked_name).transpose()?,
        description: match patch.description {
            Some(Some(text)) => Some(Some(checked_description(text)?)),
            other => other,
        },
        enabled: patch.enabled,
        definition: patch.definition.map(checked_definition).transpose()?,
    })
}

fn checked_definition(definition: RuleDefinition) -> Result<RuleSpec, Response> {
    let spec = RuleSpec::from(definition);
    spec.validate()
        .map_err(|e| bad_request(format!("invalid definition: {e}")))?;
    Ok(spec)
}

fn checked_name(name: String) -> Result<String, Response> {
    let length = name.chars().count();
    if name.trim().is_empty() || length > NAME_MAX_CHARS || name.contains(char::is_control) {
        return Err(bad_request(format!(
            "`name` must be 1-{NAME_MAX_CHARS} characters without control characters"
        )));
    }
    Ok(name)
}

fn checked_description(text: String) -> Result<String, Response> {
    // Postgres does not store the zero character; other control characters except line breaks are
    // garbage.
    let garbage = |c: char| c.is_control() && !matches!(c, '\n' | '\r' | '\t');
    if text.chars().count() > DESCRIPTION_MAX_CHARS || text.contains(garbage) {
        return Err(bad_request(format!(
            "`description` must be at most {DESCRIPTION_MAX_CHARS} characters \
             without control characters"
        )));
    }
    Ok(text)
}
