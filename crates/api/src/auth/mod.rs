//! Who is making the request: `Authorization: Bearer ventus_…`.
//!
//! The owner is determined only by the key: requests contain no user name. A handler declares what
//! it needs by the type of its argument: [`User`] means that a key is required, [`MaybeUser`] that
//! anonymous is allowed too. A name cannot be obtained past the check: the fields are private, and
//! only the extractors create them.
//!
//! The key is checked in the database on every request ([`crate::limits`]), so revoking takes effect at once. A key
//! always has a lifetime, and `/v1/logout` ends it earlier.

mod key;

use axum::Router;
use axum::extract::{FromRequestParts, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use utoipa::OpenApi;
use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
use ventus_core::UserName;
use ventus_storage::Storage;

use crate::error::{ErrorBody, database_unavailable, db_error, error, no_database};
pub use key::ApiKey;

/// Name of the scheme in OpenAPI (`security(("api_key" = []))`).
pub(crate) const SCHEME: &str = "api_key";

#[derive(OpenApi)]
#[openapi(paths(logout), modifiers(&ApiKeyScheme))]
pub(crate) struct Docs;

struct ApiKeyScheme;

impl utoipa::Modify for ApiKeyScheme {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let scheme = HttpBuilder::new()
            .scheme(HttpAuthScheme::Bearer)
            .bearer_format("ventus_<64 hex>")
            .description(Some(
                "Access key. Issued by the administrator of the service: `weatherd key add <name>`. \
                 Its lifetime is limited.",
            ))
            .build();
        openapi
            .components
            .get_or_insert_default()
            .add_security_scheme(SCHEME, SecurityScheme::Http(scheme));
    }
}

pub(crate) fn router(storage: Option<Storage>) -> Router {
    Router::new()
        .route("/v1/logout", post(logout))
        .with_state(storage)
}

/// Revoke the key that signs the request.
///
/// The key stops working at once; an administrator issues a new one. If you have no other valid
/// keys, your rules stop being checked in 30 minutes: where a rule was on, an `ended` with `reason:
/// "rule_disabled"` comes. The rules themselves are kept and go on working with a new key.
#[utoipa::path(
    post,
    path = "/v1/logout",
    security(("api_key" = [])),
    responses(
        (status = 204, description = "The key is revoked"),
        (status = 401, description = "There is no key, or it is invalid, expired or revoked", body = ErrorBody),
        (status = 503, description = "The database is unavailable", body = ErrorBody),
    )
)]
async fn logout(
    State(storage): State<Option<Storage>>,
    headers: HeaderMap,
) -> Result<StatusCode, AuthError> {
    let key = request_key(&headers)?.ok_or(AuthError::MissingKey)?;
    let storage = storage.ok_or(AuthError::NoDatabase)?;
    let revoked = storage
        .revoke_key_by_hash(&key.hash())
        .await
        .map_err(AuthError::Database)?;
    if revoked {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(AuthError::InvalidKey)
    }
}

/// Who is asking. The middleware ([`crate::limits::check`]) finds it out once for each request and
/// leaves it in the extensions; a wrong key does not get past it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Caller {
    Anonymous,
    User(UserName),
    /// There is a key, but nothing to check it with. Only endpoints that need the user fail.
    NoDatabase,
    DatabaseFailed,
}

/// The user of the request. Without a key: 401.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct User(UserName);

impl User {
    pub(crate) fn name(&self) -> &UserName {
        &self.0
    }
}

/// The user of the request or anonymous. An invalid key is a 401, not "anonymous": otherwise a
/// client with a typo in its key would silently get a reduced response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MaybeUser(Option<UserName>);

impl MaybeUser {
    pub(crate) fn into_name(self) -> Option<UserName> {
        self.0
    }
}

impl<S: Send + Sync> FromRequestParts<S> for MaybeUser {
    type Rejection = AuthError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        match parts.extensions.get::<Caller>() {
            Some(Caller::Anonymous) => Ok(Self(None)),
            Some(Caller::User(name)) => Ok(Self(Some(name.clone()))),
            Some(Caller::NoDatabase) => Err(AuthError::NoDatabase),
            Some(Caller::DatabaseFailed) => Err(AuthError::DatabaseFailed),
            None => {
                tracing::error!("the route is not behind the middleware that checks keys");
                Err(AuthError::DatabaseFailed)
            }
        }
    }
}

impl<S: Send + Sync> FromRequestParts<S> for User {
    type Rejection = AuthError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let MaybeUser(user) = MaybeUser::from_request_parts(parts, state).await?;
        user.map(Self).ok_or(AuthError::MissingKey)
    }
}

/// The key of the request; `None`: there is no `Authorization` header.
pub(crate) fn request_key(headers: &HeaderMap) -> Result<Option<ApiKey>, AuthError> {
    if !headers.contains_key(header::AUTHORIZATION) {
        return Ok(None);
    }
    bearer_key(headers).map(Some).ok_or(AuthError::InvalidKey)
}

/// The key from `Authorization: Bearer <key>`; `None`: the header is not of this form.
fn bearer_key(headers: &HeaderMap) -> Option<ApiKey> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        // Two headers: a proxy could have checked one, and we would take the other.
        return None;
    };
    let (scheme, key) = value.to_str().ok()?.split_once(' ')?;
    // The scheme name is case-insensitive (RFC 9110, §11.1).
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    ApiKey::parse(key.trim())
}

#[derive(Debug)]
pub(crate) enum AuthError {
    MissingKey,
    /// Unknown, revoked, expired, or not looking like a key. We do not say what exactly is wrong.
    InvalidKey,
    NoDatabase,
    /// The key could not be checked. The reason is already in the log.
    DatabaseFailed,
    Database(ventus_storage::StorageError),
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        match self {
            Self::MissingKey => unauthorized(
                "Bearer",
                "API key is required: `Authorization: Bearer <key>`",
            ),
            Self::InvalidKey => unauthorized(
                r#"Bearer error="invalid_token""#,
                "API key is invalid, expired or revoked",
            ),
            Self::NoDatabase => no_database(),
            Self::DatabaseFailed => database_unavailable(),
            Self::Database(e) => db_error(e),
        }
    }
}

fn unauthorized(challenge: &'static str, message: &str) -> Response {
    let mut response = error(StatusCode::UNAUTHORIZED, message.to_owned());
    let headers = response.headers_mut();
    headers.insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static(challenge),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(
                header::AUTHORIZATION,
                HeaderValue::from_str(value).expect("valid header"),
            );
        }
        headers
    }

    #[test]
    fn only_a_single_bearer_key_is_accepted() {
        let key = format!("ventus_{}", "a1".repeat(32));
        for ok in [
            format!("Bearer {key}"),
            format!("bearer {key}"),
            format!("Bearer  {key}"),
        ] {
            let parsed = bearer_key(&headers(&[&ok])).expect("valid key");
            assert_eq!(parsed.reveal(), key);
        }
        let valid = format!("Bearer {key}");
        for bad in [
            &[][..],
            &[key.as_str()],
            &[&format!("Basic {key}")],
            &["Bearer"],
            &["Bearer "],
            &["Bearer ventus_123"],
            &[&valid, &valid],
        ] {
            assert!(bearer_key(&headers(bad)).is_none(), "{bad:?}");
        }
    }
}
