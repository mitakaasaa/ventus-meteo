//! `/v1/rules` and visibility of events against Postgres + TimescaleDB from docker compose.
//! `#[sqlx::test]` creates a separate database for each test and applies the migrations.

#![allow(clippy::expect_used)]

mod common;

use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::{mpsc, watch};
use tower::ServiceExt;
use uuid::Uuid;
use ventus_api::{ApiKey, MAX_RULES_PER_USER};
use ventus_core::{
    Batch, Cause, Event, Metric, Metrics, Observation, RuleId, RuleSet, Source, StationId,
    Transition, Trigger, UserName, Window, WindowAggregate,
};
use ventus_processor::{
    HotState, Outputs, RuleEngine, query_channel, reload_channel, run_reloader,
};
use ventus_storage::{Storage, Write};

use common::{router, station};

/// The whole response: privacy means that responses are indistinguishable, not only their status.
#[derive(Debug, Clone, PartialEq)]
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("json body")
    }
}

/// The API and one of its users (or an anonymous one).
#[derive(Clone)]
struct Client {
    app: Router,
    authorization: Option<String>,
}

impl Client {
    fn new(app: &Router, key: &ApiKey) -> Self {
        Self::with_header(app, &format!("Bearer {}", key.reveal()))
    }

    fn with_header(app: &Router, authorization: &str) -> Self {
        Self {
            app: app.clone(),
            authorization: Some(authorization.to_owned()),
        }
    }

    fn anonymous(app: &Router) -> Self {
        Self {
            app: app.clone(),
            authorization: None,
        }
    }

    async fn send(&self, method: Method, uri: &str, body: Option<&Value>) -> Answer {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(authorization) = &self.authorization {
            request = request.header(header::AUTHORIZATION, authorization);
        }
        let body = match body {
            Some(body) => {
                request = request.header(header::CONTENT_TYPE, "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = self
            .app
            .clone()
            .oneshot(request.body(body).expect("valid request"))
            .await
            .expect("router never fails");
        Answer {
            status: response.status(),
            headers: response.headers().clone(),
            body: to_bytes(response.into_body(), 4 << 20)
                .await
                .expect("body readable")
                .to_vec(),
        }
    }

    async fn get(&self, uri: &str) -> Answer {
        self.send(Method::GET, uri, None).await
    }

    async fn post(&self, body: &Value) -> Answer {
        self.send(Method::POST, "/v1/rules", Some(body)).await
    }

    async fn patch(&self, id: &str, body: &Value) -> Answer {
        self.send(Method::PATCH, &format!("/v1/rules/{id}"), Some(body))
            .await
    }

    async fn delete(&self, id: &str) -> Answer {
        self.send(Method::DELETE, &format!("/v1/rules/{id}"), None)
            .await
    }
}

async fn add_user(storage: &Storage, name: &str) -> ApiKey {
    let user = UserName::new(name).expect("valid name");
    assert!(storage.add_user(&user).await.expect("user"));
    add_key(storage, name).await.1
}

async fn add_key(storage: &Storage, name: &str) -> (i64, ApiKey) {
    let user = UserName::new(name).expect("valid name");
    let key = ApiKey::generate().expect("os randomness");
    let issued = storage
        .add_key(&user, &key.hash(), TimeDelta::days(1))
        .await;
    (issued.expect("key").expect("user exists").id, key)
}

struct Setup {
    storage: Storage,
    app: Router,
    alice: Client,
    bob: Client,
}

async fn setup(pool: PgPool) -> Setup {
    let storage = Storage::from_pool(pool);
    // Without an engine: edits are saved, but there is no one to apply them.
    let app = router(Some(storage.clone()));
    let alice = Client::new(&app, &add_user(&storage, "alice").await);
    let bob = Client::new(&app, &add_user(&storage, "bob").await);
    Setup {
        storage,
        app,
        alice,
        bob,
    }
}

fn gale() -> Value {
    json!({
        "slug": "gale", "name": "Шторм",
        "definition": {"kind": "threshold", "metric": "wind_speed", "direction": "above",
                       "threshold": 20.5, "hysteresis": 2.0}
    })
}

/// More than 20 mm in 6 hours, but with a different value of the definition's field `field`.
fn heavy_rain(field: &str, value: Value) -> Value {
    let mut body = json!({"slug": "rain", "name": "Ливень", "definition": {
        "kind": "window", "metric": "precipitation_1h", "aggregate": "sum",
        "window_secs": 21600, "direction": "above", "threshold": 20.0, "hysteresis": 5.0,
        "debounce_secs": 0, "cooldown_secs": 0}});
    body["definition"][field] = value;
    body
}

fn with(mut body: Value, field: &str, value: Value) -> Value {
    body[field] = value;
    body
}

fn ids(list: &Answer) -> Vec<String> {
    let body = list.json();
    let data = body["data"].as_array().expect("data array");
    data.iter()
        .map(|r| r["id"].as_str().expect("id").to_owned())
        .collect()
}

fn started(rule: &str, minute: i64) -> Event {
    Event {
        id: Uuid::now_v7(),
        rule: RuleId::new(rule).expect("valid rule id"),
        station: StationId::new("msc", "a"),
        transition: Transition::Started,
        observed_at: Utc::now() - TimeDelta::hours(1) + TimeDelta::minutes(minute),
        metric: Metric::WindSpeed,
        window: None,
        cause: Cause::Threshold(Trigger {
            value: 21.0,
            previous_value: None,
            threshold: 20.5,
            fetched_at: Utc::now(),
            source: Source::MscSwob,
        }),
    }
}

/// The main property: a response does not reveal that someone else has a rule.
#[sqlx::test(migrations = "../../migrations")]
async fn foreign_rule_is_indistinguishable_from_a_missing_one(pool: PgPool) {
    let Setup {
        storage,
        alice,
        bob,
        ..
    } = setup(pool).await;
    assert_eq!(bob.post(&gale()).await.status, StatusCode::CREATED);
    let deleted = with(gale(), "slug", json!("old"));
    assert_eq!(bob.post(&deleted).await.status, StatusCode::CREATED);
    assert_eq!(bob.delete("bob-old").await.status, StatusCode::NO_CONTENT);

    // The rule has already worked: now a trigger forbids changing the metric.
    let set = storage.rules().await.expect("rules");
    storage
        .commit_rule_changes(&[], &set.rules)
        .await
        .expect("applied");

    let patch = json!({"enabled": false});
    let bad_patch = json!({"enabled": "no"});
    // Changes the metric: one's own rule would answer 409, but for someone else's that must not be
    // revealed.
    let identity = json!({"definition": {"kind": "threshold", "metric": "temperature",
                                         "direction": "below", "threshold": 0.0}});
    let missing = "alice-nothing";
    let get = alice.get(&format!("/v1/rules/{missing}")).await;
    assert_eq!(get.status, StatusCode::NOT_FOUND);
    let patched = alice.patch(missing, &patch).await;
    assert_eq!(patched.status, StatusCode::NOT_FOUND);
    let identity_changed = alice.patch(missing, &identity).await;
    assert_eq!(identity_changed.status, StatusCode::NOT_FOUND);
    let rejected = alice.patch(missing, &bad_patch).await;
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    let deleted = alice.delete(missing).await;
    assert_eq!(deleted.status, StatusCode::NOT_FOUND);
    // Someone else's; someone else's deleted one; no such rule; a system one; ids that cannot
    // exist.
    for id in [
        "bob-gale",
        "bob-old",
        "bob-nothing",
        "frost",
        "Frost.1",
        "%ff",
    ] {
        assert_eq!(alice.get(&format!("/v1/rules/{id}")).await, get, "{id}");
        assert_eq!(alice.patch(id, &patch).await, patched, "{id}");
        assert_eq!(alice.patch(id, &identity).await, identity_changed, "{id}");
        assert_eq!(alice.patch(id, &bad_patch).await, rejected, "{id}");
        assert_eq!(alice.delete(id).await, deleted, "{id}");
    }

    // And Bob's rule is intact.
    let rule = bob.get("/v1/rules/bob-gale").await.json();
    assert_eq!(rule["enabled"], true);
    assert_eq!(rule["definition"]["metric"], "wind_speed");
}

/// Someone else's `slug` is free: a 409 will not tell that another user has taken it.
#[sqlx::test(migrations = "../../migrations")]
async fn users_have_separate_slugs_and_lists(pool: PgPool) {
    let Setup { alice, bob, .. } = setup(pool).await;
    for (client, id) in [(&alice, "alice-gale"), (&bob, "bob-gale")] {
        let created = client.post(&gale()).await;
        assert_eq!(created.status, StatusCode::CREATED);
        assert_eq!(created.json()["id"], id);
        assert_eq!(
            created.headers[header::LOCATION],
            format!("/v1/rules/{id}").as_str()
        );
        // There are no system rules in the list: they do not belong to the user.
        assert_eq!(ids(&client.get("/v1/rules").await), [id]);
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn events_show_system_rules_and_own_ones(pool: PgPool) {
    let Setup {
        storage,
        app,
        alice,
        bob,
    } = setup(pool).await;
    storage.write(&[station("a")], &[]).await.expect("station");
    // Someone else's event is the last one: the cursor with `has_more` must not reveal it either.
    let events = [
        started("frost", 0),
        started("bob-gale", 1),
        started("alice-gale", 2),
        started("bob-gale", 3),
    ];
    storage.write_events(&events).await.expect("events");
    let id = |i: usize| events[i].id.to_string();

    let anonymous = Client::anonymous(&app);
    // The name is a prefix of another one: `ali` must not see `alice-gale`.
    let ali = Client::new(&app, &add_user(&storage, "ali").await);
    for (client, visible) in [
        (&anonymous, vec![id(0)]),
        (&ali, vec![id(0)]),
        (&alice, vec![id(0), id(2)]),
        (&bob, vec![id(0), id(1), id(3)]),
    ] {
        let page = client.get("/v1/events").await;
        assert_eq!(page.status, StatusCode::OK);
        // The response depends on the key: a shared cache would give it to someone else.
        assert_eq!(page.headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(ids(&page), visible);
        assert_eq!(page.json()["next_after"], *visible.last().expect("events"));
        let exact = client
            .get(&format!("/v1/events?limit={}", visible.len()))
            .await;
        assert_eq!(exact.json()["has_more"], false, "nothing more to see");
    }

    for client in [&alice, &anonymous] {
        for query in ["", "&station=msc-a", "&limit=1"] {
            let foreign = client
                .get(&format!("/v1/events?rule=bob-gale{query}"))
                .await;
            let missing = client
                .get(&format!("/v1/events?rule=bob-nothing{query}"))
                .await;
            assert_eq!(foreign, missing, "{query:?}");
            assert_eq!(
                foreign.json(),
                json!({"data": [], "next_after": null, "has_more": false, "expired": false})
            );
        }
        // An old cursor: here too someone else's rule cannot be told from a non-existent one.
        for query in ["", "&to=2026-12-01T00:00:00Z"] {
            let old = format!("&after=01000000-0000-7000-8000-000000000000{query}");
            let foreign = client.get(&format!("/v1/events?rule=bob-gale{old}")).await;
            let missing = client
                .get(&format!("/v1/events?rule=bob-nothing{old}"))
                .await;
            assert_eq!(foreign, missing, "{query:?}");
        }
    }
    assert_eq!(
        ids(&bob.get("/v1/events?rule=bob-gale").await),
        [id(1), id(3)]
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn requests_without_a_valid_key_are_unauthorized(pool: PgPool) {
    let Setup {
        storage,
        app,
        alice,
        ..
    } = setup(pool).await;
    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    let (id, rotated) = add_key(&storage, "alice").await;
    let rotated_client = Client::new(&app, &rotated);
    assert_eq!(
        ids(&rotated_client.get("/v1/rules").await),
        ["alice-gale"],
        "both keys belong to alice"
    );
    assert!(storage.revoke_key(id).await.expect("revoke"));

    let unknown = ApiKey::generate().expect("os randomness");
    let invalid = [
        rotated_client,
        Client::new(&app, &unknown),
        Client::with_header(&app, "Bearer alice"),
        Client::with_header(&app, &format!("Basic {}", rotated.reveal())),
    ];
    let patch = json!({"enabled": false});
    for client in invalid.iter().chain([&Client::anonymous(&app)]) {
        let answers = [
            client.get("/v1/rules").await,
            client.get("/v1/rules/alice-gale").await,
            client.post(&gale()).await,
            client.patch("alice-gale", &patch).await,
            client.delete("alice-gale").await,
        ];
        for answer in &answers {
            assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
            assert!(answer.headers.contains_key(header::WWW_AUTHENTICATE));
            assert_eq!(answer.body, answers[0].body);
            let text = String::from_utf8_lossy(&answer.body);
            assert!(!text.contains(&rotated.reveal()["ventus_".len()..]));
        }
    }
    // With an invalid key events are refused, not served "as to anonymous". Anonymous sees the
    // system ones.
    for client in &invalid {
        let events = client.get("/v1/events").await;
        assert_eq!(events.status, StatusCode::UNAUTHORIZED);
    }
    let events = Client::anonymous(&app).get("/v1/events").await;
    assert_eq!(events.status, StatusCode::OK);

    // Only one key is revoked.
    assert_eq!(alice.get("/v1/rules").await.status, StatusCode::OK);
}

#[sqlx::test(migrations = "../../migrations")]
async fn logout_ends_only_the_key_of_the_request(pool: PgPool) {
    let Setup {
        storage,
        app,
        alice,
        bob,
    } = setup(pool).await;
    let phone = Client::new(&app, &add_key(&storage, "alice").await.1);
    let logout = async |client: &Client| client.send(Method::POST, "/v1/logout", None).await;

    let answer = logout(&phone).await;
    assert_eq!(answer.status, StatusCode::NO_CONTENT);
    assert!(answer.body.is_empty());
    assert_eq!(
        phone.get("/v1/rules").await.status,
        StatusCode::UNAUTHORIZED
    );
    for client in [&alice, &bob] {
        assert_eq!(client.get("/v1/rules").await.status, StatusCode::OK);
    }
    let invalid = Client::with_header(&app, "Bearer alice");
    for client in [&phone, &invalid, &Client::anonymous(&app)] {
        let answer = logout(client).await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
        assert!(answer.headers.contains_key(header::WWW_AUTHENTICATE));
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn rule_is_created_changed_and_deleted(pool: PgPool) {
    let Setup { storage, alice, .. } = setup(pool).await;
    storage.write(&[station("a")], &[]).await.expect("station");
    let mut body = with(gale(), "description", json!("Порт"));
    body["definition"]["stations"] = json!(["msc-zzz", "msc-a", "msc-b"]);

    let created = alice.post(&body).await;
    assert_eq!(created.status, StatusCode::CREATED);
    let mut rule = created.json();
    let uri = "/v1/rules/alice-gale";
    assert_eq!(alice.get(uri).await.json(), rule);
    let list = alice.get("/v1/rules").await.json();
    assert_eq!(list, json!({"data": [rule]}));

    assert!(rule["created_at"].is_string());
    rule["created_at"] = Value::Null;
    assert!(rule["updated_at"].is_string());
    rule["updated_at"] = Value::Null;
    assert_eq!(
        rule,
        json!({
            "id": "alice-gale", "name": "Шторм", "description": "Порт", "enabled": true,
            "definition": {"kind": "threshold", "metric": "wind_speed", "direction": "above",
                           "threshold": 20.5, "hysteresis": 2.0, "debounce_secs": 0,
                           "cooldown_secs": 0, "stations": ["msc-zzz", "msc-a", "msc-b"]},
            "error": null, "unknown_stations": ["msc-zzz", "msc-b"],
            "created_at": null, "updated_at": null
        })
    );

    // Only what was sent changes; `null` in the description removes it.
    let patched = alice.patch("alice-gale", &json!({"enabled": false})).await;
    assert_eq!(patched.status, StatusCode::OK);
    let patched = patched.json();
    assert_eq!(patched["enabled"], false);
    assert_eq!(patched["description"], "Порт");
    let patched = alice
        .patch("alice-gale", &json!({"name": "Буря", "description": null}))
        .await
        .json();
    assert_eq!(
        (
            &patched["name"],
            &patched["description"],
            &patched["enabled"]
        ),
        (&json!("Буря"), &Value::Null, &json!(false))
    );
    // The definition is replaced as a whole: the new one has no stations, so it is for all of them.
    let definition = json!({"kind": "threshold", "metric": "wind_speed", "direction": "above",
                            "threshold": 25.0});
    let patched = alice
        .patch("alice-gale", &json!({"definition": definition}))
        .await
        .json();
    assert_eq!(patched["definition"]["threshold"], 25.0);
    assert_eq!(patched["definition"]["hysteresis"], 0.0);
    assert!(patched["definition"].get("stations").is_none());
    assert_eq!(patched["unknown_stations"], json!([]));
    assert_eq!(alice.get(uri).await.json(), patched);

    let deleted = alice.delete("alice-gale").await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    assert!(deleted.body.is_empty());
    // The response depends on the key: none may be cached, neither a success nor an error.
    for answer in [
        &created,
        &alice.get(uri).await,
        &alice.get("/v1/rules").await,
        &alice.patch("alice-gale", &json!({"enabled": true})).await,
        &deleted,
        &alice.post(&json!({})).await,
        &Client::anonymous(&alice.app).get("/v1/rules").await,
        &alice.send(Method::PUT, "/v1/rules", None).await,
        &alice.send(Method::POST, "/v1/events", None).await,
    ] {
        assert_eq!(
            answer.headers[header::CACHE_CONTROL],
            "no-store",
            "{}",
            answer.status
        );
    }
    assert_eq!(alice.get(uri).await.status, StatusCode::NOT_FOUND);
    assert_eq!(alice.get("/v1/rules").await.json(), json!({"data": []}));
    assert_eq!(
        alice.delete("alice-gale").await.status,
        StatusCode::NOT_FOUND
    );
    // The id of a deleted rule is not reused.
    let again = alice.post(&gale()).await;
    assert_eq!(again.status, StatusCode::CONFLICT);
}

#[sqlx::test(migrations = "../../migrations")]
async fn metric_of_a_rule_that_worked_cannot_change(pool: PgPool) {
    let Setup { storage, alice, .. } = setup(pool).await;
    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    let mut definition = gale()["definition"].clone();
    definition["metric"] = json!("temperature");
    let patch = json!({"definition": definition});

    let set = storage.rules().await.expect("rules");
    storage
        .commit_rule_changes(&[], &set.rules)
        .await
        .expect("applied");
    let rejected = alice.patch("alice-gale", &patch).await;
    assert_eq!(rejected.status, StatusCode::CONFLICT);
    assert_eq!(
        rejected.json()["error"],
        "rule alice-gale: metric cannot be changed"
    );
    let rule = alice.get("/v1/rules/alice-gale").await.json();
    assert_eq!(rule["definition"]["metric"], "wind_speed");
}

#[sqlx::test(migrations = "../../migrations")]
async fn window_rule_keeps_its_aggregate_but_not_its_length(pool: PgPool) {
    let Setup { storage, alice, .. } = setup(pool).await;
    let rain = heavy_rain("threshold", json!(20.0));
    let created = alice.post(&rain).await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.json()["definition"], rain["definition"]);
    let set = storage.rules().await.expect("rules");
    let applied = storage.commit_rule_changes(&[], &set.rules).await;
    applied.expect("applied");

    let patch = |field: &str, value: Value| {
        let definition = heavy_rain(field, value)["definition"].clone();
        json!({"definition": definition})
    };
    let longer = patch("window_secs", json!(43_200));
    let answer = alice.patch("alice-rain", &longer).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.json()["definition"]["window_secs"], 43_200);
    let threshold = gale()["definition"].clone();
    for (patch, field) in [
        (patch("aggregate", json!("max")), "aggregate"),
        (json!({"definition": threshold}), "kind"),
    ] {
        let answer = alice.patch("alice-rain", &patch).await;
        assert_eq!(answer.status, StatusCode::CONFLICT);
        assert_eq!(
            answer.json()["error"],
            format!("rule alice-rain: {field} cannot be changed")
        );
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn events_of_a_window_rule_say_what_was_counted(pool: PgPool) {
    let Setup { storage, alice, .. } = setup(pool).await;
    let event = Event {
        metric: Metric::Precipitation1h,
        window: Some(Window {
            aggregate: WindowAggregate::Sum,
            secs: 21_600,
        }),
        ..started("alice-rain", 0)
    };
    let written = storage.write_events(&[event]).await;
    written.expect("event");
    let body = alice.get("/v1/events").await.json();
    let item = &body["data"][0];
    assert_eq!(item["metric"], "precipitation_1h");
    assert_eq!(item["aggregate"], "sum");
    assert_eq!(item["window_secs"], 21_600);
}

#[sqlx::test(migrations = "../../migrations")]
async fn bad_requests_are_explained_and_save_nothing(pool: PgPool) {
    let Setup { alice, .. } = setup(pool).await;
    let definition = |field: &str, value: Value| {
        let mut body = gale();
        body["definition"][field] = value;
        body
    };
    let cases = [
        (with(gale(), "slug", json!("Gale")), "invalid slug"),
        (with(gale(), "slug", json!("")), "invalid slug"),
        (with(gale(), "slug", json!("s".repeat(41))), "invalid slug"),
        (with(gale(), "name", json!("  ")), "`name`"),
        (with(gale(), "name", json!("a\u{0}b")), "`name`"),
        (with(gale(), "name", json!("я".repeat(101))), "`name`"),
        (
            with(gale(), "description", json!("a\u{0}")),
            "`description`",
        ),
        (with(gale(), "id", json!("bob-gale")), "unknown field `id`"),
        (with(gale(), "owner", json!("bob")), "unknown field `owner`"),
        (definition("metric", json!("wind")), "unknown metric"),
        (definition("metric", json!("wind_direction")), "definition"),
        (definition("hysteresis", json!(-1.0)), "hysteresis"),
        (definition("hysteresis", json!(500.0)), "definition"),
        (definition("threshold", json!(1e60)), "threshold"),
        (definition("treshold", json!(1.0)), "unknown field"),
        (definition("stations", json!([])), "stations"),
        (definition("stations", json!(["a/#"])), "a/#"),
        (definition("kind", json!("median")), "median"),
        (definition("window_secs", json!(3600)), "unknown field"),
        (heavy_rain("window_secs", json!(5400)), "window_secs"),
        (heavy_rain("window_secs", json!(90_000)), "window_secs"),
        (heavy_rain("aggregate", json!("median")), "median"),
        (heavy_rain("metric", json!("wind_speed")), "sum"),
        (heavy_rain("histeresis", json!(1.0)), "unknown field"),
    ];
    for (body, expected) in cases {
        let answer = alice.post(&body).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{body}");
        let error = answer.json()["error"].to_string();
        assert!(error.contains(expected), "{expected:?} in {error}");
    }
    assert_eq!(alice.get("/v1/rules").await.json(), json!({"data": []}));

    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    let before = alice.get("/v1/rules/alice-gale").await;
    for patch in [
        json!({"name": null}),
        json!({"enabled": null}),
        json!({"definition": null}),
        json!({"slug": "storm"}),
        json!({"name": ""}),
        json!({"definition": {"threshold": 1.0}}),
    ] {
        let answer = alice.patch("alice-gale", &patch).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{patch}");
    }
    assert_eq!(alice.get("/v1/rules/alice-gale").await, before);

    let mut huge = gale();
    huge["definition"]["stations"] = json!(vec!["msc-0000000"; 10_000]);
    for answer in [
        alice.post(&huge).await,
        alice.patch("alice-gale", &huge).await,
    ] {
        assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(answer.json()["error"].is_string());
    }
    // A body without `Content-Type: application/json`.
    for (method, uri) in [
        (Method::POST, "/v1/rules"),
        (Method::PATCH, "/v1/rules/alice-gale"),
    ] {
        let answer = alice.send(method, uri, None).await;
        assert_eq!(answer.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert!(answer.json()["error"].is_string());
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn number_of_rules_is_limited_per_user(pool: PgPool) {
    let Setup { alice, bob, .. } = setup(pool).await;
    let rule = |i: i64| with(gale(), "slug", json!(format!("r{i}")));
    // Simultaneously: the limit check must not let an extra one through.
    let requests: Vec<_> = (0..MAX_RULES_PER_USER + 3)
        .map(|i| {
            let (alice, body) = (alice.clone(), rule(i));
            tokio::spawn(async move { alice.post(&body).await.status })
        })
        .collect();
    let mut rejected = 0;
    for request in requests {
        match request.await.expect("no panic") {
            StatusCode::CREATED => {}
            StatusCode::CONFLICT => rejected += 1,
            status => panic!("unexpected status {status}"),
        }
    }
    assert_eq!(rejected, 3);
    let mine = ids(&alice.get("/v1/rules").await);
    assert_eq!(
        i64::try_from(mine.len()).expect("small"),
        MAX_RULES_PER_USER
    );

    assert_eq!(bob.post(&rule(0)).await.status, StatusCode::CREATED);
    // A deleted rule frees its place but not its id.
    assert_eq!(alice.delete(&mine[0]).await.status, StatusCode::NO_CONTENT);
    assert_eq!(alice.post(&rule(100)).await.status, StatusCode::CREATED);
}

/// The definition was spoiled by an edit past the API: the owner sees why the rule is silent.
#[sqlx::test(migrations = "../../migrations")]
async fn broken_definition_is_reported_and_can_be_replaced(pool: PgPool) {
    let Setup { alice, .. } = setup(pool.clone()).await;
    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    sqlx::query(
        "UPDATE rule SET definition = definition || '{\"treshold\": 1}' WHERE id = 'alice-gale'",
    )
    .execute(&pool)
    .await
    .expect("broken by hand");
    let rule = alice.get("/v1/rules").await.json()["data"][0].clone();
    assert_eq!(rule["definition"], Value::Null);
    assert!(
        rule["error"]
            .as_str()
            .is_some_and(|e| e.contains("treshold"))
    );

    let fixed = json!({"definition": gale()["definition"]});
    let rule = alice.patch("alice-gale", &fixed).await.json();
    assert_eq!(rule["error"], Value::Null);
    assert_eq!(rule["definition"]["threshold"], 20.5);
}

/// Someone else's transaction holds the row (a manual edit): a quick refusal instead of a queue of
/// waiting requests that would take all database connections.
#[sqlx::test(migrations = "../../migrations")]
async fn locked_rule_is_refused_quickly(pool: PgPool) {
    let Setup { alice, .. } = setup(pool.clone()).await;
    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    let mut manual = pool.begin().await.expect("begin");
    sqlx::query("UPDATE rule SET name = 'x' WHERE id = 'alice-gale'")
        .execute(&mut *manual)
        .await
        .expect("locked");

    let patch = json!({"enabled": false});
    for (method, body) in [(Method::PATCH, Some(&patch)), (Method::DELETE, None)] {
        let request = alice.send(method, "/v1/rules/alice-gale", body);
        let answer = tokio::time::timeout(Duration::from_secs(2), request)
            .await
            .expect("does not wait for the other transaction");
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(answer.headers[header::RETRY_AFTER], "1");
        assert!(answer.json()["error"].is_string());
    }

    manual.rollback().await.expect("rollback");
    let answer = alice.patch("alice-gale", &patch).await;
    assert_eq!(answer.status, StatusCode::OK);
}

#[tokio::test]
async fn without_a_database_rules_are_unavailable() {
    let app = router(None);
    let key = ApiKey::generate().expect("os randomness");
    let client = Client::new(&app, &key);
    for uri in ["/v1/rules", "/v1/events"] {
        let status = client.get(uri).await.status;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}");
    }
    let status = Client::anonymous(&app).get("/v1/rules").await.status;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// The whole path: a rule created through the API is checked at once, without waiting for the
/// timer, and is closed after it is deleted.
#[sqlx::test(migrations = "../../migrations")]
async fn saved_rule_works_at_once(pool: PgPool) {
    let storage = Storage::from_pool(pool);
    let key = add_user(&storage, "alice").await;
    let (batch_tx, batch_rx) = mpsc::channel(4);
    let (written_tx, mut written) = mpsc::channel(64);
    let (handle, queries) = query_channel(16);
    tokio::spawn(ventus_processor::run(
        HotState::default(),
        RuleEngine::default(),
        batch_rx,
        queries,
        Outputs {
            storage: Some(written_tx),
            ..Outputs::default()
        },
        tokio::sync::watch::channel(false).1,
    ));
    let (reloader, requests) = reload_channel();
    let (_stop, shutdown) = watch::channel(false);
    tokio::spawn(run_reloader(
        storage.clone(),
        handle.clone(),
        RuleSet::default(),
        Duration::from_secs(3600),
        requests,
        shutdown,
    ));
    let app = ventus_api::router(
        handle,
        ventus_monitor::query_channel().0,
        Some(storage),
        reloader,
        common::no_limits(),
    );
    let alice = Client::new(&app, &key);

    assert_eq!(alice.post(&gale()).await.status, StatusCode::CREATED);
    let now = Utc::now();
    let batch = Batch {
        stations: vec![station("a")],
        observations: vec![Observation {
            station: StationId::new("msc", "a"),
            source: Source::MscSwob,
            observed_at: now,
            fetched_at: now,
            metrics: Metrics {
                wind_speed: Some(30.0),
                ..Metrics::default()
            },
        }],
        ..Batch::new(Source::MscSwob)
    };
    batch_tx.send(batch).await.expect("processor running");
    let mut next_events = async || loop {
        match tokio::time::timeout(Duration::from_secs(5), written.recv()).await {
            Ok(Some(Write::Events(events))) => return events,
            Ok(Some(Write::RuleChanges(c))) if !c.closed.is_empty() => return c.closed,
            Ok(Some(_)) => {}
            other => panic!("no events: {other:?}"),
        }
    };
    let events = next_events().await;
    let of_alice: Vec<&Event> = events
        .iter()
        .filter(|e| e.rule.owner() == Some("alice"))
        .collect();
    assert_eq!(of_alice.len(), 1);
    assert_eq!(of_alice[0].rule.as_str(), "alice-gale");
    assert_eq!(of_alice[0].transition, Transition::Started);

    let deleted = alice.delete("alice-gale").await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let closed = next_events().await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].rule.as_str(), "alice-gale");
    assert_eq!(closed[0].cause, Cause::RuleDisabled);
}
