//! HTTP tests of the API: the real router and processor, no network (`tower::ServiceExt::oneshot`).

#![allow(clippy::expect_used)]

mod common;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use tokio::sync::mpsc;
use tower::ServiceExt;
use ventus_core::{Batch, Metrics, Observation, Source, StationAliases, StationId, StationInfo};
use ventus_processor::{HotState, Outputs, query_channel, reload_channel};

use common::get;

fn station(id: &str) -> StationInfo {
    StationInfo {
        id: StationId::new("msc", id),
        source: Source::MscSwob,
        name: format!("Station {id}"),
        lat: 53.89,
        lon: -122.67,
        elevation: Some(680.4),
        aliases: StationAliases::default(),
    }
}

fn observation(id: &str, observed_at: DateTime<Utc>, temperature: f32) -> Observation {
    Observation {
        station: StationId::new("msc", id),
        source: Source::MscSwob,
        observed_at,
        fetched_at: observed_at + Duration::seconds(30),
        metrics: Metrics {
            temperature: Some(temperature),
            wind_speed: Some(8.5),
            ..Metrics::default()
        },
    }
}

/// A router on top of a running processor with the given observations.
async fn app_with(observations: Vec<(&str, DateTime<Utc>, f32)>) -> Router {
    let (batch_tx, batch_rx) = mpsc::channel(4);
    let (handle, queries) = query_channel(16);
    tokio::spawn(ventus_processor::run(
        HotState::default(),
        ventus_processor::RuleEngine::default(),
        batch_rx,
        queries,
        Outputs::default(),
        tokio::sync::watch::channel(false).1,
    ));
    if !observations.is_empty() {
        let batch = Batch {
            stations: observations.iter().map(|(id, _, _)| station(id)).collect(),
            observations: observations
                .iter()
                .map(|(id, at, t)| observation(id, *at, *t))
                .collect(),
            ..Batch::new(Source::MscSwob)
        };
        batch_tx.send(batch).await.expect("processor running");
    }
    // The processor runs while the batch channel is open.
    tokio::spawn(async move { batch_tx.closed().await });
    ventus_api::router(
        handle,
        ventus_monitor::query_channel().0,
        None,
        reload_channel().0,
        common::no_limits(),
    )
}

#[tokio::test]
async fn current_one_returns_flat_observation_in_si() {
    let now = Utc::now();
    let app = app_with(vec![("1096453", now, 1.7)]).await;
    let (status, body) = get(&app, "/v1/current/msc-1096453").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["station"], "msc-1096453");
    assert_eq!(body["name"], "Station 1096453");
    assert_eq!(body["source"], "msc-swob");
    assert!((body["temperature"].as_f64().expect("number") - 1.7).abs() < 1e-6);
    assert!((body["wind_speed"].as_f64().expect("number") - 8.5).abs() < 1e-6);
    // A missing value is an explicit null, not an omitted field.
    assert!(body.get("pressure_msl").is_some_and(Value::is_null));
    assert!(
        body["observed_at"]
            .as_str()
            .is_some_and(|s| s.ends_with('Z'))
    );
    assert!(body["fetched_at"].is_string());
}

#[tokio::test]
async fn current_one_unknown_station_is_404() {
    let app = app_with(vec![]).await;
    let (status, body) = get(&app, "/v1/current/msc-nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("msc-nope"))
    );
}

#[tokio::test]
async fn current_many_returns_found_and_missing() {
    let now = Utc::now();
    let app = app_with(vec![("b", now, 2.0), ("a", now, 1.0), ("c", now, 3.0)]).await;
    let (status, body) = get(&app, "/v1/current?stations=msc-b,%20msc-a,,msc-zzz,msc-a").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(stations_of(&body), ["msc-a", "msc-b"]);
    assert_eq!(body["missing"], serde_json::json!(["msc-zzz"]));
    // A list is not a page: there is no cursor.
    assert_eq!(body["next_after"], Value::Null);
    assert_eq!(body["has_more"], false);
}

/// Without `limit`, 100 stations; with `limit=1`, one.
#[tokio::test]
async fn current_many_pages_by_100_by_default() {
    let now = Utc::now();
    let ids: Vec<String> = (0..101).map(|i| format!("s{i:03}")).collect();
    let app = app_with(ids.iter().map(|id| (id.as_str(), now, 1.0)).collect()).await;

    let (status, body) = get(&app, "/v1/current").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stations_of(&body).len(), 100);
    assert_eq!(body["next_after"], "msc-s099");
    assert_eq!(body["has_more"], true);

    let (status, body) = get(&app, "/v1/current?after=msc-s099").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stations_of(&body), ["msc-s100"]);
    assert_eq!(body["has_more"], false);

    let (status, body) = get(&app, "/v1/current?limit=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stations_of(&body), ["msc-s000"]);
    assert_eq!(body["next_after"], "msc-s000");
    assert_eq!(body["has_more"], true);
}

fn stations_of(body: &Value) -> Vec<&str> {
    body["data"]
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|o| o["station"].as_str())
        .collect()
}

/// Without `stations`, pages by ascending id: the loop `after = next_after` while `has_more` goes
/// through the network exactly once.
#[tokio::test]
async fn current_many_without_filter_is_paged() {
    let now = Utc::now();
    let ids = ["e", "b", "a", "d", "c"];
    let app = app_with(ids.iter().map(|id| (*id, now, 1.0)).collect()).await;

    let (status, body) = get(&app, "/v1/current").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        stations_of(&body),
        ["msc-a", "msc-b", "msc-c", "msc-d", "msc-e"]
    );
    assert_eq!(body["next_after"], "msc-e");
    assert_eq!(body["has_more"], false);
    assert_eq!(body["missing"], serde_json::json!([]));

    let mut seen = Vec::new();
    let mut uri = "/v1/current?limit=2".to_owned();
    loop {
        let (status, body) = get(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        seen.extend(stations_of(&body).into_iter().map(str::to_owned));
        if body["has_more"] == false {
            break;
        }
        let next = body["next_after"].as_str().expect("cursor");
        uri = format!("/v1/current?limit=2&after={next}");
    }
    assert_eq!(seen, ["msc-a", "msc-b", "msc-c", "msc-d", "msc-e"]);

    // After the last one there is an empty page and the cursor stays: polling can go on.
    let (status, body) = get(&app, "/v1/current?after=msc-e").await;
    assert_eq!(status, StatusCode::OK);
    assert!(stations_of(&body).is_empty());
    assert_eq!(body["next_after"], "msc-e");
    assert_eq!(body["has_more"], false);
}

#[tokio::test]
async fn current_many_without_stations_and_cursor_has_no_cursor() {
    let (status, body) = get(&app_with(vec![]).await, "/v1/current").await;
    assert_eq!(status, StatusCode::OK);
    assert!(stations_of(&body).is_empty());
    assert_eq!(body["next_after"], Value::Null);
    assert_eq!(body["has_more"], false);
}

#[tokio::test]
async fn current_many_rejects_empty_and_too_long_lists() {
    let app = app_with(vec![]).await;
    let (status, _) = get(&app, "/v1/current?stations=,%20,").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let full: Vec<String> = (0..1000).map(|i| format!("msc-{i}")).collect();
    let (status, body) = get(&app, &format!("/v1/current?stations={}", full.join(","))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["missing"].as_array().map(Vec::len), Some(1000));

    let long: Vec<String> = (0..1001).map(|i| format!("msc-{i}")).collect();
    let (status, body) = get(&app, &format!("/v1/current?stations={}", long.join(","))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().is_some_and(|e| e.contains("1001")));
}

#[tokio::test]
async fn current_many_rejects_bad_pages() {
    let app = app_with(vec![]).await;
    for uri in [
        "/v1/current?limit=0",
        "/v1/current?limit=1001",
        "/v1/current?limit=x",
        "/v1/current?after=",
        "/v1/current?stations=msc-a&after=msc-a",
        "/v1/current?stations=msc-a&limit=10",
    ] {
        let (status, body) = get(&app, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
    let (status, _) = get(&app, "/v1/current?limit=1000").await;
    assert_eq!(status, StatusCode::OK);
}

/// A request parsing error is a [`ventus_api::ErrorBody`] too, not a text (`get` checks the type).
#[tokio::test]
async fn malformed_requests_have_the_common_error_body() {
    for uri in ["/v1/current?stations=a&stations=b", "/v1/current/%FF"] {
        let (status, body) = get(&app_with(vec![]).await, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
    // An unknown path and method also get the body `{"error": ...}` and not axum's empty response.
    for uri in ["/v1/nope", "/v1/current/", "/v1/current/a/b"] {
        let (status, body) = get(&app_with(vec![]).await, uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
    for (method, uri, allowed) in [
        (Method::PUT, "/v1/current", "GET,HEAD"),
        (Method::PUT, "/v1/rules", "GET,HEAD,POST"),
        (Method::POST, "/v1/rules/a-b", "GET,HEAD,PATCH,DELETE"),
    ] {
        let (status, allow, body) = send(method, uri).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{uri}");
        assert_eq!(allow.as_deref(), Some(allowed), "{uri}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
    // And for every path of the OpenAPI document: a route added after the 405 handler would give an
    // empty response here. None of them has `PUT`.
    let (_, openapi) = get(&app_with(vec![]).await, "/openapi.json").await;
    let paths = openapi["paths"].as_object().expect("paths");
    for (path, item) in paths {
        assert!(item.get("put").is_none(), "{path}");
        let uri = path.replace("{station}", "msc-a").replace("{id}", "a-b");
        let (status, allow, body) = send(Method::PUT, &uri).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{uri}");
        assert!(allow.is_some(), "{uri}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
}

/// A request without a body: status, the `Allow` header and the body as JSON.
async fn send(method: Method, uri: &str) -> (StatusCode, Option<String>, Value) {
    let response = app_with(vec![])
        .await
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .expect("valid request"),
        )
        .await
        .expect("router never fails");
    let status = response.status();
    let allow = response
        .headers()
        .get(header::ALLOW)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body readable");
    let body = serde_json::from_slice(&body).expect("json body");
    (status, allow, body)
}

#[tokio::test]
async fn healthz_reflects_data_freshness() {
    let (status, body) = get(&app_with(vec![]).await, "/healthz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "no_data");

    let fresh = Utc::now() - Duration::minutes(2);
    let (status, body) = get(&app_with(vec![("a", fresh, 1.0)]).await, "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["stations"], 1);
    assert_eq!(body["catching_up"], false);

    let old = Utc::now() - Duration::minutes(20);
    let (status, body) = get(&app_with(vec![("a", old, 1.0)]).await, "/healthz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "stale");
}

#[tokio::test]
async fn openapi_describes_all_endpoints_and_units() {
    let (status, body) = get(&app_with(vec![]).await, "/openapi.json").await;
    assert_eq!(status, StatusCode::OK);
    // Comes from `license` in Cargo.toml.
    assert_eq!(body["info"]["license"]["identifier"], "MIT OR Apache-2.0");
    for path in [
        "/v1/current",
        "/v1/current/{station}",
        "/v1/history/{station}",
        "/v1/events",
        "/v1/rules",
        "/v1/rules/{id}",
        "/v1/logout",
        "/healthz",
    ] {
        assert!(body["paths"].get(path).is_some(), "missing path {path}");
    }
    for (path, method) in [("/v1/rules", "post"), ("/v1/rules/{id}", "patch")] {
        for status in ["413", "415"] {
            let response = &body["paths"][path][method]["responses"][status];
            assert!(response.is_object(), "{method} {path}: {status}");
        }
    }
    let key = &body["components"]["securitySchemes"]["api_key"];
    assert_eq!(
        (&key["type"], &key["scheme"]),
        (&"http".into(), &"bearer".into())
    );
    let security = |path: &str| body["paths"][path]["get"]["security"].clone();
    assert_eq!(security("/v1/rules"), serde_json::json!([{"api_key": []}]));
    // `allOf` adds `kind`: a ban on unknown fields in `ThresholdDefinition` itself would make any
    // rule invalid.
    for kind in ["ThresholdDefinition", "WindowDefinition"] {
        let definition = &body["components"]["schemas"][kind];
        assert!(definition["properties"]["metric"].is_object(), "{kind}");
        assert!(definition.get("additionalProperties").is_none(), "{kind}");
    }
    // Events are served without a key too.
    assert_eq!(
        security("/v1/events"),
        serde_json::json!([{}, {"api_key": []}])
    );
    // A key is not needed, but gives a higher limit.
    assert_eq!(security("/v1/current"), security("/v1/events"));
    assert!(security("/healthz").is_null());
    for path in ["/v1/current", "/v1/rules", "/v1/history/{station}"] {
        let responses = &body["paths"][path]["get"]["responses"];
        assert!(responses["401"].is_object(), "{path}");
        assert!(
            responses["429"]["headers"]["Retry-After"].is_object(),
            "{path}"
        );
    }
    for (list, fields) in [
        (
            "EventList",
            &["data", "next_after", "has_more", "expired"][..],
        ),
        (
            "CurrentList",
            &["data", "missing", "next_after", "has_more"][..],
        ),
    ] {
        let properties = &body["components"]["schemas"][list]["properties"];
        for field in fields {
            assert!(
                properties.get(field).is_some(),
                "{list}.{field}: {properties}"
            );
        }
    }
    let event = &body["components"]["schemas"]["EventItem"]["properties"];
    for field in [
        "id",
        "observed_at",
        "fetched_at",
        "source",
        "value",
        "threshold",
    ] {
        assert!(event.get(field).is_some(), "EventItem.{field}: {event}");
    }
    let wind = &body["components"]["schemas"]["CurrentObservation"]["properties"]["wind_speed"];
    assert!(
        wind["description"]
            .as_str()
            .is_some_and(|d| d.contains("m/s")),
        "units must be documented: {wind}"
    );
    let schemas = &body["components"]["schemas"];
    let agg = &schemas["History_AggregatePoint"]["properties"]["data"]["items"]["properties"];
    assert!(
        agg["temperature_avg"]["description"]
            .as_str()
            .is_some_and(|d| d.contains("°C")),
        "history schemas must be published with units: {agg}"
    );
    // Every field of an aggregate has a description (with the unit in it), not only the first one
    // in a group.
    let fields = agg.as_object().map(|m| m.len()).unwrap_or_default();
    assert!(fields > 20, "{agg}");
    for (name, field) in agg.as_object().into_iter().flatten() {
        assert!(
            field["description"].as_str().is_some_and(|d| !d.is_empty()),
            "AggregatePoint.{name} has no description: {field}"
        );
    }
    assert!(schemas["History_RawPoint"].is_object());

    // The 503 of /healthz comes with two bodies: both are described.
    let unavailable = serde_json::to_string(&schemas["HealthUnavailable"]).unwrap_or_default();
    assert!(
        unavailable.contains("oneOf")
            && unavailable.contains("#/components/schemas/Health\"")
            && unavailable.contains("#/components/schemas/ErrorBody"),
        "healthz 503 must document both bodies: {unavailable}"
    );
}

#[tokio::test]
async fn history_without_database_is_503() {
    let (status, body) = get(&app_with(vec![]).await, "/v1/history/msc-a").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body["error"].is_string());
}
