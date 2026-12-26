//! `GET /v1/events` against Postgres + TimescaleDB from docker compose. `#[sqlx::test]` creates a
//! separate database for each test and applies the migrations.

#![allow(clippy::expect_used)]

mod common;

use axum::Router;
use axum::http::StatusCode;
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::{NoContext, Timestamp, Uuid};
use ventus_core::{Cause, Event, Metric, RuleId, Source, StationId, Transition, Trigger};
use ventus_storage::Storage;

use common::{day_start, get, router, station, ts};

fn event(station: &str, rule: &str, transition: Transition, minute: i64) -> Event {
    Event {
        id: Uuid::now_v7(),
        rule: RuleId::new(rule).expect("valid rule id"),
        station: StationId::new("msc", station),
        transition,
        observed_at: day_start() + TimeDelta::minutes(minute),
        metric: Metric::Temperature,
        window: None,
        cause: Cause::Threshold(Trigger {
            value: -0.4,
            previous_value: Some(0.3),
            threshold: 0.0,
            fetched_at: day_start() + TimeDelta::minutes(minute) + TimeDelta::seconds(31),
            source: Source::MscSwob,
        }),
    }
}

/// Stations `msc-a`, `msc-b` and `msc-quiet` (without events); 5 events in turn on `a` and `b`, the
/// last one of the rule `gust`. Returns the events in the order of creation.
async fn seed(pool: PgPool) -> (Router, Vec<Event>) {
    let storage = Storage::from_pool(pool);
    storage
        .write(&[station("a"), station("b"), station("quiet")], &[])
        .await
        .expect("stations");
    let events = vec![
        event("a", "frost", Transition::Started, 0),
        event("b", "frost", Transition::Started, 1),
        event("a", "frost", Transition::Ended, 2),
        event("b", "frost", Transition::Ended, 3),
        event("a", "gust", Transition::Started, 4),
    ];
    storage.write_events(&events).await.expect("events");
    (router(Some(storage)), events)
}

fn ids(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|e| e["id"].as_str().expect("id").to_owned())
        .collect()
}

fn ids_of(events: &[Event]) -> Vec<String> {
    events.iter().map(|e| e.id.to_string()).collect()
}

#[sqlx::test(migrations = "../../migrations")]
async fn event_is_flat_json_with_mqtt_id(pool: PgPool) {
    let (app, events) = seed(pool).await;
    let (status, body) = get(&app, "/v1/events?limit=1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"][0],
        json!({
            "id": events[0].id.to_string(), "station": "msc-a", "rule": "frost",
            "transition": "started", "reason": "threshold", "observed_at": ts(day_start()),
            "fetched_at": ts(day_start() + TimeDelta::seconds(31)), "source": "msc-swob",
            "metric": "temperature", "aggregate": null, "window_secs": null,
            "value": -0.4, "previous_value": 0.3, "threshold": 0.0
        })
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn event_of_disabled_rule_has_null_measurement(pool: PgPool) {
    let storage = Storage::from_pool(pool);
    storage.write(&[station("a")], &[]).await.expect("station");
    let closed = Event {
        cause: Cause::RuleDisabled,
        ..event("a", "frost", Transition::Ended, 0)
    };
    storage
        .write_events(std::slice::from_ref(&closed))
        .await
        .expect("event");
    let app = router(Some(storage));
    let (status, body) = get(&app, "/v1/events").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"][0],
        json!({
            "id": closed.id.to_string(), "station": "msc-a", "rule": "frost",
            "transition": "ended", "reason": "rule_disabled", "observed_at": ts(day_start()),
            "fetched_at": null, "source": null, "metric": "temperature",
            "aggregate": null, "window_secs": null, "value": null, "previous_value": null, "threshold": null
        })
    );
}

#[sqlx::test(migrations = "../../migrations")]
async fn pages_follow_next_after_while_has_more(pool: PgPool) {
    let (app, events) = seed(pool).await;

    // The consumer loop: `after = next_after` while `has_more`.
    let mut after: Option<String> = None;
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let uri = match &after {
            Some(a) => format!("/v1/events?limit=2&after={a}"),
            None => "/v1/events?limit=2".to_owned(),
        };
        let (status, page) = get(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        seen.extend(ids(&page));
        after = page["next_after"].as_str().map(str::to_owned);
        pages += 1;
        if !page["has_more"].as_bool().expect("has_more") {
            break;
        }
    }
    assert_eq!(seen, ids_of(&events));
    assert_eq!(pages, 3);
    // Caught up: the cursor is the last event; there are no new ones, so an empty page with the
    // same cursor.
    let last = events[4].id.to_string();
    assert_eq!(after.as_deref(), Some(last.as_str()));
    let (_, idle) = get(&app, &format!("/v1/events?after={last}")).await;
    assert!(ids(&idle).is_empty());
    assert_eq!(idle["next_after"], last.as_str());
    assert_eq!(idle["has_more"], false);

    // Exactly `limit` events until the end: there is no continuation.
    let (_, exact) = get(&app, &format!("/v1/events?limit=1&after={}", events[3].id)).await;
    assert_eq!(ids(&exact), ids_of(&events[4..]));
    assert_eq!(exact["next_after"], last.as_str());
    assert_eq!(exact["has_more"], false);
}

/// The retention is 90 days: whoever came back later learns that the history could be incomplete.
#[sqlx::test(migrations = "../../migrations")]
async fn old_cursor_is_told_about_expired_events(pool: PgPool) {
    let (app, events) = seed(pool).await;
    let cursor = |days: i64| {
        let at = Utc::now() - TimeDelta::days(days);
        let secs = u64::try_from(at.timestamp()).expect("after 1970");
        Uuid::new_v7(Timestamp::from_unix(NoContext, secs, 0))
    };
    let expired = async |query: String| {
        let (status, body) = get(&app, &format!("/v1/events?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["expired"].as_bool().expect("expired")
    };
    assert!(expired(format!("after={}", cursor(91))).await);
    assert!(!expired(format!("after={}", cursor(89))).await);
    assert!(expired(format!("from={}", ts(day_start() - TimeDelta::days(91)))).await);
    // The next page is from a fresh cursor.
    assert!(!expired(format!("after={}", events[0].id)).await);
    // The station has no events and never had any: there was nothing to delete.
    assert!(!expired(format!("after={}&station=msc-quiet", cursor(91))).await);
    assert!(!expired(String::new()).await);
}

/// Reading from the beginning: the first page already says "the history is incomplete", not only
/// the second one, which has a cursor.
#[sqlx::test(migrations = "../../migrations")]
async fn reading_from_the_start_is_expired_until_kept_history(pool: PgPool) {
    let storage = Storage::from_pool(pool.clone());
    let created = Utc::now() - TimeDelta::days(100);
    let old: Vec<Event> = ["frost", "gust"]
        .into_iter()
        .zip(0..)
        .map(|(rule, i)| {
            let secs = u64::try_from(created.timestamp()).expect("after 1970") + i;
            Event {
                id: Uuid::new_v7(Timestamp::from_unix(NoContext, secs, 0)),
                observed_at: created,
                ..event("quiet", rule, Transition::Started, 0)
            }
        })
        .collect();
    storage.write_events(&old).await.expect("events");
    let (app, _) = seed(pool).await;

    let mut pages = Vec::new();
    let mut after = String::new();
    for _ in 0..4 {
        let (_, page) = get(&app, &format!("/v1/events?limit=1{after}")).await;
        pages.push(page["expired"].as_bool().expect("expired"));
        after = format!("&after={}", page["next_after"].as_str().expect("cursor"));
    }
    // The third page is still from an old cursor: there could have been others between it and the
    // fresh event.
    assert_eq!(pages, [true, true, true, false]);
}

#[sqlx::test(migrations = "../../migrations")]
async fn filters_by_station_rule_and_period(pool: PgPool) {
    let (app, events) = seed(pool).await;

    let (_, a) = get(&app, "/v1/events?station=msc-a").await;
    assert_eq!(
        ids(&a),
        ids_of(&[events[0].clone(), events[2].clone(), events[4].clone()])
    );

    let (_, gust) = get(&app, "/v1/events?rule=gust").await;
    assert_eq!(ids(&gust), ids_of(&events[4..]));

    let uri = format!(
        "/v1/events?from={}&to={}",
        ts(day_start() + TimeDelta::minutes(1)),
        ts(day_start() + TimeDelta::minutes(3)),
    );
    let (_, period) = get(&app, &uri).await;
    assert_eq!(ids(&period), ids_of(&events[1..3]));

    // The station exists but has no events: an empty page, not a 404.
    let (status, quiet) = get(&app, "/v1/events?station=msc-quiet").await;
    assert_eq!(status, StatusCode::OK);
    assert!(ids(&quiet).is_empty());
    // There are no events at all and `after` is not given: no cursor.
    assert!(quiet["next_after"].is_null());
    assert_eq!(quiet["has_more"], false);
}

#[sqlx::test(migrations = "../../migrations")]
async fn unknown_station_is_404(pool: PgPool) {
    let (app, _) = seed(pool).await;
    let (status, body) = get(&app, "/v1/events?station=msc-zzz").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[sqlx::test(migrations = "../../migrations")]
async fn invalid_parameters_are_400(pool: PgPool) {
    let (app, _) = seed(pool).await;
    for uri in [
        "/v1/events?limit=0",
        "/v1/events?limit=1001",
        "/v1/events?limit=-1",
        "/v1/events?rule=Frost",
        "/v1/events?after=not-a-uuid",
        "/v1/events?from=2026-12-10T00:00:00Z&to=2026-12-10T00:00:00Z",
        "/v1/events?station=%00",
        "/v1/events?from=-9000-01-01T00:00:00Z",
    ] {
        let (status, body) = get(&app, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(body["error"].is_string(), "{uri}: {body}");
    }
}

#[tokio::test]
async fn without_database_is_503() {
    let app = router(None);
    let (status, body) = get(&app, "/v1/events").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}
