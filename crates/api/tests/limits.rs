//! Request limits over HTTP: who is counted, by what, and what the answer looks like.

#![allow(clippy::expect_used)]

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use chrono::TimeDelta;
use sqlx::PgPool;
use tower::ServiceExt;
use ventus_api::{ApiKey, Limits, rate_limiter, run_rate_limiter};
use ventus_core::UserName;
use ventus_processor::{query_channel, reload_channel};
use ventus_storage::Storage;

use common::no_limits;

const PROXY: &str = "127.0.0.1";

/// Allowances so small that during a test nothing refills: one request takes 10 s or longer.
fn limits() -> Limits {
    Limits {
        anonymous_per_minute: 2,
        user_per_minute: 6,
        trusted_proxies: vec![PROXY.parse().expect("valid address")],
    }
}

fn app(storage: Option<Storage>, limits: Limits) -> Router {
    let (limiter, questions) = rate_limiter(limits);
    tokio::spawn(run_rate_limiter(questions));
    ventus_api::router(
        query_channel(1).0,
        ventus_monitor::query_channel().0,
        storage,
        reload_channel().0,
        limiter,
    )
}

struct From<'a> {
    peer: &'a str,
    forwarded_for: Option<&'a str>,
    authorization: Option<String>,
}

fn from(peer: &str) -> From<'_> {
    From {
        peer,
        forwarded_for: None,
        authorization: None,
    }
}

fn with_key<'a>(peer: &'a str, key: &ApiKey) -> From<'a> {
    From {
        authorization: Some(format!("Bearer {}", key.reveal())),
        ..from(peer)
    }
}

async fn send(app: &Router, uri: &str, from: &From<'_>) -> axum::response::Response {
    let ip = from.peer.parse().expect("valid address");
    let mut request = Request::get(uri).extension(ConnectInfo(SocketAddr::new(ip, 40_000)));
    if let Some(address) = from.forwarded_for {
        request = request.header("X-Forwarded-For", address);
    }
    if let Some(authorization) = &from.authorization {
        request = request.header(header::AUTHORIZATION, authorization);
    }
    let request = request.body(Body::empty()).expect("valid request");
    app.clone().oneshot(request).await.expect("never fails")
}

async fn status(app: &Router, uri: &str, from: &From<'_>) -> StatusCode {
    send(app, uri, from).await.status()
}

/// Reaches the handler without a running processor: an invalid `limit` is refused there.
const CHEAP: &str = "/v1/current?limit=0";
const REACHED: StatusCode = StatusCode::BAD_REQUEST;
const REFUSED: StatusCode = StatusCode::TOO_MANY_REQUESTS;

async fn new_key(storage: &Storage, name: &str) -> ApiKey {
    let user = UserName::new(name).expect("valid name");
    storage.add_user(&user).await.expect("user");
    let key = ApiKey::generate().expect("os randomness");
    let issued = storage
        .add_key(&user, &key.hash(), TimeDelta::days(1))
        .await;
    issued.expect("key").expect("user exists");
    key
}

#[tokio::test]
async fn an_address_is_limited_and_told_when_to_come_back() {
    let app = app(None, limits());
    let one = from("203.0.113.1");
    for _ in 0..2 {
        assert_eq!(status(&app, CHEAP, &one).await, REACHED);
    }
    let refused = send(&app, CHEAP, &one).await;
    assert_eq!(refused.status(), REFUSED);
    let wait: u64 = refused.headers()[header::RETRY_AFTER]
        .to_str()
        .expect("text")
        .parse()
        .expect("whole seconds");
    assert!((28..=30).contains(&wait), "{wait}");
    assert_eq!(refused.headers()[header::CACHE_CONTROL], "no-store");
    let body = to_bytes(refused.into_body(), 1024).await.expect("body");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("too many"))
    );

    assert_eq!(status(&app, CHEAP, &from("203.0.113.2")).await, REACHED);
    // Needed by monitoring and by whoever wants to learn about the limit.
    for uri in ["/healthz", "/openapi.json"] {
        for _ in 0..3 {
            assert_ne!(status(&app, uri, &one).await, REFUSED, "{uri}");
        }
    }
}

#[tokio::test]
async fn clients_behind_the_proxy_are_told_apart() {
    let app = app(None, limits());
    let via = |peer, address| From {
        forwarded_for: Some(address),
        ..from(peer)
    };
    for _ in 0..2 {
        status(&app, CHEAP, &via(PROXY, "203.0.113.1")).await;
    }
    let same = via(PROXY, "198.51.100.9, 203.0.113.1");
    assert_eq!(status(&app, CHEAP, &same).await, REFUSED, "made up address");
    let other = via(PROXY, "203.0.113.2");
    assert_eq!(status(&app, CHEAP, &other).await, REACHED);
    // Past the proxy the header means nothing.
    let direct = via("203.0.113.1", "203.0.113.3");
    assert_eq!(status(&app, CHEAP, &direct).await, REFUSED);
}

#[sqlx::test(migrations = "../../migrations")]
async fn a_user_has_one_allowance_for_all_keys_and_addresses(pool: PgPool) {
    let storage = Storage::from_pool(pool);
    let (first, second) = (
        new_key(&storage, "alice").await,
        new_key(&storage, "alice").await,
    );
    let bob = new_key(&storage, "bob").await;
    let app = app(Some(storage), limits());
    let home = "203.0.113.1";
    for _ in 0..2 {
        assert_eq!(status(&app, CHEAP, &from(home)).await, REACHED);
    }
    assert_eq!(status(&app, CHEAP, &from(home)).await, REFUSED);
    // History costs 5 of 6. The station does not exist, but the request has reached the database.
    let history = "/v1/history/msc-none";
    let answer = status(&app, history, &with_key(home, &first)).await;
    assert_eq!(answer, StatusCode::NOT_FOUND);
    let away = with_key("203.0.113.2", &second);
    assert_eq!(status(&app, CHEAP, &away).await, REACHED);
    assert_eq!(status(&app, CHEAP, &away).await, REFUSED);
    assert_eq!(status(&app, CHEAP, &with_key(home, &bob)).await, REACHED);
}

#[sqlx::test(migrations = "../../migrations")]
async fn wrong_keys_are_counted_apart(pool: PgPool) {
    let storage = Storage::from_pool(pool);
    let good = new_key(&storage, "alice").await;
    let app = app(Some(storage), limits());
    let home = "203.0.113.1";
    let malformed = From {
        authorization: Some("Bearer nonsense".into()),
        ..from(home)
    };
    let unknown = with_key(home, &ApiKey::generate().expect("os randomness"));
    // Also where a key is not needed: with a typo in the key one would get the low limit and not
    // know why.
    assert_eq!(
        status(&app, CHEAP, &malformed).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(status(&app, CHEAP, &with_key(home, &good)).await, REACHED);
    assert_eq!(
        status(&app, CHEAP, &unknown).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(status(&app, CHEAP, &unknown).await, REFUSED);
    assert_eq!(status(&app, CHEAP, &malformed).await, REFUSED);
    // Now the database is not asked about any key from here.
    assert_eq!(status(&app, CHEAP, &with_key(home, &good)).await, REFUSED);
    let elsewhere = with_key("203.0.113.2", &good);
    assert_eq!(status(&app, CHEAP, &elsewhere).await, REACHED);
    assert_eq!(status(&app, CHEAP, &from(home)).await, REACHED, "no key");
}

/// Many wrong keys at the same moment: nearly all are refused without asking the database.
#[sqlx::test(migrations = "../../migrations")]
async fn a_flood_of_wrong_keys_stays_within_the_limit(pool: PgPool) {
    let app = app(Some(Storage::from_pool(pool)), limits());
    let requests: Vec<_> = (0..50)
        .map(|_| {
            let app = app.clone();
            tokio::spawn(async move {
                let key = ApiKey::generate().expect("os randomness");
                status(&app, CHEAP, &with_key("203.0.113.1", &key)).await
            })
        })
        .collect();
    let mut unauthorized = 0;
    for request in requests {
        let status = request.await.expect("no panic");
        if status == StatusCode::UNAUTHORIZED {
            unauthorized += 1;
        } else {
            assert_eq!(status, REFUSED);
        }
    }
    assert_eq!(unauthorized, 2);
}

/// Closing the connection early neither saves the attempt nor frees the place in the queue to the
/// database while the query is still running.
#[sqlx::test(migrations = "../../migrations")]
async fn an_abandoned_wrong_key_is_counted(pool: PgPool) {
    let app = app(Some(Storage::from_pool(pool.clone())), limits());
    let home = "203.0.113.1";
    let mut slow = pool.begin().await.expect("transaction");
    sqlx::raw_sql("LOCK TABLE api_key IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *slow)
        .await
        .expect("locked");
    let wrong = || with_key(home, &ApiKey::generate().expect("os randomness"));
    let busy = || pool.size() as usize - pool.num_idle();
    for _ in 0..4 {
        let key = wrong();
        let request = status(&app, CHEAP, &key);
        let abandoned = tokio::time::timeout(Duration::from_millis(100), request).await;
        assert!(abandoned.is_err());
    }
    assert!(busy() <= 3, "the lock and two lookups, not {}", busy());
    slow.rollback().await.expect("unlocked");
    while busy() > 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(status(&app, CHEAP, &wrong()).await, REFUSED);
}

/// Whoever uses up the allowance with a stolen key does not keep its owner from revoking it.
#[sqlx::test(migrations = "../../migrations")]
async fn a_key_can_be_revoked_without_an_allowance(pool: PgPool) {
    let storage = Storage::from_pool(pool);
    let key = new_key(&storage, "alice").await;
    let app = app(Some(storage), limits());
    let alice = with_key("203.0.113.1", &key);
    for _ in 0..6 {
        assert_eq!(status(&app, CHEAP, &alice).await, REACHED);
    }
    assert_eq!(status(&app, CHEAP, &alice).await, REFUSED);
    let logout = Request::post("/v1/logout")
        .header(header::AUTHORIZATION, format!("Bearer {}", key.reveal()))
        .body(Body::empty())
        .expect("valid request");
    let answer = app.clone().oneshot(logout).await.expect("never fails");
    assert_eq!(answer.status(), StatusCode::NO_CONTENT);
    assert_eq!(status(&app, CHEAP, &alice).await, StatusCode::UNAUTHORIZED);
}

/// Current values are in memory: with the database down a key must not take them away.
#[sqlx::test(migrations = "../../migrations")]
async fn without_the_database_a_key_counts_as_the_address(pool: PgPool) {
    let storage = Storage::from_pool(pool.clone());
    let key = new_key(&storage, "alice").await;
    let app = app(Some(storage), limits());
    pool.close().await;
    let alice = with_key("203.0.113.1", &key);
    assert_eq!(status(&app, CHEAP, &alice).await, REACHED);
    let rules = status(&app, "/v1/rules", &alice).await;
    assert_eq!(rules, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(status(&app, CHEAP, &alice).await, REFUSED);
}

#[tokio::test]
async fn limits_can_be_switched_off() {
    // No task with the counters: with the limits off nobody asks it.
    let app = ventus_api::router(
        query_channel(1).0,
        ventus_monitor::query_channel().0,
        None,
        reload_channel().0,
        no_limits(),
    );
    for _ in 0..100 {
        assert_eq!(status(&app, CHEAP, &from("203.0.113.1")).await, REACHED);
    }
}

/// The real server: the address of the client comes from the connection.
#[tokio::test]
async fn the_server_counts_by_the_address_of_the_connection() {
    let listener = tokio::net::TcpListener::bind((PROXY, 0))
        .await
        .expect("free port");
    let address = listener.local_addr().expect("bound");
    tokio::spawn(ventus_api::serve(
        listener,
        query_channel(1).0,
        ventus_monitor::query_channel().0,
        None,
        reload_channel().0,
        limits(),
        std::future::pending(),
    ));
    let answers = tokio::task::spawn_blocking(move || {
        let ask = |client: &str| {
            use std::io::{Read, Write};
            let mut stream = std::net::TcpStream::connect(address).expect("connects");
            write!(
                stream,
                "GET {CHEAP} HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: {client}\r\n\
                 Connection: close\r\n\r\n"
            )
            .expect("sends");
            let mut answer = String::new();
            stream.read_to_string(&mut answer).expect("answers");
            answer.split(' ').nth(1).expect("status").to_owned()
        };
        ["203.0.113.1", "203.0.113.1", "203.0.113.1", "203.0.113.2"].map(ask)
    });
    let answers = answers.await.expect("no panic");
    assert_eq!(answers, ["400", "400", "429", "400"]);
}
