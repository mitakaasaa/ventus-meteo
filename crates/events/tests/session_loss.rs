//! The publisher against a fake broker (raw TCP, MQTT 3.1.1): checks that an event not confirmed by
//! a PUBACK before a disconnect arrives exactly once after reconnecting, both when the broker has
//! lost the session (rumqttc throws its pending messages away, we send them) and when it has kept
//! it (rumqttc resends them itself). A real Mosquitto cannot be made to fail this way: it loses a
//! session only when restarted without persistence.
//!
//! Also here: delivery while the broker is connected, a burst of events above the queue limit and
//! the sending rate (the fake broker does nothing beyond reading, Mosquitto does).

#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeDelta, TimeZone, Utc};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;
use ventus_core::{
    Batch, Cause, Event, Measurement, Metric, Metrics, Observation, Origin, RuleId, Source,
    StationId, Transition, Trigger,
};
use ventus_events::{ClientId, PublisherConfig, RuleStates, Update, run_publisher};

const WAIT: Duration = Duration::from_secs(5);

/// An MQTT packet: the first byte of the fixed header and the body (without the length).
struct Packet {
    header: u8,
    body: Vec<u8>,
}

impl Packet {
    fn kind(&self) -> u8 {
        self.header >> 4
    }
}

const CONNECT: u8 = 1;
const PUBLISH: u8 = 3;
const SUBSCRIBE: u8 = 8;
const DISCONNECT: u8 = 14;

/// PUBLISH: topic, packet id (0 for QoS 0) and payload.
struct Publish {
    topic: String,
    pkid: u16,
    payload: Vec<u8>,
}

fn parse_publish(p: &Packet) -> Publish {
    let qos = (p.header >> 1) & 0b11;
    let topic_len = usize::from(u16::from_be_bytes([p.body[0], p.body[1]]));
    let topic = String::from_utf8(p.body[2..2 + topic_len].to_vec()).expect("utf-8 topic");
    let mut rest = 2 + topic_len;
    let pkid = if qos > 0 {
        rest += 2;
        u16::from_be_bytes([p.body[rest - 2], p.body[rest - 1]])
    } else {
        0
    };
    Publish {
        topic,
        pkid,
        payload: p.body[rest..].to_vec(),
    }
}

/// One connection of the fake broker.
struct Conn(TcpStream);

impl Conn {
    /// The publisher's main connection (CONNECT not read yet). Connections that ask for the mark
    /// (client id with `-sync`) are closed: the broker did not answer the question, so the whole
    /// snapshot is sent.
    async fn accept(listener: &TcpListener) -> Self {
        loop {
            let (stream, _) = tokio::time::timeout(WAIT, listener.accept())
                .await
                .expect("publisher connects in time")
                .expect("accepted");
            let mut connect = [0; 256];
            let n = stream.peek(&mut connect).await.expect("CONNECT");
            if !connect[..n].windows(5).any(|w| w == b"-sync") {
                return Self(stream);
            }
        }
    }

    /// The next packet; `None`: the connection is closed.
    async fn read(&mut self) -> Option<Packet> {
        let header = self.0.read_u8().await.ok()?;
        let mut len = 0usize;
        for shift in (0..28).step_by(7) {
            let byte = self.0.read_u8().await.ok()?;
            len |= usize::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0; len];
        self.0.read_exact(&mut body).await.ok()?;
        Some(Packet { header, body })
    }

    /// Waits for CONNECT and answers with a CONNACK with the given `session_present`.
    async fn handshake(&mut self, session_present: bool) {
        let connect = self.read().await.expect("CONNECT");
        assert_eq!(connect.kind(), CONNECT);
        self.0
            .write_all(&[0x20, 0x02, u8::from(session_present), 0x00])
            .await
            .expect("CONNACK sent");
    }

    /// Reads until a PUBLISH to an `events/...` topic, confirming nothing.
    async fn read_until_event(&mut self) -> Publish {
        loop {
            let p = tokio::time::timeout(WAIT, self.read())
                .await
                .expect("event published in time")
                .expect("connection open");
            if p.kind() == PUBLISH {
                let publish = parse_publish(&p);
                if is_event(&publish) {
                    return publish;
                }
            }
        }
    }

    /// Reads PUBLISH packets, confirming nothing, until the stream is quiet for `quiet`.
    async fn read_unacked_until_quiet(&mut self, quiet: Duration) -> Vec<Publish> {
        let mut received = Vec::new();
        while let Ok(Some(p)) = tokio::time::timeout(quiet, self.read()).await {
            if p.kind() == PUBLISH {
                received.push(parse_publish(&p));
            }
        }
        received
    }

    /// Confirms QoS 1 PUBLISH packets and collects them until the stream is quiet for `quiet`.
    async fn read_acked_until_quiet(&mut self, quiet: Duration) -> Vec<Publish> {
        let mut received = Vec::new();
        while let Ok(Some(p)) = tokio::time::timeout(quiet, self.read()).await {
            if p.kind() == PUBLISH {
                let publish = parse_publish(&p);
                self.ack(std::slice::from_ref(&publish)).await;
                received.push(publish);
            }
        }
        received
    }

    /// Reads until `n` PUBLISH packets arrive in topics starting with `prefix`. Returns how many
    /// times at least `pause` passed between two such messages.
    async fn read_until_count(&mut self, prefix: &str, n: usize, pause: Duration) -> usize {
        let mut count = 0;
        let mut pauses = 0;
        let mut last: Option<Instant> = None;
        while count < n {
            let p = tokio::time::timeout(WAIT, self.read())
                .await
                .unwrap_or_else(|_| panic!("only {count} of {n} messages in time"))
                .expect("connection open");
            if p.kind() == PUBLISH {
                let publish = parse_publish(&p);
                self.ack(std::slice::from_ref(&publish)).await;
                if publish.topic.starts_with(prefix) {
                    count += 1;
                    let now = Instant::now();
                    if last.is_some_and(|t| now - t >= pause) {
                        pauses += 1;
                    }
                    last = Some(now);
                }
            }
        }
        pauses
    }

    async fn ack(&mut self, received: &[Publish]) {
        for publish in received.iter().filter(|p| p.pkid != 0) {
            let [hi, lo] = publish.pkid.to_be_bytes();
            self.0
                .write_all(&[0x40, 0x02, hi, lo])
                .await
                .expect("PUBACK sent");
        }
    }

    /// Confirms all QoS 1 PUBLISH packets and collects them until the publisher's DISCONNECT.
    async fn ack_all_until_disconnect(mut self) -> Vec<Publish> {
        let mut received = Vec::new();
        loop {
            let Some(p) = tokio::time::timeout(Duration::from_secs(10), self.read())
                .await
                .expect("publisher disconnects in time")
            else {
                return received;
            };
            match p.kind() {
                PUBLISH => {
                    let publish = parse_publish(&p);
                    self.ack(std::slice::from_ref(&publish)).await;
                    received.push(publish);
                }
                // After DISCONNECT the broker closes the connection: the publisher waits for that.
                DISCONNECT => return received,
                _ => {}
            }
        }
    }
}

/// A fake broker that has not accepted a connection yet, and a publisher that connects to it. The
/// address in `config` is replaced with that of the broker.
async fn start_publisher(
    config: PublisherConfig,
    measurements: Vec<Measurement>,
) -> (TcpListener, mpsc::Sender<Update>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let config = PublisherConfig {
        host: "127.0.0.1".to_owned(),
        port: listener.local_addr().expect("local addr").port(),
        ..config
    };
    let (tx, rx) = mpsc::channel(4);
    let publisher = tokio::spawn(run_publisher(
        config,
        RuleStates::default(),
        measurements,
        rx,
    ));
    (listener, tx, publisher)
}

/// Settings of the tests that break the connection: a quick reconnect.
fn session_config(client_id: &str) -> PublisherConfig {
    PublisherConfig {
        client_id: ClientId::new(client_id).expect("valid client id"),
        initial_backoff: Duration::from_millis(50),
        ..PublisherConfig::default()
    }
}

async fn send(tx: &mpsc::Sender<Update>, update: Update) {
    tx.send(update).await.expect("publisher running");
}

/// Waits until the publisher stops by itself: its channel is already closed.
async fn wait_stopped(publisher: JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), publisher)
        .await
        .expect("publisher stops in time")
        .expect("no panic");
}

fn event() -> Event {
    event_of("frost")
}

/// Each event is at a station of its own: at one station the rule state is conflated, and we need
/// to count events.
fn event_of(rule: &str) -> Event {
    let id = Uuid::now_v7();
    Event {
        id,
        rule: RuleId::new(rule).expect("valid rule id"),
        station: StationId::new("msc", &id.simple().to_string()[20..]),
        transition: Transition::Started,
        observed_at: Utc
            .with_ymd_and_hms(2026, 12, 10, 6, 0, 0)
            .single()
            .expect("valid time"),
        metric: Metric::Temperature,
        window: None,
        cause: Cause::Threshold(Trigger {
            value: -0.4,
            previous_value: Some(0.3),
            threshold: 0.0,
            fetched_at: Utc::now(),
            source: Source::MscSwob,
        }),
    }
}

/// `n` events and their ids in the order of creation.
fn events(n: usize) -> (Vec<Event>, Vec<String>) {
    let events: Vec<Event> = (0..n).map(|_| event()).collect();
    let ids = events.iter().map(|e| e.id.to_string()).collect();
    (events, ids)
}

fn is_event(p: &Publish) -> bool {
    p.topic.contains("events/")
}

fn cloudevent_id(p: &Publish) -> String {
    let json: Value = serde_json::from_slice(&p.payload).expect("event is json");
    json["id"].as_str().expect("id is a string").to_owned()
}

/// Ids of the received events in the order of arrival, repeats included.
fn event_ids(received: &[Publish]) -> Vec<String> {
    received
        .iter()
        .filter(|p| is_event(p))
        .map(cloudevent_id)
        .collect()
}

/// Leaves only the first occurrence of each id: when the session is kept, a repeat is acceptable,
/// consumers drop it by id.
fn without_repeats(ids: Vec<String>) -> Vec<String> {
    let mut unique: Vec<String> = Vec::new();
    for id in ids {
        if !unique.contains(&id) {
            unique.push(id);
        }
    }
    unique
}

fn assert_no_event_lost(got: &[String], ids: &[String]) {
    let missing: Vec<_> = ids.iter().filter(|id| !got.contains(id)).collect();
    assert!(
        missing.is_empty(),
        "{} of {} events lost",
        missing.len(),
        ids.len()
    );
}

/// What happens between the disconnect and the last connection.
#[derive(Clone, Copy)]
enum Between {
    /// The connection is accepted and closed before the CONNACK: a failed connection attempt.
    FailedAttempt,
    /// A new session without a stored one, the event is resent and again gets no PUBACK.
    LostAgain,
}

/// The event leaves in the first connection without a PUBACK, the connection breaks, then come the
/// steps `between`, and in the last connection the broker answers with `session_present`. Returns
/// the event id and everything that arrived in the last connection.
async fn unacked_event_then_reconnect(
    between: &[Between],
    session_present: bool,
) -> (String, Vec<Publish>) {
    event_then_reconnect(event(), between, session_present).await
}

async fn event_then_reconnect(
    e: Event,
    between: &[Between],
    session_present: bool,
) -> (String, Vec<Publish>) {
    let config = session_config("session-test");
    let (listener, tx, publisher) = start_publisher(config, Vec::new()).await;

    let mut first = Conn::accept(&listener).await;
    first.handshake(false).await;
    let id = e.id.to_string();
    send(&tx, Update::Events(vec![e])).await;
    let sent = first.read_until_event().await;
    assert_eq!(cloudevent_id(&sent), id);
    // A disconnect before the PUBACK.
    drop(first);

    for step in between {
        let mut conn = Conn::accept(&listener).await;
        match step {
            Between::FailedAttempt => {}
            Between::LostAgain => {
                conn.handshake(false).await;
                assert_eq!(cloudevent_id(&conn.read_until_event().await), id);
            }
        }
        drop(conn);
    }

    let mut last = Conn::accept(&listener).await;
    last.handshake(session_present).await;
    let broker = tokio::spawn(last.ack_all_until_disconnect());
    // Let the resending finish, then stop the publisher normally.
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(tx);
    wait_stopped(publisher).await;
    let received = broker.await.expect("no panic");
    (id, received)
}

fn events_with_id<'a>(received: &'a [Publish], id: &str) -> Vec<&'a Publish> {
    received
        .iter()
        .filter(|p| is_event(p) && cloudevent_id(p) == id)
        .collect()
}

#[tokio::test]
async fn unacked_event_is_resent_when_broker_lost_session() {
    let (id, received) = unacked_event_then_reconnect(&[], false).await;
    let resent = events_with_id(&received, &id);
    assert_eq!(
        resent.len(),
        1,
        "event must arrive exactly once after reconnect"
    );
    // Resent events go before `online` and the snapshot, as rumqttc itself would resend them.
    assert!(
        received[0].topic.contains("events/"),
        "resent event goes first, got {}",
        received[0].topic
    );
    let topics: Vec<_> = received.iter().map(|p| p.topic.as_str()).collect();
    assert!(
        topics
            .iter()
            .any(|t| t.starts_with("alerts/") && t.ends_with("/frost")),
        "{topics:?}"
    );
}

/// The topic of a user's event does not start with `events/`: it has to be recognised and resent
/// too.
#[tokio::test]
async fn unacked_event_of_a_user_rule_is_resent_too() {
    let (id, received) = event_then_reconnect(event_of("alice-gale"), &[], false).await;
    let resent = events_with_id(&received, &id);
    assert_eq!(resent.len(), 1);
    assert!(resent[0].topic.starts_with("users/alice/events/"));
}

#[tokio::test]
async fn unacked_event_is_not_doubled_when_broker_kept_session() {
    let (id, received) = unacked_event_then_reconnect(&[], true).await;
    // rumqttc resends it itself; our resending must not add a second copy.
    assert_eq!(events_with_id(&received, &id).len(), 1);
}

#[tokio::test]
async fn failed_connect_attempt_does_not_forget_unacked_event() {
    let (id, received) =
        unacked_event_then_reconnect(&[Between::FailedAttempt, Between::FailedAttempt], false)
            .await;
    assert_eq!(events_with_id(&received, &id).len(), 1);
}

#[tokio::test]
async fn event_lost_again_after_resend_is_resent_again() {
    let (id, received) =
        unacked_event_then_reconnect(&[Between::LostAgain, Between::FailedAttempt], false).await;
    assert_eq!(events_with_id(&received, &id).len(), 1);
}

/// More events than the rumqttc window of unconfirmed messages (100) holds.
const MORE_THAN_WINDOW: usize = 150;
/// After such a silence the publisher has nothing more to send.
const SENT_ALL: Duration = Duration::from_millis(300);

/// Accepts the first connection and passes [`MORE_THAN_WINDOW`] events to the publisher. The broker
/// confirms nothing: a full window is in flight, the rest waits in the client queue and in the
/// outbox. Returns the connection and the ids of the events.
async fn fill_inflight_window(
    listener: &TcpListener,
    tx: &mpsc::Sender<Update>,
) -> (Conn, Vec<String>) {
    let mut conn = Conn::accept(listener).await;
    conn.handshake(false).await;
    let (events, ids) = events(MORE_THAN_WINDOW);
    send(tx, Update::Events(events)).await;
    let unacked = conn.read_unacked_until_quiet(SENT_ALL).await;
    assert!(
        unacked.len() >= 99,
        "inflight window is full: {}",
        unacked.len()
    );
    (conn, ids)
}

/// The connection breaks while the window is full, and the broker answers the next one with
/// `session_present`. Returns the ids of the events and everything that arrived in the second
/// connection.
async fn full_window_then_reconnect(
    client_id: &str,
    session_present: bool,
) -> (Vec<String>, Vec<Publish>) {
    let (listener, tx, publisher) = start_publisher(session_config(client_id), Vec::new()).await;
    let (first, ids) = fill_inflight_window(&listener, &tx).await;
    drop(first);

    // The broker is silent again until the stream goes quiet: this way the pending messages are
    // certain to leave while the window is occupied.
    let mut second = Conn::accept(&listener).await;
    second.handshake(session_present).await;
    let mut received = second.read_unacked_until_quiet(SENT_ALL).await;
    second.ack(&received).await;
    let broker = tokio::spawn(second.ack_all_until_disconnect());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    drop(tx);
    wait_stopped(publisher).await;
    received.extend(broker.await.expect("no panic"));
    (ids, received)
}

/// After a disconnect rumqttc sends pending messages past the window of unconfirmed ones, and an
/// event on an occupied packet id would overwrite another one.
#[tokio::test]
async fn more_unacked_events_than_inflight_window_all_arrive_after_session_loss() {
    let (ids, received) = full_window_then_reconnect("session-test-many", false).await;
    let got = event_ids(&received);
    assert_no_event_lost(&got, &ids);
    assert_eq!(got.len(), ids.len(), "no duplicates");
    // The order of creation is preserved.
    assert_eq!(got, ids);
}

/// The same, but the broker has kept the session, the usual case. rumqttc resends unconfirmed
/// messages with their own packet ids, while everything that was in the client queue at the
/// disconnect also goes past the window, gets ids that are already taken, and would overwrite one
/// another.
#[tokio::test]
async fn events_queued_in_the_client_all_arrive_when_session_is_kept() {
    let (ids, received) = full_window_then_reconnect("session-test-kept", true).await;
    let got = without_repeats(event_ids(&received));
    assert_no_event_lost(&got, &ids);
    assert_eq!(got, ids, "creation order kept");
}

/// A disconnect in the middle of a shutdown, when the window of unconfirmed messages is full and
/// events, `offline` and DISCONNECT are waiting in the client queue. After reconnecting all of that
/// would go past the window: events and `offline` would overwrite one another on occupied packet
/// ids, and DISCONNECT would leave without `offline` (and without the Last Will). The shutdown
/// sends them again, in order and through the window.
#[tokio::test]
async fn connection_lost_during_shutdown_loses_nothing() {
    let config = PublisherConfig {
        shutdown_timeout: Duration::from_secs(5),
        ..session_config("session-test-stop")
    };
    let (listener, tx, publisher) = start_publisher(config, Vec::new()).await;
    let (first, ids) = fill_inflight_window(&listener, &tx).await;
    // Shutdown: everything accumulated, `offline` and DISCONNECT are in the client queue behind a
    // full window.
    drop(tx);
    tokio::time::sleep(SENT_ALL).await;
    drop(first);

    let mut second = Conn::accept(&listener).await;
    second.handshake(true).await;
    let mut received = second.read_unacked_until_quiet(SENT_ALL).await;
    second.ack(&received).await;
    received.extend(second.ack_all_until_disconnect().await);
    wait_stopped(publisher).await;

    let got = without_repeats(event_ids(&received));
    assert_no_event_lost(&got, &ids);
    assert_eq!(got, ids, "creation order kept");
    // `offline` is the last, after all events.
    let last = received.last().expect("something received");
    assert_eq!(last.topic, "status/session-test-stop");
    assert_eq!(last.payload, b"offline");
}

/// A publisher with the event queue limit `max_queued_events` against a fake broker that has not
/// accepted the connection yet.
async fn not_yet_connected(
    max_queued_events: usize,
) -> (TcpListener, mpsc::Sender<Update>, JoinHandle<()>) {
    let config = PublisherConfig {
        client_id: ClientId::new("delivery-test").expect("valid client id"),
        max_queued_events,
        ..PublisherConfig::default()
    };
    start_publisher(config, Vec::new()).await
}

/// A publisher connected to the fake broker that has already sent `online`: everything passed to it
/// from here on is sent over a live connection.
async fn connected(max_queued_events: usize) -> (Conn, mpsc::Sender<Update>, JoinHandle<()>) {
    let (listener, tx, publisher) = not_yet_connected(max_queued_events).await;
    let mut conn = Conn::accept(&listener).await;
    conn.handshake(false).await;
    conn.read_until_count("status/", 1, Duration::MAX).await;
    (conn, tx, publisher)
}

#[tokio::test]
async fn burst_of_events_beyond_the_cap_is_sent_while_connected() {
    // The queue limit is for the time while the broker is down, not for a single batch.
    let (mut conn, tx, publisher) = connected(10).await;
    let (events, ids) = events(50);
    send(&tx, Update::Events(events)).await;

    let received = conn
        .read_acked_until_quiet(Duration::from_millis(500))
        .await;
    let got = event_ids(&received);
    assert_eq!(got.len(), ids.len(), "events lost while connected");
    assert_eq!(got, ids, "creation order kept");
    publisher.abort();
}

#[tokio::test]
async fn events_beyond_the_cap_are_dropped_while_broker_is_unavailable() {
    let (listener, tx, publisher) = not_yet_connected(10).await;
    let (events, ids) = events(50);
    send(&tx, Update::Events(events)).await;
    // There is no connection (no CONNACK was sent): the publisher trims the queue to the limit.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut conn = Conn::accept(&listener).await;
    conn.handshake(false).await;
    let received = conn
        .read_acked_until_quiet(Duration::from_millis(500))
        .await;
    let got = event_ids(&received);
    assert_eq!(got, ids[40..], "only the newest events are kept");
    publisher.abort();
}

#[tokio::test]
async fn publisher_is_not_paced_by_a_timer() {
    const STATIONS: usize = 10_000;
    let (mut conn, tx, publisher) = connected(10_000).await;
    let values = (0..STATIONS)
        .map(|i| (StationId::new("msc", &format!("t{i}")), 1.0))
        .collect();
    send(&tx, temperatures(values, 0)).await;
    let pauses = conn
        .read_until_count("weather/", STATIONS, Duration::from_millis(9))
        .await;
    // The rumqttc client queue holds 64 messages. When the publisher found it full, it used to
    // sleep for 10 ms: at least 156 such pauses per 10,000 messages. We count pauses rather than
    // total time: the time depends on how busy the machine is, while a timer sleep shows on a fast
    // machine and on a slow one.
    assert!(pauses < 50, "{pauses} pauses of 9 ms or more");
    publisher.abort();
}

/// Values from the database get into the station message: the first report after a restart, which
/// has no pressure, must not erase it at the broker.
#[tokio::test]
async fn station_message_keeps_values_from_the_database() {
    let station = StationId::new("msc", "a");
    let now = Utc::now();
    let pressure = Measurement {
        station: station.clone(),
        metric: Metric::PressureMsl,
        observed_at: now - TimeDelta::minutes(30),
        fetched_at: now - TimeDelta::minutes(29),
        source: Source::MscSwob,
        value: 1013.0,
    };
    let (listener, tx, publisher) =
        start_publisher(PublisherConfig::default(), vec![pressure]).await;
    let mut conn = Conn::accept(&listener).await;
    conn.handshake(false).await;
    send(&tx, temperatures(vec![(station, 5.0)], 0)).await;
    let received = conn
        .read_acked_until_quiet(Duration::from_millis(300))
        .await;
    let message = received
        .iter()
        .find(|p| p.topic == "weather/msc-a")
        .expect("station is published");
    let json: Value = serde_json::from_slice(&message.payload).expect("json");
    assert_eq!(json["metrics"]["temperature"]["value"], 5.0);
    assert_eq!(json["metrics"]["pressure_msl"]["value"], 1013.0);
    publisher.abort();
}

/// A live batch: temperature of the stations at minute `min`.
fn temperatures(values: Vec<(StationId, f32)>, min: i64) -> Update {
    let observed_at = Utc::now() + TimeDelta::minutes(min);
    let observations = values
        .into_iter()
        .map(|(station, t)| Observation {
            station,
            source: Source::MscSwob,
            observed_at,
            fetched_at: observed_at,
            metrics: Metrics {
                temperature: Some(t),
                ..Metrics::default()
            },
        })
        .collect();
    Update::Batch(Arc::new(Batch {
        source: Source::MscSwob,
        origin: Origin::Live,
        observations,
        stations: Vec::new(),
    }))
}

type Retained = HashMap<String, Vec<u8>>;

/// A fake broker that remembers retained messages, answers the question about the mark and breaks
/// the main connection by the next rule from [`CUTS`] until it is `calm`.
#[derive(Default)]
struct FlakyBroker {
    retained: Mutex<Retained>,
    calm: AtomicBool,
    connections: AtomicUsize,
}

/// When to break the connection: how many publications to accept and whether to count them from the
/// first mark. Without a mark, in the middle of resending or right after `online`; after it, new
/// messages are lost, and the broker has a different mark every time (otherwise all losses would be
/// repaired from one old mark).
const CUTS: [(bool, usize); 6] = [
    (true, 3),
    (false, 40),
    (true, 5),
    (true, 2),
    (false, 1),
    (true, 9),
];

impl FlakyBroker {
    async fn run(self: Arc<Self>, listener: TcpListener) {
        // The copy "on disk": sometimes the broker comes up from it.
        let mut on_disk = Retained::default();
        loop {
            let (stream, _) = listener.accept().await.expect("accepted");
            let mut conn = Conn(stream);
            let Some(connect) = conn.read().await else {
                continue;
            };
            if connect.body.windows(5).any(|w| w == b"-sync") {
                tokio::spawn(Arc::clone(&self).answer_sync(conn));
                continue;
            }
            let n = self.connections.fetch_add(1, Ordering::Relaxed);
            // Only at the beginning: after a lost session the whole snapshot is sent, after a
            // rollback almost all of it, and that would hide losses. From then on there are only
            // disconnects.
            match n {
                2 | 8 => on_disk = self.retained.lock().expect("lock").clone(),
                4 | 11 => *self.retained.lock().expect("lock") = on_disk.clone(),
                _ => {}
            }
            let session = u8::from(n != 0 && n != 6);
            let _ = conn.0.write_all(&[0x20, 0x02, session, 0x00]).await;
            // In a task of its own: the question about the mark comes while this connection is
            // open. The publisher reconnects only once it is closed.
            tokio::spawn(Arc::clone(&self).serve(conn, CUTS[n % CUTS.len()]));
        }
    }

    async fn serve(self: Arc<Self>, mut conn: Conn, (after_mark, cut): (bool, usize)) {
        let mut received = 0;
        let mut counting = !after_mark;
        while let Some(p) = conn.read().await {
            if p.kind() != PUBLISH {
                continue;
            }
            let publish = parse_publish(&p);
            let pkid = publish.pkid.to_be_bytes();
            received += usize::from(counting);
            counting |= publish.topic.ends_with("/sync");
            if p.header & 1 == 1 {
                let mut retained = self.retained.lock().expect("lock");
                retained.insert(publish.topic, publish.payload);
            }
            if received >= cut && !self.calm.load(Ordering::Relaxed) {
                return;
            }
            if publish.pkid != 0
                && conn
                    .0
                    .write_all(&[0x40, 0x02, pkid[0], pkid[1]])
                    .await
                    .is_err()
            {
                return;
            }
        }
    }

    /// CONNACK, the retained mark on subscription, the probe back to its sender.
    async fn answer_sync(self: Arc<Self>, mut conn: Conn) {
        let _ = conn.0.write_all(&[0x20, 0x02, 0x00, 0x00]).await;
        // Does not answer at once: new state leaves before the answer too.
        let n = self.connections.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis([0, 12, 4][n % 3])).await;
        while let Some(p) = conn.read().await {
            let reply = match p.kind() {
                SUBSCRIBE => {
                    let retained = self.retained.lock().expect("lock");
                    let mark = retained.iter().find(|(topic, _)| topic.ends_with("/sync"));
                    let mut reply = vec![0x90, 0x03, p.body[0], p.body[1], 0x00];
                    if let Some((topic, payload)) = mark {
                        reply.extend(publish_packet(0x31, topic, payload));
                    }
                    reply
                }
                PUBLISH => {
                    let probe = parse_publish(&p);
                    publish_packet(0x30, &probe.topic, &probe.payload)
                }
                _ => continue,
            };
            let _ = conn.0.write_all(&reply).await;
        }
    }
}

/// A QoS 0 PUBLISH with the first byte `header`.
fn publish_packet(header: u8, topic: &str, payload: &[u8]) -> Vec<u8> {
    let len = 2 + topic.len() + payload.len();
    let mut packet = vec![
        header,
        u8::try_from(len % 128 + 128).expect("7 bits and the flag"),
        u8::try_from(len / 128).expect("short packet"),
    ];
    packet.extend(
        u16::try_from(topic.len())
            .expect("short topic")
            .to_be_bytes(),
    );
    packet.extend(topic.as_bytes());
    packet.extend(payload);
    packet
}

/// The connection breaks dozens of times in different places, the broker sometimes comes up with an
/// old copy or loses the session, and the publisher resends not everything but what the mark did
/// not confirm. In the end the broker has the latest state of every station and every rule: almost
/// every station changes once, so nothing else would restore what was lost.
#[tokio::test]
async fn retained_state_survives_any_sequence_of_disconnects() {
    const STATIONS: usize = 1200;
    const PER_BATCH: usize = 3;
    let config = PublisherConfig {
        initial_backoff: Duration::from_millis(1),
        mark_every: Duration::from_millis(7),
        ..session_config("session-test-flaky")
    };
    let (listener, tx, publisher) = start_publisher(config, Vec::new()).await;
    let broker = Arc::new(FlakyBroker::default());
    let broker_task = tokio::spawn(Arc::clone(&broker).run(listener));

    // What the broker must end up with: the temperature of a station or the id of the last
    // transition.
    let mut expected: HashMap<String, Value> = HashMap::new();
    let station = |i: usize| StationId::new("msc", &format!("s{i}"));
    for first in (0..STATIONS).step_by(PER_BATCH) {
        let mut values: Vec<(StationId, f32)> = (first..first + PER_BATCH)
            .map(|i| (station(i), 1.0))
            .collect();
        // Some stations change a second time: a repeat must not bring the old value back.
        values.push((station(first / 4), 2.0));
        for (id, t) in &values {
            expected.insert(format!("weather/{id}"), Value::from(*t));
        }
        let e = Event {
            station: station(first),
            ..event()
        };
        expected.insert(
            format!("alerts/{}/frost", e.station),
            Value::from(e.id.to_string()),
        );
        let min = i64::try_from(first).expect("small number");
        send(&tx, temperatures(values, min)).await;
        send(&tx, Update::Events(vec![e])).await;
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    broker.calm.store(true, Ordering::Relaxed);

    let at_broker = |topic: &String| {
        let retained = broker.retained.lock().expect("lock");
        let json: Value = serde_json::from_slice(retained.get(topic)?).ok()?;
        Some(if topic.starts_with("weather/") {
            json["metrics"]["temperature"]["value"].clone()
        } else {
            json["event_id"].clone()
        })
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    let lost = loop {
        let lost: Vec<&String> = expected
            .iter()
            .filter(|(topic, value)| at_broker(topic).as_ref() != Some(*value))
            .map(|(topic, _)| topic)
            .collect();
        if lost.is_empty() || Instant::now() > deadline {
            break lost;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let connections = broker.connections.load(Ordering::Relaxed);
    assert!(lost.is_empty(), "{} lost: {lost:?}", lost.len());
    assert!(connections > 20, "only {connections} connections");
    publisher.abort();
    broker_task.abort();
}
