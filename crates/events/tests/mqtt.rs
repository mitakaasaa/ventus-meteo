//! Integration tests of the publisher against Mosquitto from docker compose: `docker compose -f
//! deploy/docker-compose.yml up -d`.
//!
//! All tests share the broker, and retained messages outlive a test, so each test has its own
//! client id (and therefore its own status topic) and its own stations, and clears its retained
//! topics with empty messages at the end.

#![allow(clippy::expect_used)]

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use rumqttc::{
    AsyncClient, Event as MqttEvent, MqttOptions, Packet, Publish, QoS, SubscribeFilter,
};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;
use ventus_core::{
    Batch, Cause, Event, Metric, Metrics, Observation, Origin, RuleId, Source, StationId,
    Transition, Trigger,
};
use ventus_events::{
    ClientId, Credentials, Freshness, PublisherConfig, RuleChanges, RuleStates, Update,
    alert_topic, event_topic, run_publisher,
};

const BROKER_HOST: &str = "localhost";
/// The service login in docker compose: only it may publish.
const SERVICE: (&str, &str) = ("weatherd", "weatherd");
/// Users for the tests, from docker compose too.
const ALICE: (&str, &str) = ("test_alice", "test_alice");
const BOB: (&str, &str) = ("test_bob", "test_bob");
/// How long to wait for a message from the broker.
const WAIT: Duration = Duration::from_secs(5);
/// How long to wait to be sure that there will be no message.
const QUIET: Duration = Duration::from_millis(1500);

/// The broker port comes from the same variable as in weatherd: the tests can be pointed at another
/// one.
fn broker_port() -> u16 {
    std::env::var("WEATHERD_MQTT_PORT").map_or(1883, |p| p.parse().expect("port number"))
}

fn credentials((username, password): (&str, &str)) -> Credentials {
    Credentials {
        username: username.to_owned(),
        password: password.to_owned(),
    }
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::now_v7().simple())
}

fn at(min: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 9, 18, min, 0)
        .single()
        .expect("valid time")
}

/// Connection to the broker; `login: None`: anonymous.
fn mqtt_options(client_id: impl Into<String>, login: Option<(&str, &str)>) -> MqttOptions {
    let mut options = MqttOptions::new(client_id, BROKER_HOST, broker_port());
    if let Some((username, password)) = login {
        options.set_credentials(username, password);
    }
    options
}

/// A station that no other test has.
fn test_station() -> StationId {
    StationId::new("msc", &Uuid::now_v7().simple().to_string())
}

/// A subscribed consumer: receives messages by its filters.
struct Subscriber {
    client: AsyncClient,
    rx: mpsc::UnboundedReceiver<Publish>,
    task: JoinHandle<()>,
}

impl Subscriber {
    /// Connects and subscribes to `filters` (in one SUBSCRIBE); returns after the broker's SubAck.
    /// Exact filters are better: a wildcard on `weather/` would also pull in other tests' retained
    /// messages, and the broker may have more of them than fit into the client queue.
    ///
    /// The login is that of the service: at the end the test clears retained messages, and only the
    /// service may publish.
    async fn connect(filters: &[&str]) -> Self {
        Self::connect_as(Some(SERVICE), filters).await
    }

    /// `login: None`: anonymous.
    async fn connect_as(login: Option<(&str, &str)>, filters: &[&str]) -> Self {
        let mut options = mqtt_options(unique("sub"), login);
        options
            .set_keep_alive(Duration::from_secs(5))
            // A SUBSCRIBE to hundreds of topics is larger than the default 10 KiB.
            .set_max_packet_size(1 << 20, 1 << 20);
        let (client, mut eventloop) = AsyncClient::new(options, 64);
        client
            .subscribe_many(
                filters
                    .iter()
                    .map(|f| SubscribeFilter::new((*f).to_owned(), QoS::AtLeastOnce)),
            )
            .await
            .expect("subscribe request queued");
        let (tx, rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = oneshot::channel();
        let mut ready = Some(ready_tx);
        let task = tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(MqttEvent::Incoming(Packet::Publish(p))) => {
                        let _ = tx.send(p);
                    }
                    Ok(MqttEvent::Incoming(Packet::SubAck(_))) => {
                        if let Some(ready) = ready.take() {
                            let _ = ready.send(());
                        }
                    }
                    // After DISCONNECT read until the broker closes the connection, as the
                    // publisher does: otherwise an RST on closing the socket may eat the tail (for
                    // example, the clearing of retained messages).
                    Err(_) => break,
                    Ok(_) => {}
                }
            }
        });
        tokio::time::timeout(WAIT, ready_rx)
            .await
            .expect("no SubAck from broker: is mosquitto running? (docker compose -f deploy/docker-compose.yml up -d)")
            .expect("subscriber connected");
        Self { client, rx, task }
    }

    /// The next message in any topic, or `None` if nothing came within `wait`.
    async fn recv(&mut self, wait: Duration) -> Option<Publish> {
        tokio::time::timeout(wait, self.rx.recv()).await.ok()?
    }

    /// The next message in `topic` (others are skipped), or `None` within `wait`.
    async fn try_next_on(&mut self, topic: &str, wait: Duration) -> Option<Publish> {
        let deadline = Instant::now() + wait;
        loop {
            let p = tokio::time::timeout_at(deadline, self.rx.recv())
                .await
                .ok()??;
            if p.topic == topic {
                return Some(p);
            }
        }
    }

    async fn next_on(&mut self, topic: &str) -> Publish {
        self.try_next_on(topic, WAIT)
            .await
            .unwrap_or_else(|| panic!("no message on {topic} within {WAIT:?}"))
    }

    /// Waits in `topic` for a message with the text `expected`, skipping others.
    async fn next_text(&mut self, topic: &str, expected: &str) {
        while text(&self.next_on(topic).await) != expected {}
    }

    /// Deletes the retained messages in `topics` (an empty retained payload) and disconnects.
    async fn clear_retained_and_disconnect(self, topics: &[String]) {
        for topic in topics {
            self.client
                .publish(topic, QoS::AtLeastOnce, true, Vec::new())
                .await
                .expect("publish request queued");
        }
        self.client.disconnect().await.expect("disconnect queued");
        // The event loop sends the publications and DISCONNECT in order and ends.
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("subscriber disconnects in time")
            .expect("no panic");
    }
}

fn json(p: &Publish) -> Value {
    serde_json::from_slice(&p.payload).expect("payload is json")
}

/// Value of a metric in the station message `weather/{station}`.
fn value(p: &Publish, metric: &str) -> Option<f32> {
    let v = json(p)["metrics"][metric]["value"].as_f64()?;
    Some(v as f32)
}

fn text(p: &Publish) -> &str {
    std::str::from_utf8(&p.payload).expect("payload is utf-8")
}

/// A publisher with a unique client id against the broker from docker compose.
struct Running {
    client_id: ClientId,
    tx: mpsc::Sender<Update>,
    task: JoinHandle<()>,
}

impl Running {
    fn start() -> Self {
        Self::start_with(|config| config)
    }

    /// Like [`Running::start`], with adjusted settings.
    fn start_with(adjust: impl FnOnce(PublisherConfig) -> PublisherConfig) -> Self {
        Self::launch(adjust, RuleStates::default())
    }

    /// Like [`Running::start`], with the state of the rules at startup.
    fn start_from(rule_states: RuleStates) -> Self {
        Self::launch(|config| config, rule_states)
    }

    fn launch(
        adjust: impl FnOnce(PublisherConfig) -> PublisherConfig,
        rule_states: RuleStates,
    ) -> Self {
        let client_id = ClientId::new(unique("test")).expect("valid client id");
        let config = adjust(PublisherConfig {
            host: BROKER_HOST.to_owned(),
            port: broker_port(),
            credentials: Some(credentials(SERVICE)),
            client_id: client_id.clone(),
            // A quick reconnect, so that the reconnection test does not wait for a second.
            initial_backoff: Duration::from_millis(100),
            catch_up_pause: Duration::from_secs(1),
            ..PublisherConfig::default()
        });
        let (tx, rx) = mpsc::channel(16);
        let task = tokio::spawn(run_publisher(config, rule_states, Vec::new(), rx));
        Self {
            client_id,
            tx,
            task,
        }
    }

    /// The client id the publisher is connected with.
    fn connection_id(&self) -> String {
        PublisherConfig {
            client_id: self.client_id.clone(),
            credentials: Some(credentials(SERVICE)),
            ..PublisherConfig::default()
        }
        .connection_id()
    }

    fn status_topic(&self) -> String {
        format!("status/{}", self.client_id)
    }

    async fn send(&self, update: Update) {
        self.tx.send(update).await.expect("publisher running");
    }

    /// A normal shutdown: as in weatherd, the publisher sees a closed channel.
    async fn stop(self) {
        drop(self.tx);
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .expect("publisher stops in time")
            .expect("no panic");
    }
}

fn observation(station: &StationId, metrics: Metrics) -> Observation {
    Observation {
        station: station.clone(),
        source: Source::MscSwob,
        observed_at: at(0),
        fetched_at: at(1),
        metrics,
    }
}

/// A batch as the processor sends it (the publisher does not need station metadata).
fn batch(observations: Vec<Observation>) -> Update {
    batch_of(Origin::Live, observations)
}

fn batch_of(origin: Origin, observations: Vec<Observation>) -> Update {
    Update::Batch(Arc::new(Batch {
        origin,
        observations,
        ..Batch::new(Source::MscSwob)
    }))
}

fn temp(t: f32) -> Metrics {
    Metrics {
        temperature: Some(t),
        ..Metrics::default()
    }
}

/// Connects with the client id `id`: if it is the publisher's id, the broker breaks its connection
/// (session takeover), and the publisher reconnects by itself. `clean_session = false`, so as not
/// to erase the publisher's session. After the ConnAck the connection is closed (it has no Last
/// Will).
async fn take_over_session(id: &str, login: Option<(&str, &str)>) {
    let mut options = mqtt_options(id, login);
    options.set_clean_session(false);
    let (_client, mut eventloop) = AsyncClient::new(options, 8);
    let connected = async {
        loop {
            match eventloop.poll().await {
                Ok(MqttEvent::Incoming(Packet::ConnAck(_))) => return,
                Ok(_) => {}
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    };
    tokio::time::timeout(WAIT, connected)
        .await
        .expect("takeover connection established");
}

/// While missed data is being caught up, state waits: these topics are "what it is like now". Rule
/// state does not wait forever: the source may have stopped responding in the middle of catching
/// up, and `stale` has to go out. Caught-up metric values wait for live data: the broker may have
/// newer ones.
#[tokio::test]
async fn state_waits_for_the_end_of_catch_up_but_rules_not_forever() {
    let station = test_station();
    let publisher = Running::start();
    let status = publisher.status_topic();
    let topic = format!("weather/{station}");
    let alert = format!("alerts/{station}/frost");
    let mut consumer = Subscriber::connect(&[&topic, &alert, &status]).await;
    consumer.next_text(&status, "online").await;

    for (origin, t) in [
        (Origin::CatchUp, -3.0),
        (Origin::CatchUp, -2.0),
        (Origin::Preview, -1.0),
        (Origin::CatchUp, 0.0),
    ] {
        publisher
            .send(batch_of(origin, vec![observation(&station, temp(t))]))
            .await;
        // More than delivery needs, but less than `catch_up_pause`.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    publisher
        .send(Update::Events(vec![frost(
            &station,
            Transition::Started,
            0,
        )]))
        .await;
    let fresh = consumer.next_on(&topic).await;
    assert_eq!(
        value(&fresh, "temperature"),
        Some(-1.0),
        "only the fresh value, not the past"
    );
    // A pause of 1 s: the rule state goes out, but not the caught-up temperature.
    let active = json(&consumer.next_on(&alert).await)["active"].as_bool();
    assert_eq!(active, Some(true), "rule state released after the pause");
    let held = consumer
        .try_next_on(&topic, Duration::from_millis(1500))
        .await;
    assert!(held.is_none(), "caught-up value waits for live data");
    publisher.send(batch_of(Origin::Live, Vec::new())).await;
    let last = consumer.next_on(&topic).await;
    assert_eq!(
        value(&last, "temperature"),
        Some(0.0),
        "released with live data"
    );

    publisher.stop().await;
    consumer
        .clear_retained_and_disconnect(&[topic, alert, status])
        .await;
}

#[tokio::test]
async fn state_is_retained_and_status_is_online() {
    let station = test_station();
    let publisher = Running::start();
    let status = publisher.status_topic();
    let weather = format!("weather/{station}");

    let mut live = Subscriber::connect(&[&weather, status.as_str()]).await;
    assert_eq!(text(&live.next_on(&status).await), "online");
    publisher
        .send(batch(vec![observation(
            &station,
            Metrics {
                temperature: Some(-0.4),
                pressure_msl: Some(1013.5),
                ..Metrics::default()
            },
        )]))
        .await;
    live.next_on(&weather).await;
    // A report without pressure: the message replaces the previous one, and the pressure stays in
    // it.
    publisher
        .send(batch(vec![Observation {
            observed_at: at(1),
            ..observation(&station, temp(-0.6))
        }]))
        .await;
    live.next_on(&weather).await;

    // A consumer that subscribed later gets the last known values from the retained message.
    let mut late = Subscriber::connect(&[&weather, status.as_str()]).await;
    let retained = late.next_on(&weather).await;
    assert!(retained.retain, "state must be retained");
    // State is published with QoS 0: the broker does not accumulate it for offline consumers.
    assert_eq!(retained.qos, QoS::AtMostOnce);
    assert_eq!(
        json(&retained),
        serde_json::json!({
            "station": station.as_str(),
            "metrics": {
                "temperature": {
                    "value": -0.6, "unit": "°C", "observed_at": "2026-12-09T18:01:00Z",
                    "fetched_at": "2026-12-09T18:01:00Z", "source": "msc-swob"
                },
                "pressure_msl": {
                    "value": 1013.5, "unit": "hPa", "observed_at": "2026-12-09T18:00:00Z",
                    "fetched_at": "2026-12-09T18:01:00Z", "source": "msc-swob"
                }
            },
            "schemaversion": "1"
        })
    );
    let status_retained = late.next_on(&status).await;
    assert!(status_retained.retain);
    assert_eq!(text(&status_retained), "online");

    publisher.stop().await;
    late.clear_retained_and_disconnect(&[]).await;
    live.clear_retained_and_disconnect(&[weather, status]).await;
}

#[tokio::test]
async fn graceful_stop_publishes_offline_once() {
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut sub = Subscriber::connect(&[status.as_str()]).await;
    assert_eq!(text(&sub.next_on(&status).await), "online");

    publisher.stop().await;
    assert_eq!(text(&sub.next_on(&status).await), "offline");
    // A second `offline` would mean that DISCONNECT did not arrive and the broker published the
    // Last Will.
    let second = sub.try_next_on(&status, QUIET).await;
    assert!(
        second.is_none(),
        "unexpected second status message: DISCONNECT was not sent"
    );

    sub.clear_retained_and_disconnect(&[status]).await;
}

#[tokio::test]
async fn graceful_stop_sends_queued_state_before_offline() {
    // More than the rumqttc client queue holds: on shutdown the rest is sent in portions.
    const STATIONS: usize = 600;
    let run = Uuid::now_v7().simple().to_string();
    let stations: Vec<StationId> = (0..STATIONS)
        .map(|i| StationId::new("msc", &format!("{run}-{i}")))
        .collect();
    let topics: Vec<String> = stations.iter().map(|s| format!("weather/{s}")).collect();
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut filters: Vec<&str> = topics.iter().map(String::as_str).collect();
    filters.push(&status);
    let mut sub = Subscriber::connect(&filters).await;
    sub.next_text(&status, "online").await;

    publisher
        .send(batch(
            stations.iter().map(|s| observation(s, temp(1.0))).collect(),
        ))
        .await;
    publisher.stop().await;

    // The broker delivers the messages of one client in order: all the state comes before
    // `offline`.
    let mut received = HashSet::new();
    loop {
        let p = sub.recv(WAIT).await.expect("offline must arrive");
        if p.topic != status {
            received.insert(p.topic.clone());
        } else if text(&p) == "offline" {
            break;
        }
    }
    assert_eq!(
        received.len(),
        STATIONS,
        "queued state must be sent before offline"
    );

    let mut cleanup = topics;
    cleanup.push(status);
    sub.clear_retained_and_disconnect(&cleanup).await;
}

#[tokio::test]
async fn lost_connection_publishes_offline_via_last_will() {
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut sub = Subscriber::connect(&[status.as_str()]).await;
    assert_eq!(text(&sub.next_on(&status).await), "online");

    // Like a crash of the process: the connection breaks without DISCONNECT, and the broker
    // publishes `offline`.
    publisher.task.abort();
    let will = sub.next_on(&status).await;
    assert_eq!(text(&will), "offline");

    sub.clear_retained_and_disconnect(&[status]).await;
}

#[tokio::test]
async fn reconnect_republishes_online_and_snapshot() {
    let station = test_station();
    let weather = format!("weather/{station}");
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut sub = Subscriber::connect(&[&weather, status.as_str()]).await;
    sub.next_text(&status, "online").await;
    publisher
        .send(batch(vec![observation(&station, temp(-0.4))]))
        .await;
    sub.next_on(&weather).await;

    // The broker breaks the publisher's connection; the publisher reconnects and resends the
    // snapshot. Between the two `online` messages an `offline` may come (the Last Will on
    // takeover), which we skip.
    take_over_session(&publisher.connection_id(), Some(SERVICE)).await;
    sub.next_text(&status, "online").await;
    let again = sub.next_on(&weather).await;
    assert_eq!(value(&again, "temperature"), Some(-0.4));

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[weather, status]).await;
}

/// The mark of a previous run says nothing about our state: each run has its own numbers.
#[tokio::test]
async fn mark_of_another_run_confirms_nothing() {
    let station = test_station();
    let weather = format!("weather/{station}");
    let publisher = Running::start();
    let status = publisher.status_topic();
    let sync = format!("{status}/sync");
    let mut sub = Subscriber::connect(&[&weather, status.as_str(), sync.as_str()]).await;
    sub.next_text(&status, "online").await;
    publisher
        .send(batch(vec![observation(&station, temp(1.0))]))
        .await;
    sub.next_on(&weather).await;

    let mark = serde_json::json!({"mark": {"run": Uuid::now_v7(), "seq": 5000}}).to_string();
    sub.client
        .publish(&sync, QoS::AtLeastOnce, true, mark.clone())
        .await
        .expect("publish request queued");
    sub.next_text(&sync, &mark).await;
    take_over_session(&publisher.connection_id(), Some(SERVICE)).await;
    sub.next_on(&weather).await;

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[weather, status, sync])
        .await;
}

/// Waits in the service topic for a new mark, "everything sent is at the broker".
async fn next_mark(sub: &mut Subscriber, sync: &str) {
    while json(&sub.next_on(sync).await)["mark"].is_null() {}
}

/// A network failure: the broker has kept the retained messages, and subscribers do not get the
/// whole snapshot again. If the broker has no mark (it lost the retained messages), the whole
/// snapshot is sent.
#[tokio::test]
async fn reconnect_repeats_the_snapshot_only_if_the_broker_lost_it() {
    let (a, b) = (test_station(), test_station());
    let (weather_a, weather_b) = (format!("weather/{a}"), format!("weather/{b}"));
    let publisher = Running::start_with(|config| PublisherConfig {
        mark_every: Duration::from_millis(300),
        ..config
    });
    let status = publisher.status_topic();
    let sync = format!("{status}/sync");
    let mut sub =
        Subscriber::connect(&[&weather_a, &weather_b, status.as_str(), sync.as_str()]).await;
    sub.next_text(&status, "online").await;
    publisher
        .send(batch(vec![observation(&a, temp(1.0))]))
        .await;
    sub.next_on(&weather_a).await;
    next_mark(&mut sub, &sync).await;

    take_over_session(&publisher.connection_id(), Some(SERVICE)).await;
    sub.next_text(&status, "online").await;
    let repeated = sub.try_next_on(&weather_a, QUIET).await;
    assert!(repeated.is_none(), "the broker has it: {repeated:?}");
    // The connection works: new messages go out.
    publisher
        .send(batch(vec![observation(&b, temp(2.0))]))
        .await;
    sub.next_on(&weather_b).await;
    next_mark(&mut sub, &sync).await;

    // Like a restart of the broker without persistence: there is no mark.
    sub.client
        .publish(&sync, QoS::AtLeastOnce, true, Vec::new())
        .await
        .expect("publish request queued");
    while !sub.next_on(&sync).await.payload.is_empty() {}
    take_over_session(&publisher.connection_id(), Some(SERVICE)).await;
    sub.next_text(&status, "online").await;
    let mut snapshot = HashSet::new();
    while snapshot.len() < 2 {
        let p = sub
            .recv(WAIT)
            .await
            .expect("the whole snapshot is sent again");
        if p.topic.starts_with("weather/") {
            snapshot.insert(p.topic);
        }
    }

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[weather_a, weather_b, status, sync])
        .await;
}

fn frost(station: &StationId, transition: Transition, min: u32) -> Event {
    Event {
        id: Uuid::now_v7(),
        rule: RuleId::new("frost").expect("valid rule id"),
        station: station.clone(),
        transition,
        observed_at: at(min),
        metric: Metric::Temperature,
        window: None,
        cause: Cause::Threshold(Trigger {
            value: -0.4,
            previous_value: Some(0.3),
            threshold: 0.0,
            fetched_at: at(min),
            source: Source::MscSwob,
        }),
    }
}

#[tokio::test]
async fn event_is_published_as_cloudevent() {
    let station = test_station();
    let topic = format!("events/{station}/frost");
    let alert = format!("alerts/{station}/frost");
    let mut sub = Subscriber::connect(&[topic.as_str()]).await;
    let publisher = Running::start();
    let status = publisher.status_topic();

    let started = frost(&station, Transition::Started, 0);
    let id = started.id;
    publisher.send(Update::Events(vec![started])).await;
    let message = sub.next_on(&topic).await;
    assert!(!message.retain, "events are not retained");
    assert_eq!(message.qos, QoS::AtLeastOnce);
    let event = json(&message);
    assert_eq!(event["specversion"], "1.0");
    assert_eq!(event["type"], "frost.started");
    assert_eq!(event["subject"], station.as_str());
    assert_eq!(event["time"], "2026-12-09T18:00:00Z");
    assert_eq!(event["data"]["threshold"], 0.0);
    // The id is the one assigned to the event on creation (the same in the database and in
    // `/v1/events`).
    assert_eq!(event["id"], id.to_string());

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[status, alert]).await;
}

/// While catching up, MQTT gets the last transition of each pair (the others are in `/v1/events`),
/// once per `catch_up_events_every`, without waiting for catching up to end.
#[tokio::test]
async fn caught_up_events_are_the_last_transition_of_each_pair() {
    let station = test_station();
    let topic = format!("events/{station}/frost");
    let alert = format!("alerts/{station}/frost");
    let mut sub = Subscriber::connect(&[topic.as_str()]).await;
    let publisher = Running::start_with(|config| PublisherConfig {
        catch_up_pause: Duration::from_secs(30),
        catch_up_events_every: Duration::from_millis(500),
        ..config
    });
    let status = publisher.status_topic();
    let past = batch_of(Origin::CatchUp, vec![observation(&station, temp(-1.0))]);
    publisher.send(past).await;
    let started = frost(&station, Transition::Started, 0);
    let ended = frost(&station, Transition::Ended, 5);
    publisher
        .send(Update::Events(vec![started, ended.clone()]))
        .await;
    let first = json(&sub.next_on(&topic).await);
    assert_eq!(
        first["id"],
        ended.id.to_string(),
        "the last transition only"
    );
    let more = sub.try_next_on(&topic, Duration::from_millis(1000)).await;
    assert!(more.is_none(), "intermediate transitions are not sent");

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[status, alert]).await;
}

/// Catching up of one source was interrupted while the other keeps sending live data: the events of
/// the first go out on its own schedule, and the live batches of the second do not postpone them.
#[tokio::test]
async fn paused_catch_up_of_one_source_is_released_despite_another() {
    let live_station = test_station();
    let run = Uuid::now_v7().simple().to_string();
    let station = StationId::new("shmu", &run);
    let topic = format!("events/{station}/frost");
    let alert = format!("alerts/{station}/frost");
    let live = format!("weather/{live_station}");
    let mut sub = Subscriber::connect(&[topic.as_str()]).await;
    let publisher = Running::start_with(|config| PublisherConfig {
        catch_up_pause: Duration::from_millis(1500),
        catch_up_events_every: Duration::from_secs(60),
        ..config
    });
    let status = publisher.status_topic();
    let past = Observation {
        source: Source::Shmu,
        ..observation(&station, temp(-1.0))
    };
    let past = Batch {
        origin: Origin::CatchUp,
        observations: vec![past],
        ..Batch::new(Source::Shmu)
    };
    publisher.send(Update::Batch(Arc::new(past))).await;
    let started = frost(&station, Transition::Started, 0);
    publisher.send(Update::Events(vec![started.clone()])).await;

    let mut early = None;
    for i in 0..3 {
        let fresh = observation(&live_station, temp(i as f32));
        publisher.send(batch(vec![fresh])).await;
        early = early.or(sub.try_next_on(&topic, Duration::from_millis(300)).await);
    }
    assert!(
        early.is_none(),
        "live data of another source release nothing"
    );
    let released = json(&sub.next_on(&topic).await);
    assert_eq!(released["id"], started.id.to_string());

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[status, alert, live])
        .await;
}

/// A shutdown in the middle of catching up: its events are already in the database, and the next
/// start will not repeat them, so those that were waiting go out before `offline`.
#[tokio::test]
async fn caught_up_events_are_sent_on_stop() {
    let station = test_station();
    let topic = format!("events/{station}/frost");
    let alert = format!("alerts/{station}/frost");
    let mut sub = Subscriber::connect(&[topic.as_str()]).await;
    let publisher = Running::start_with(|config| PublisherConfig {
        catch_up_pause: Duration::from_secs(60),
        catch_up_events_every: Duration::from_secs(60),
        ..config
    });
    let status = publisher.status_topic();
    let past = batch_of(Origin::CatchUp, vec![observation(&station, temp(-1.0))]);
    publisher.send(past).await;
    let started = frost(&station, Transition::Started, 0);
    publisher.send(Update::Events(vec![started.clone()])).await;
    let early = sub.try_next_on(&topic, Duration::from_millis(500)).await;
    assert!(early.is_none(), "waits while catching up");
    publisher.stop().await;
    assert_eq!(
        json(&sub.next_on(&topic).await)["id"],
        started.id.to_string()
    );
    sub.clear_retained_and_disconnect(&[status, alert]).await;
}

#[tokio::test]
async fn rule_state_is_retained_and_follows_last_transition() {
    let station = test_station();
    let alert = format!("alerts/{station}/frost");
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut live = Subscriber::connect(&[alert.as_str()]).await;

    let started = frost(&station, Transition::Started, 0);
    let started_id = started.id;
    publisher.send(Update::Events(vec![started])).await;
    let active = json(&live.next_on(&alert).await);
    assert_eq!(active["active"], true);
    assert_eq!(active["since"], "2026-12-09T18:00:00Z");
    assert_eq!(active["event_id"], started_id.to_string());

    // A consumer that connected later learns that the frost is on without the event itself.
    let mut late = Subscriber::connect(&[alert.as_str()]).await;
    let retained = late.next_on(&alert).await;
    assert!(retained.retain, "rule state must be retained");
    assert_eq!(retained.qos, QoS::AtLeastOnce);
    assert_eq!(json(&retained)["active"], true);

    publisher
        .send(Update::Events(vec![frost(&station, Transition::Ended, 30)]))
        .await;
    let ended = json(&live.next_on(&alert).await);
    assert_eq!(ended["active"], false);
    assert_eq!(ended["since"], "2026-12-09T18:30:00Z");

    publisher.stop().await;
    late.clear_retained_and_disconnect(&[]).await;
    live.clear_retained_and_disconnect(&[alert, status]).await;
}

#[tokio::test]
async fn restored_rule_state_is_published_after_connect() {
    let station = test_station();
    let alert = format!("alerts/{station}/frost");
    let events = format!("events/{station}/frost");
    let mut sub = Subscriber::connect(&[alert.as_str(), events.as_str()]).await;

    let restored = frost(&station, Transition::Started, 0);
    let publisher = Running::start_from(RuleStates {
        transitions: vec![restored.clone()],
        ..RuleStates::default()
    });

    let message = sub.recv(WAIT).await.expect("restored rule state");
    assert_eq!(
        message.topic, alert,
        "restored state must not produce an event"
    );
    assert_eq!(json(&message)["event_id"], restored.id.to_string());

    let status = publisher.status_topic();
    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[alert, status]).await;
}

#[tokio::test]
async fn retained_state_of_retired_rule_is_cleared() {
    let station = test_station();
    let alert = format!("alerts/{station}/frost");
    // Rule state left at the broker by a previous run.
    let first = Running::start();
    first
        .send(Update::Events(vec![frost(
            &station,
            Transition::Started,
            0,
        )]))
        .await;
    let mut sub = Subscriber::connect(&[alert.as_str()]).await;
    assert_eq!(json(&sub.next_on(&alert).await)["active"], true);
    let first_status = first.status_topic();
    first.stop().await;

    // The rule was disabled: the new run clears the retained message.
    let second = Running::start_from(RuleStates {
        transitions: vec![frost(&station, Transition::Started, 0)],
        changes: retire_frost(&station),
    });
    let cleared = sub.next_on(&alert).await;
    assert!(cleared.payload.is_empty(), "retained state must be cleared");

    let second_status = second.status_topic();
    second.stop().await;
    let mut late = Subscriber::connect(&[alert.as_str()]).await;
    assert!(
        late.try_next_on(&alert, QUIET).await.is_none(),
        "nothing retained for a retired rule"
    );
    late.clear_retained_and_disconnect(&[]).await;
    sub.clear_retained_and_disconnect(&[first_status, second_status])
        .await;
}

/// The rule `frost` is no longer tracked at the station.
fn retire_frost(station: &StationId) -> RuleChanges {
    RuleChanges {
        retired: vec![(
            station.clone(),
            RuleId::new("frost").expect("valid rule id"),
        )],
        ..RuleChanges::default()
    }
}

/// Without a restart and without events: the station went silent and the retained message is
/// marked, the rule was deleted and the retained message is cleared, and a new subscriber will not
/// see it.
#[tokio::test]
async fn staleness_and_removal_update_retained_state_on_the_fly() {
    let station = test_station();
    let alert = format!("alerts/{station}/frost");
    let events = format!("events/{station}/frost");
    let mut sub = Subscriber::connect(&[alert.as_str(), events.as_str()]).await;
    let publisher = Running::start();
    publisher
        .send(Update::Events(vec![frost(
            &station,
            Transition::Started,
            0,
        )]))
        .await;
    assert_eq!(json(&sub.next_on(&events).await)["type"], "frost.started");
    assert_eq!(json(&sub.next_on(&alert).await)["stale"], false);

    publisher
        .send(Update::Freshness(vec![Freshness {
            station: station.clone(),
            rule: RuleId::new("frost").expect("valid rule id"),
            stale_since: Some(at(5)),
        }]))
        .await;
    let message = sub.recv(WAIT).await.expect("state update");
    assert_eq!(message.topic, alert, "staleness is not an event");
    let state = json(&message);
    assert_eq!(
        (&state["active"], &state["stale"]),
        (&Value::Bool(true), &Value::Bool(true))
    );

    publisher.send(Update::Rules(retire_frost(&station))).await;
    let cleared = sub.next_on(&alert).await;
    assert!(cleared.payload.is_empty(), "retained state must be cleared");
    let mut late = Subscriber::connect(&[alert.as_str()]).await;
    assert!(late.recv(QUIET).await.is_none(), "nothing is retained");

    let status = publisher.status_topic();
    publisher.stop().await;
    late.clear_retained_and_disconnect(&[]).await;
    sub.clear_retained_and_disconnect(&[status]).await;
}

/// The rule `gale` of the user `owner` started at a station. The names of the broker's test users
/// are reserved (`UserName` does not accept them: everyone knows their password), hence the
/// handmade id.
fn user_event(owner: (&str, &str), station: &StationId) -> Event {
    Event {
        rule: RuleId::new(format!("{}-gale", owner.0)).expect("valid rule id"),
        ..frost(station, Transition::Started, 5)
    }
}

/// The main access check: someone else's rule is visible neither in the live stream nor in retained
/// messages, however broad the subscription is.
#[tokio::test]
async fn rules_of_a_user_are_visible_only_to_them() {
    let station = test_station();
    let events = [ALICE, BOB].map(|owner| user_event(owner, &station));
    let [alice_alert, bob_alert] =
        [&events[0], &events[1]].map(|e| alert_topic(&e.station, &e.rule).expect("valid topic"));
    let [alice_event, bob_event] =
        [&events[0], &events[1]].map(|e| event_topic(&e.station, &e.rule).expect("valid topic"));
    let system = frost(&station, Transition::Started, 5);
    let system_event = format!("events/{station}/frost");
    let system_alert = format!("alerts/{station}/frost");

    let publisher = Running::start();
    // Not `#`: it would pull in a snapshot of all `weather/...`, while the `users` branch is
    // checked here.
    let wide = [
        format!("users/+/events/{station}/+"),
        format!("users/+/alerts/{station}/+"),
        "users/#".to_owned(),
        bob_event.clone(),
        bob_alert.clone(),
        format!("events/{station}/+"),
        format!("alerts/{station}/+"),
    ];
    let wide: Vec<&str> = wide.iter().map(String::as_str).collect();
    let mut service = Subscriber::connect(&wide).await;
    let mut alice = Subscriber::connect_as(Some(ALICE), &wide).await;
    let mut anonymous = Subscriber::connect_as(None, &wide).await;
    let mut all = events.to_vec();
    all.push(system);
    publisher.send(Update::Events(all)).await;
    // States are published last: once all of them have arrived, everything is at the broker.
    for topic in [&alice_alert, &bob_alert, &system_alert] {
        service.next_on(topic).await;
    }

    let topics = async |subscriber: &mut Subscriber| {
        let mut seen = HashSet::new();
        while let Some(p) = subscriber.recv(QUIET).await {
            // Tests run in parallel: other tests' stations do not count.
            if p.topic.contains(station.as_str()) {
                seen.insert(p.topic);
            }
        }
        seen
    };
    let public = [system_event.clone(), system_alert.clone()];
    let mine = [alice_event.clone(), alice_alert.clone()];
    let visible_to_alice: HashSet<String> = public.iter().chain(&mine).cloned().collect();
    assert_eq!(topics(&mut alice).await, visible_to_alice);
    assert_eq!(topics(&mut anonymous).await, HashSet::from(public));

    // Subscribed later: the retained message of someone else's state does not come either.
    let mut late = Subscriber::connect_as(Some(ALICE), &wide).await;
    let retained = HashSet::from([alice_alert.clone(), system_alert.clone()]);
    assert_eq!(topics(&mut late).await, retained);
    let mut late = Subscriber::connect_as(None, &wide).await;
    assert_eq!(
        topics(&mut late).await,
        HashSet::from([system_alert.clone()])
    );

    let status = publisher.status_topic();
    publisher.stop().await;
    service
        .clear_retained_and_disconnect(&[alice_alert, bob_alert, system_alert, status])
        .await;
}

/// Everyone can see the service name in `status/...`, but its connection cannot be broken by that
/// name.
#[tokio::test]
async fn stranger_cannot_disconnect_the_service_by_its_name() {
    let publisher = Running::start();
    let status = publisher.status_topic();
    let mut sub = Subscriber::connect(&[status.as_str()]).await;
    sub.next_text(&status, "online").await;

    for login in [None, Some(ALICE)] {
        take_over_session(publisher.client_id.as_str(), login).await;
    }
    // A disconnect would give `offline` (the Last Will), a reconnect one more `online`.
    let message = sub.recv(QUIET).await;
    assert!(message.is_none(), "{message:?}");

    publisher.stop().await;
    sub.clear_retained_and_disconnect(&[status]).await;
}

/// Only the service may publish: otherwise anyone could forge the weather or someone else's event.
#[tokio::test]
async fn consumers_cannot_publish() {
    let station = test_station();
    let alice_topic = format!("users/{}/alerts/{station}/x", ALICE.0);
    let weather = format!("weather/{station}");
    let mut service = Subscriber::connect(&[&alice_topic, &weather]).await;
    for login in [None, Some(ALICE)] {
        let consumer = Subscriber::connect_as(login, &["status/none"]).await;
        for topic in [&alice_topic, &weather] {
            consumer
                .client
                .publish(topic, QoS::AtLeastOnce, true, "forged")
                .await
                .expect("publish request queued");
        }
        // An MQTT 3.1.1 broker does not report a refusal: the message just reaches no one.
        consumer.clear_retained_and_disconnect(&[]).await;
    }
    assert!(service.recv(QUIET).await.is_none());
    service.clear_retained_and_disconnect(&[]).await;
}
