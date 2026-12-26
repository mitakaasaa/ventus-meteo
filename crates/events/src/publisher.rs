//! Connection to the broker and the publisher loop.
//!
//! Two tasks:
//! - **the rumqttc event loop** (`drive`) holds the connection, reconnects with a backoff and
//!   reports (re)connections through `watch`. It is a separate task because `EventLoop::poll` must
//!   not be blocked for long and should not be cancelled halfway in a `select!`;
//! - **the publisher** ([`run_publisher`]) owns the queue ([`Outbox`]), receives an [`Update`] from
//!   the processor and hands messages to the client without waiting (`try_publish`): if the broker
//!   is slow or down, values accumulate in the queue with conflation.
//!
//! An event stops being our concern only after the broker's PUBACK. Before it is sent, it is in the
//! [`Outbox`]; sent but not confirmed, it is with rumqttc (on a disconnect rumqttc moves such
//! messages to `pending` and sends them first after reconnecting). What was in the client queue at
//! the disconnect and has not been sent, `drive` takes out of `pending`: rumqttc would send it past
//! the window of unconfirmed messages. Events from there return to the [`Outbox`], the snapshot
//! restores the rest (on shutdown `offline` and DISCONNECT are queued again). If the broker has
//! lost the session, rumqttc throws `pending` away, and we resend the unconfirmed events ourselves:
//! as many as fit into the window go from `drive` straight into `pending`, the rest returns to the
//! head of the [`Outbox`] queue.
//!
//! After reconnecting not all of the (retained) state is resent, only what the broker may not have.
//! Once a minute the publisher puts a retained mark into `status/{client_id}/sync`: "everything
//! sent before number N is at the broker", since the broker processes the messages of one
//! connection in order. After connecting it asks for the mark ([`ask_broker`]): if it came back,
//! only what was sent after it goes out; if the broker came up from an older copy on disk, an old
//! mark comes back and more goes out; if there is no mark, the broker has lost everything and the
//! whole snapshot goes out. Otherwise every short network failure would cost every live subscriber
//! a repeat of all the state (hundreds of thousands of messages with 30k stations).

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use rumqttc::{
    AsyncClient, ConnectionError, Event as MqttEvent, EventLoop, LastWill, MqttOptions, Outgoing,
    Packet, Publish, QoS, Request,
};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior};
use uuid::Uuid;
use ventus_core::{Measurement, Origin, Source};

use crate::message::{self, ClientId, STATUS_OFFLINE, SyncMessage};
use crate::outbox::{Backlog, BrokerState, EncodedEvent, Full, Outbox, Qos, Sink, Status};
use crate::{RuleStates, Update};

/// Capacity of the rumqttc client's request queue. When the publisher finds it full, it waits until
/// the event loop sends a publication (`drive` reports each one, [`Notify`]): space is freed at the
/// speed of the network. It used to sleep for [`DRAIN_RETRY`], and that was the ceiling: 64
/// messages per 10 ms, ~6400 per second, so with 30k stations a one-minute batch took 5–9 s to
/// leave.
///
/// Small on purpose: on a disconnect rumqttc moves the contents of this queue (and up to 100
/// unconfirmed QoS 1 messages: events, rule states, status) into its unbounded `pending` list.
/// `drive` takes the unsent ones from the queue out of there ([`take_unsent`]), but the smaller the
/// queue, the smaller that tail. Whatever is unsent stays in the [`Outbox`], where it is conflated.
const REQUEST_CAPACITY: usize = 64;
/// How soon to retry sending if the client queue was full and there is no signal about free space
/// in it. A fallback: usually the signal comes earlier. The known case without a signal is a packet
/// id collision: rumqttc takes the request from the queue but reports `Outgoing::AwaitAck` instead
/// of `Outgoing::Publish`.
const DRAIN_RETRY: Duration = Duration::from_millis(10);
/// Capacity of the `drive` → publisher channel for events returned to the [`Outbox`]. There are at
/// most two messages per disconnect (what was unsent in the client queue and, if the broker has
/// lost the session, the unconfirmed ones beyond the window), and the publisher takes them at the
/// very first ConnAck; a full channel means that the publisher hangs (then events are lost with an
/// `error`).
const REQUEUE_CAPACITY: usize = 8;
/// How often to log the publisher's counters.
const STATS_INTERVAL: Duration = Duration::from_secs(60);

/// Login at the broker.
#[derive(Clone)]
pub struct Credentials {
    pub username: String,
    pub password: String,
}

/// Without the password: the config gets into logs.
impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct PublisherConfig {
    pub host: String,
    pub port: u16,
    /// `None`: connect without a login.
    pub credentials: Option<Credentials>,
    /// Name of the service: the status topic `status/{client_id}` and the beginning of the client
    /// id of the connection.
    pub client_id: ClientId,
    /// At least 1 s (a limitation of rumqttc).
    pub keep_alive: Duration,
    /// How long to keep sending what has accumulated on shutdown before disconnecting.
    pub shutdown_timeout: Duration,
    /// How many events to keep while the broker is down; beyond that the oldest are dropped.
    pub max_queued_events: usize,
    /// How long rule states wait for catching up to continue. Chunks come every few seconds; a
    /// longer silence means that the source has stopped responding, and rule states (including "the
    /// data is stale") must not be held until it is back. Caught-up metric values wait for live
    /// data in any case.
    pub catch_up_pause: Duration,
    /// How often to send the events of catching up while it is running: the last transition of each
    /// pair ([`Outbox::release_events`]). Less often means fewer messages for a consumer, but a
    /// crash of weatherd loses for MQTT more transitions that are already in the database.
    pub catch_up_events_every: Duration,
    /// How often to mark at the broker up to where the state has been sent ([`Outbox::mark`]).
    /// After a disconnect whatever left after the last mark is resent.
    pub mark_every: Duration,
    /// How long to wait for the mark from the broker after connecting; if it does not come, the
    /// whole snapshot is sent.
    pub sync_timeout: Duration,
    /// Pause after the first failed connection attempt; then it doubles up to `max_backoff`.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl PublisherConfig {
    /// Client id of the connection. The broker does not keep two clients with the same id: the
    /// second one kicks out the first, whoever it is, and even an anonymous client would guess the
    /// id `weatherd`. So a hash of the login and the password is added to the name: without the
    /// password the id cannot be guessed.
    ///
    /// A hash rather than a random number, so that the id survives a restart. Otherwise a
    /// connection that broke without the broker noticing (the host was switched off) would live
    /// next to the new one and later publish its Last Will, `offline` on top of `online`, and a
    /// second instance of the service would not kick out the first.
    pub fn connection_id(&self) -> String {
        let Some(Credentials { username, password }) = &self.credentials else {
            return self.client_id.to_string();
        };
        let mut hash = Sha256::new();
        // A zero byte separates the parts: otherwise "ab" + "c" and "a" + "bc" would give the same
        // id.
        for part in ["ventus mqtt client id", username, password] {
            hash.update(part);
            hash.update([0]);
        }
        let hash = hash.finalize();
        let secret: String = hash[..16].iter().map(|b| format!("{b:02x}")).collect();
        format!("{}-{secret}", self.client_id)
    }
}

impl Default for PublisherConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_owned(),
            port: 1883,
            credentials: None,
            client_id: ClientId::default(),
            keep_alive: Duration::from_secs(30),
            // Together with the writer's final flush this fits into the 10 s of `docker stop`.
            shutdown_timeout: Duration::from_secs(3),
            max_queued_events: 10_000,
            catch_up_pause: Duration::from_secs(60),
            catch_up_events_every: Duration::from_secs(30),
            mark_every: Duration::from_secs(60),
            sync_timeout: Duration::from_secs(5),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }
}

/// Connection state that the event loop reports to the publisher.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Connection {
    connected: bool,
    /// Grows on every ConnAck: this way the publisher does not miss a reconnection that happened
    /// between two checks (`connected` would look unchanged).
    epoch: u64,
    /// The broker has kept the session (from the last ConnAck).
    session_present: bool,
}

/// Aborts the task when its owner is dropped: the event loop does not outlive the publisher,
/// otherwise the connection to the broker would remain hanging after the publisher is cancelled.
struct AbortOnDrop<T = ()>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Asks the broker for the mark: what it still has of the state that was sent. If there is no
/// answer, [`BrokerState::Unknown`], and the whole snapshot is sent.
///
/// Without a session (`session_present`) the mark cannot be trusted: rumqttc has thrown the
/// unconfirmed rule states away, and the previous disconnect could have hit the middle of resending
/// them, so the broker is left with an old transition although the mark confirms a new one.
async fn ask_broker(config: PublisherConfig, run: Uuid, session_present: bool) -> BrokerState {
    match tokio::time::timeout(config.sync_timeout, read_mark(&config, run)).await {
        Ok(Ok(BrokerState::UpTo(_))) if !session_present => BrokerState::Unknown,
        Ok(Ok(state)) => state,
        Ok(Err(error)) => {
            tracing::warn!(%error, "cannot read the state mark from the broker");
            BrokerState::Unknown
        }
        Err(_) => {
            tracing::warn!("broker did not return the state mark in time");
            BrokerState::Unknown
        }
    }
}

/// The subscription returns the retained mark, and the probe right after it returns an answer even
/// when there is no mark (SUBACK is not a boundary: a retained message can come both before and
/// after it).
///
/// In a separate short connection: in the main one the subscription would take a packet id in the
/// middle of the window of unconfirmed messages, and after a disconnect rumqttc would resend events
/// out of order. The mark is read after the main connection is up, so the broker has already closed
/// the previous one and will accept nothing new from it.
async fn read_mark(
    config: &PublisherConfig,
    run: Uuid,
) -> Result<BrokerState, Box<ConnectionError>> {
    let id = format!("{}-sync", config.connection_id());
    let (client, mut eventloop) = AsyncClient::new(login_options(config, id), 4);
    let topic = message::sync_topic(&config.client_id);
    let probe = SyncMessage::Probe { run }.encode();
    // The queue for 4 requests is empty: there is space. They leave when the broker answers the
    // CONNECT.
    let _ = client.try_subscribe(topic.as_str(), QoS::AtMostOnce);
    let _ = client.try_publish(topic, QoS::AtMostOnce, false, probe);
    let mut state = BrokerState::Empty;
    loop {
        let MqttEvent::Incoming(Packet::Publish(p)) = eventloop.poll().await.map_err(Box::new)?
        else {
            continue;
        };
        match SyncMessage::decode(&p.payload) {
            Some(SyncMessage::Mark { run: r, seq }) if r == run => state = BrokerState::UpTo(seq),
            Some(SyncMessage::Probe { run: r }) if r == run => break,
            // A probe of another run: it has already stopped and does not need the answer.
            Some(SyncMessage::Probe { .. }) => {}
            // The mark of a previous run or something unintelligible: what the broker has is
            // unknown.
            Some(SyncMessage::Mark { .. }) | None => state = BrokerState::Unknown,
        }
    }
    let _ = client.try_disconnect();
    while !matches!(
        eventloop.poll().await,
        Ok(MqttEvent::Outgoing(Outgoing::Disconnect)) | Err(_)
    ) {}
    Ok(state)
}

/// Waits for the broker's answer; if there is nothing to ask, `None` (the `select!` branch is
/// disabled).
async fn answer(sync: &mut Option<AbortOnDrop<BrokerState>>) -> Option<BrokerState> {
    let answer = (&mut sync.as_mut()?.0).await;
    *sync = None;
    // The task is not cancelled while it is here, so only a panic could be an error.
    Some(answer.unwrap_or(BrokerState::Unknown))
}

/// Queues the state that the broker may not have.
fn resend(outbox: &mut Outbox, broker: BrokerState) {
    let (stations, alerts) = outbox.resend(broker);
    tracing::info!(?broker, stations, alerts, "state sent again after connect");
}

/// The rumqttc client as a [`Sink`].
struct ClientSink<'a>(&'a AsyncClient);

impl Sink for ClientSink<'_> {
    fn try_publish(
        &mut self,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
        qos: Qos,
    ) -> Result<(), Full> {
        let qos = match qos {
            Qos::AtMostOnce => QoS::AtMostOnce,
            Qos::AtLeastOnce => QoS::AtLeastOnce,
        };
        // An error means that the client queue is full (or the event loop has already stopped): we
        // retry later. Topics are checked when they are built, so an "invalid topic" does not
        // happen here.
        self.0
            .try_publish(topic, qos, retain, payload)
            .map_err(|_| Full)
    }
}

/// The publisher loop. Ends when `rx` is closed (the processor has stopped): sends what has
/// accumulated (for no longer than `shutdown_timeout`), publishes `offline` and disconnects. A
/// broker that is down does not stop the publisher, it reconnects by itself.
///
/// `rule_states` is the state of the rules at startup: the last transitions from the database (the
/// retained `alerts/...` of the snapshot, they produce no events) and what has changed since the
/// previous run. `measurements` are the latest measurements from the database: the previous values
/// in station messages; `weather/...` older than them is not published.
pub async fn run_publisher(
    config: PublisherConfig,
    rule_states: RuleStates,
    measurements: Vec<Measurement>,
    mut rx: mpsc::Receiver<Update>,
) {
    let (client, eventloop) = AsyncClient::new(mqtt_options(&config), REQUEST_CAPACITY);
    let (conn_tx, mut conn_rx) = watch::channel(Connection::default());
    let (requeue_tx, mut requeue_rx) = mpsc::channel(REQUEUE_CAPACITY);
    // The event loop has sent a publication: there is space in the client queue.
    let room = Arc::new(Notify::new());
    let mut driver = AbortOnDrop(tokio::spawn(drive(
        eventloop,
        conn_tx,
        requeue_tx,
        Arc::clone(&room),
        config.clone(),
    )));
    let mut outbox = Outbox::new(&config.client_id, config.max_queued_events);
    outbox.restore_values(&measurements);
    drop(measurements);
    outbox.restore_alerts(rule_states.transitions);
    outbox.apply_rule_changes(rule_states.changes);
    let mut seen_epoch = 0;
    // The question to the broker about what it still has of the state: after every connection.
    let mut sync: Option<AbortOnDrop<BrokerState>> = None;
    // Until when to wait for the next catch-up batch, by source, for those that are catching up.
    let mut catch_up_until: Vec<(Source, Instant)> = Vec::new();
    let mut stats_ticker = ticker(STATS_INTERVAL);
    let mut catch_up_events_ticker = ticker(config.catch_up_events_every);
    let mut mark_ticker = ticker(config.mark_every);
    // Handed to the client since the last report.
    let mut sent = 0;
    let mut stats_since = std::time::Instant::now();

    loop {
        let connected = conn_rx.borrow().connected;
        let retry_drain = connected && !outbox.is_idle();
        tokio::select! {
            update = rx.recv() => match update {
                Some(update) => apply_update(
                    update,
                    &mut outbox,
                    &mut catch_up_until,
                    config.catch_up_pause,
                ),
                None => break,
            },
            changed = conn_rx.changed() => {
                if changed.is_err() {
                    // The event loop does not end by itself while we hold the client, so this is a
                    // panic.
                    match (&mut driver.0).await {
                        Err(error) => tracing::error!(%error, "mqtt event loop failed, publisher stops"),
                        Ok(()) => tracing::error!("mqtt event loop stopped unexpectedly, publisher stops"),
                    }
                    return;
                }
                // The connection itself is handled by `follow_connection` below.
                conn_rx.borrow_and_update();
            }
            () = room.notified(), if retry_drain => {}
            () = tokio::time::sleep(DRAIN_RETRY), if retry_drain => {}
            Some(()) = wait_until(catch_up_until.iter().map(|(_, until)| *until).min()) => {
                release_paused(&mut outbox, &mut catch_up_until);
            }
            // Without a connection the events wait on their pairs: in the queue the limit would
            // trim them.
            _ = catch_up_events_ticker.tick(), if connected => outbox.release_events(),
            _ = mark_ticker.tick() => outbox.mark(),
            Some(broker) = answer(&mut sync) => resend(&mut outbox, broker),
            _ = stats_ticker.tick() => {
                let connected = conn_rx.borrow().connected;
                report_stats(&outbox, connected, &mut sent, &mut stats_since);
            }
        }
        let previous_epoch = seen_epoch;
        let connected = follow_connection(&conn_rx, &mut seen_epoch, &mut requeue_rx, &mut outbox);
        if seen_epoch != previous_epoch {
            // The previous question, if it has no answer yet, is cancelled: it is about a past
            // connection.
            let session_present = conn_rx.borrow().session_present;
            let ask = ask_broker(config.clone(), outbox.run(), session_present);
            sync = Some(AbortOnDrop(tokio::spawn(ask)));
        }
        if connected {
            sent += outbox.drain(&mut ClientSink(&client));
        } else {
            // The event queue has a limit only while the broker is down: with a live connection a
            // burst goes out in full.
            outbox.drop_excess_events();
        }
    }
    // The last, incomplete period; `shutdown` logs what is sent on shutdown itself.
    let connected = conn_rx.borrow().connected;
    report_stats(&outbox, connected, &mut sent, &mut stats_since);
    // A shutdown in the middle of catching up: the writer writes its events to the database, and
    // the next start will not repeat them, so those that were waiting go out now.
    outbox.release_events();
    // The broker has not answered yet: everything has to be resent (as much as we have time for).
    if sync.take().is_some() {
        resend(&mut outbox, BrokerState::Unknown);
    }

    shutdown(
        &config,
        &client,
        &mut outbox,
        &mut conn_rx,
        &mut requeue_rx,
        &room,
        &mut driver,
    )
    .await;
}

/// Ticks every `period` (at least 1 ms: tokio panics on zero), for the first time after one period.
fn ticker(period: Duration) -> Interval {
    let period = period.max(Duration::from_millis(1));
    let mut ticker = tokio::time::interval_at(Instant::now() + period, period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

/// Passes an update from the processor to the outbox. `catch_up_until` is until when to wait for
/// the next catch-up batch, by source: a batch of catching up moves it, live data ends the wait.
fn apply_update(
    update: Update,
    outbox: &mut Outbox,
    catch_up_until: &mut Vec<(Source, Instant)>,
    catch_up_pause: Duration,
) {
    match update {
        Update::Batch(batch) => {
            outbox.observe_batch(&batch);
            if matches!(batch.origin, Origin::Live | Origin::CatchUp) {
                catch_up_until.retain(|(source, _)| *source != batch.source);
            }
            if batch.origin == Origin::CatchUp {
                let until = Instant::now() + catch_up_pause;
                catch_up_until.push((batch.source, until));
            }
            // `batch` is released here: the writer will be able to take it without a copy.
        }
        Update::Events(events) => {
            for event in events {
                outbox.push_event(event);
            }
        }
        Update::Freshness(changes) => outbox.set_freshness(changes),
        Update::Rules(changes) => outbox.apply_rule_changes(changes),
    }
}

/// Sends the rule states of the sources whose catching up has paused for too long.
fn release_paused(outbox: &mut Outbox, catch_up_until: &mut Vec<(Source, Instant)>) {
    let now = Instant::now();
    catch_up_until.retain(|&(source, until)| {
        let waiting = until > now;
        if !waiting {
            outbox.release_rules(source);
        }
        waiting
    });
}

/// Logs the counters and resets them to zero: `sent` is how much was handed to the client in the
/// period since `since`.
fn report_stats(
    outbox: &Outbox,
    connected: bool,
    sent: &mut usize,
    since: &mut std::time::Instant,
) {
    let period = std::mem::replace(since, std::time::Instant::now());
    let (stations, alerts) = outbox.keys();
    let backlog = outbox.backlog();
    tracing::info!(
        period_ms = u64::try_from(period.elapsed().as_millis()).unwrap_or(u64::MAX),
        sent = std::mem::take(sent),
        stations,
        alerts,
        queued_values = backlog.states,
        queued_alerts = backlog.alerts,
        queued_events = backlog.events,
        connected,
        "mqtt publisher stats"
    );
}

/// Consults the connection before every send rather than relying on the last `watch` notification:
/// otherwise after a disconnect the publisher would hand new events to the client before returning
/// the old ones that `drive` took from it. After a new connection it returns them to the queue and
/// queues `online`; [`ask_broker`] tells what to resend of the state. `true`: there is a
/// connection, sending is possible.
fn follow_connection(
    conn_rx: &watch::Receiver<Connection>,
    seen_epoch: &mut u64,
    requeue_rx: &mut mpsc::Receiver<Vec<EncodedEvent>>,
    outbox: &mut Outbox,
) -> bool {
    let conn = *conn_rx.borrow();
    if conn.epoch != *seen_epoch {
        *seen_epoch = conn.epoch;
        // `drive` puts events into the channel before it reports the connection: once the
        // connection is visible, so are they, and they are queued before the first send.
        take_back(requeue_rx, outbox);
        outbox.on_connected();
    }
    conn.connected
}

/// Returns to the head of the queue the events that `drive` took from the client.
fn take_back(requeue_rx: &mut mpsc::Receiver<Vec<EncodedEvent>>, outbox: &mut Outbox) {
    while let Ok(events) = requeue_rx.try_recv() {
        outbox.requeue_events(events);
    }
}

/// Waits for the moment `at`; `None` gives `None` at once (the `select!` branch is disabled).
async fn wait_until(at: Option<Instant>) -> Option<()> {
    tokio::time::sleep_until(at?).await;
    Some(())
}

/// A normal shutdown: sends what has accumulated, publishes `offline` and disconnects (DISCONNECT).
/// If there was not enough time or no connection, `offline` appears anyway: the broker publishes
/// the Last Will when the connection is closed without DISCONNECT.
///
/// A disconnect in the middle of a shutdown: `drive` takes everything unsent from the client,
/// events return here, `offline` and DISCONNECT are dropped. After reconnecting (if there is time)
/// everything leaves again in the same order and through the window of unconfirmed messages; the
/// snapshot is not queued. Otherwise events from the client queue and `offline` would get packet
/// ids of messages not yet confirmed and overwrite one another, and DISCONNECT would leave without
/// `offline`, and without the Last Will.
async fn shutdown(
    config: &PublisherConfig,
    client: &AsyncClient,
    outbox: &mut Outbox,
    conn_rx: &mut watch::Receiver<Connection>,
    requeue_rx: &mut mpsc::Receiver<Vec<EncodedEvent>>,
    room: &Notify,
    driver: &mut AbortOnDrop,
) {
    let deadline = Instant::now() + config.shutdown_timeout;
    let mut sink = ClientSink(client);
    let mut seen_epoch = conn_rx.borrow_and_update().epoch;
    // `offline` and DISCONNECT were handed to the client in the current connection.
    let mut disconnect_queued = false;
    loop {
        // First the connection, then the channel: `drive` puts events there before it reports the
        // connection.
        let conn = *conn_rx.borrow_and_update();
        take_back(requeue_rx, outbox);
        if conn.epoch != seen_epoch {
            seen_epoch = conn.epoch;
            disconnect_queued = false;
        }
        if conn.connected && !disconnect_queued {
            // 1. Send what has accumulated.
            outbox.drain(&mut sink);
            if outbox.is_idle() {
                // 2. An explicit `offline`: on a normal DISCONNECT the broker does not publish the
                //    Last Will.
                // 3. DISCONNECT is queued in the client after all publications: the event loop sends
                //    them in order and ends on `Outgoing::Disconnect`.
                outbox.set_status(Status::Offline);
                if outbox.send_status(&mut sink).is_ok() && client.try_disconnect().is_ok() {
                    disconnect_queued = true;
                }
            }
        }
        let waiting = conn.connected && !disconnect_queued;
        tokio::select! {
            result = &mut driver.0 => {
                if let Err(error) = result {
                    tracing::error!(%error, "mqtt event loop failed during disconnect");
                }
                break;
            }
            changed = conn_rx.changed() => {
                if changed.is_err() {
                    // The event loop is ending: wait for its result.
                    if let Ok(Err(error)) = tokio::time::timeout_at(deadline, &mut driver.0).await {
                        tracing::error!(%error, "mqtt event loop failed during disconnect");
                    }
                    break;
                }
            }
            () = room.notified(), if waiting => {}
            () = tokio::time::sleep(DRAIN_RETRY), if waiting => {}
            () = tokio::time::sleep_until(deadline) => {
                tracing::warn!("mqtt disconnect did not complete in time");
                break;
            }
        }
    }

    take_back(requeue_rx, outbox);
    let unsent = outbox.backlog();
    if unsent != Backlog::default() {
        tracing::warn!(
            states = unsent.states,
            alerts = unsent.alerts,
            events = unsent.events,
            "publisher stops with unsent messages"
        );
    }
    tracing::info!("publisher stops");
}

/// The address and the login of the broker, for a connection with the given client id.
fn login_options(config: &PublisherConfig, connection_id: String) -> MqttOptions {
    let mut options = MqttOptions::new(connection_id, config.host.as_str(), config.port);
    if let Some(Credentials { username, password }) = &config.credentials {
        options.set_credentials(username.as_str(), password.as_str());
    }
    options
}

/// Options of the main connection.
fn mqtt_options(config: &PublisherConfig) -> MqttOptions {
    let mut options = login_options(config, config.connection_id());
    options
        // rumqttc panics on a keep alive of less than a second.
        .set_keep_alive(config.keep_alive.max(Duration::from_secs(1)))
        // The session at the broker survives a disconnect: rumqttc resends unconfirmed QoS 1
        // messages after reconnecting (this matters for events). If the broker has lost the
        // session, `drive` sends the events again. With a clean session that would happen on every
        // disconnect.
        .set_clean_session(false)
        .set_last_will(LastWill::new(
            message::status_topic(&config.client_id),
            STATUS_OFFLINE,
            QoS::AtLeastOnce,
            true,
        ));
    options
}

/// Runs the rumqttc event loop: holds the connection and reconnects with a backoff. Reports every
/// publication sent through `room`: there is space in the client queue.
async fn drive(
    mut eventloop: EventLoop,
    conn: watch::Sender<Connection>,
    requeue: mpsc::Sender<Vec<EncodedEvent>>,
    room: Arc<Notify>,
    config: PublisherConfig,
) {
    let mut failures: u32 = 0;
    // How many messages rumqttc put aside at the disconnect to resend after reconnecting.
    let mut unsent_at_disconnect = 0;
    // The events among them: if the broker loses the session, rumqttc throws them away, and we send
    // them again (the id in the payload is the same, consumers drop the duplicate).
    let mut unacked_events: Vec<Publish> = Vec::new();
    // DISCONNECT has been sent: we wait for the broker to close the connection.
    let mut disconnecting = false;
    loop {
        match eventloop.poll().await {
            Ok(MqttEvent::Incoming(Packet::ConnAck(ack))) => {
                if !ack.session_present && unsent_at_disconnect > 0 {
                    let events = std::mem::take(&mut unacked_events);
                    // Before `conn.send_modify`: some of the events return to the publisher, and it
                    // takes them when it sees the connection.
                    restore_lost_session(&mut eventloop, events, unsent_at_disconnect, &requeue);
                }
                unacked_events.clear();
                unsent_at_disconnect = 0;
                failures = 0;
                conn.send_modify(|c| {
                    c.connected = true;
                    c.epoch += 1;
                    c.session_present = ack.session_present;
                });
                tracing::info!(
                    host = %config.host,
                    port = config.port,
                    client_id = %config.client_id,
                    "mqtt connected"
                );
            }
            // A request was taken from the client queue and written to the network. A publisher
            // waiting for space wakes up; one that is not waiting wakes up once in vain (only one
            // permit accumulates).
            Ok(MqttEvent::Outgoing(Outgoing::Publish(_))) => room.notify_one(),
            Ok(MqttEvent::Outgoing(Outgoing::Disconnect)) => {
                // The socket is not closed at once: it still has unread PUBACKs, and Linux turns a
                // close with unread incoming data into an RST instead of a FIN. On an RST the
                // broker discards the tail of the stream it has not read yet: the last
                // publications, `offline` and DISCONNECT itself (then the Last Will fires). So we
                // read until the broker closes the connection itself: after DISCONNECT it is
                // obliged to.
                disconnecting = true;
                conn.send_if_modified(|c| std::mem::replace(&mut c.connected, false));
            }
            Ok(_) => {}
            // All clients are gone: there is no one left to publish.
            Err(ConnectionError::RequestsDone) => return,
            // The broker closed the connection after our DISCONNECT: the normal end.
            Err(_) if disconnecting => {
                tracing::info!("mqtt disconnected");
                return;
            }
            Err(error) => {
                // At once: the publisher stops handing new messages to the client.
                let was_connected =
                    conn.send_if_modified(|c| std::mem::replace(&mut c.connected, false));
                failures = failures.saturating_add(1);
                let pause = backoff(config.initial_backoff, config.max_backoff, failures);
                tracing::warn!(
                    %error,
                    host = %config.host,
                    port = config.port,
                    failures,
                    retry_in_ms = pause.as_millis() as u64,
                    "{}",
                    if was_connected { "mqtt connection lost" } else { "mqtt connection failed" }
                );
                tokio::time::sleep(pause).await;
                return_unsent(&mut eventloop, &requeue);
                unsent_at_disconnect = eventloop.pending.len();
                unacked_events = unacked_events_in(&eventloop.pending);
            }
        }
    }
}

/// The broker has not kept the session (it expired, or a restart without persistence): rumqttc has
/// already thrown the `dropped` pending messages away. The snapshot restores the status and the
/// state, and the unconfirmed `events` among them we send again ourselves: as many as fit into the
/// window go first, as rumqttc would have sent them, the rest goes from the outbox right after
/// `online`.
fn restore_lost_session(
    eventloop: &mut EventLoop,
    events: Vec<Publish>,
    dropped: usize,
    requeue: &mpsc::Sender<Vec<EncodedEvent>>,
) {
    let (resent, rest) = resend_in_new_session(eventloop, events);
    let requeued = rest.len();
    if !rest.is_empty() && requeue.try_send(rest).is_err() {
        tracing::error!(
            lost_events = requeued,
            "publisher does not take back unacknowledged events, they are lost"
        );
    }
    tracing::warn!(
        dropped,
        resent_events = resent,
        requeued_events = requeued,
        "broker lost mqtt session: unacknowledged events are sent again, \
         state is republished by snapshot"
    );
}

/// After a disconnect and the pause that follows it, returns to the publisher the events that
/// rumqttc has not sent ([`take_unsent`]).
///
/// On a connection error rumqttc has already moved the unconfirmed messages and the contents of the
/// client queue into `pending`. But the publisher could have been handing messages to the client at
/// the very moment of the disconnect: during the pause it has finished, and `clean` (there is no
/// network any more) drains the rest of the queue into `pending`. On failed connection attempts it
/// changes nothing.
fn return_unsent(eventloop: &mut EventLoop, requeue: &mpsc::Sender<Vec<EncodedEvent>>) {
    eventloop.clean();
    let collision = eventloop.state.collision.take();
    let unsent = take_unsent(&mut eventloop.pending, collision);
    let requeued = unsent.events.len();
    // The publisher takes them when it sees the next connection, before it starts sending and
    // before the rest of the unconfirmed ones if the session is lost.
    if requeued > 0 && requeue.try_send(unsent.events).is_err() {
        tracing::error!(
            lost_events = requeued,
            "publisher does not take back unsent events, they are lost"
        );
    }
    if requeued > 0 || unsent.dropped > 0 {
        tracing::info!(
            requeued_events = requeued,
            dropped = unsent.dropped,
            "unsent messages are taken back from the mqtt client"
        );
    }
}

/// An event taken from rumqttc in the form in which the [`Outbox`] keeps it.
fn encoded_event(publish: Publish) -> EncodedEvent {
    EncodedEvent {
        topic: publish.topic,
        payload: publish.payload.to_vec(),
    }
}

/// What [`take_unsent`] took from rumqttc.
#[derive(Debug, Default)]
struct Unsent {
    /// Events in the order of creation, back to the [`Outbox`].
    events: Vec<EncodedEvent>,
    /// How many of the others were dropped: state and status (the snapshot restores them) and, on
    /// shutdown, `offline` and DISCONNECT (the shutdown queues them again).
    dropped: usize,
}

/// After a disconnect takes from rumqttc what has not reached the network yet: publications without
/// a packet id from `pending` (the contents of the client queue) and the "collided" message
/// (`collision`: it was waiting for a free packet id).
///
/// After reconnecting rumqttc sends `pending` past the window of unconfirmed messages and assigns
/// packet ids in a circle `1..=inflight`. Unconfirmed messages of the previous session occupy their
/// ids, and a message from the queue would get one already taken. rumqttc holds one such message,
/// each next one overwrites it, so events would be lost silently, even when the broker has kept the
/// session. In the [`Outbox`] the window is respected: the client takes a new message only when
/// there is space in the window.
///
/// Events are returned to the publisher; state (`weather/...`, `alerts/...`) and status are
/// dropped, since after reconnecting the snapshot sends everything known and `online`. DISCONNECT
/// (it happens only on shutdown) is dropped too: sent after reconnecting, it would leave before the
/// returned events and `offline`, while the shutdown, on seeing the new connection, queues
/// `offline` and DISCONNECT again, after the events. Other requests remain.
fn take_unsent(pending: &mut VecDeque<Request>, collision: Option<Publish>) -> Unsent {
    let mut unsent = Unsent::default();
    let requests = std::mem::take(pending);
    // The collided one is older than everything still in the queue: rumqttc took it first. It
    // already has a packet id but has not reached the network.
    let collision = collision.map(|mut p| {
        p.pkid = 0;
        Request::Publish(p)
    });
    for request in collision.into_iter().chain(requests) {
        match request {
            Request::Publish(p) if p.pkid == 0 => {
                if message::is_event_topic(&p.topic) {
                    unsent.events.push(encoded_event(p));
                } else {
                    unsent.dropped += 1;
                }
            }
            Request::Disconnect(_) => unsent.dropped += 1,
            other => pending.push_back(other),
        }
    }
    unsent
}

/// Events among the requests that rumqttc put aside at the disconnect. The payload is `Bytes`, a
/// copy is cheap.
fn unacked_events_in<'a>(pending: impl IntoIterator<Item = &'a Request>) -> Vec<Publish> {
    pending
        .into_iter()
        .filter_map(|request| match request {
            Request::Publish(p) if message::is_event_topic(&p.topic) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

/// Puts events at the beginning of the new session, no more than fit into the window of unconfirmed
/// messages; returns how many were put there and the rest (for the [`Outbox`]).
///
/// rumqttc sends pending messages without checking the window and assigns packet ids in a circle
/// `1..=inflight`: beyond the window an event would get the id of one not yet confirmed. rumqttc
/// holds one such "collided" message, each next one overwrites it, so events would be lost
/// silently. The rest goes through the client queue, where the window is respected. The window is
/// used minus one: in a new session all ids are free, and the margin is for the case when rumqttc
/// holds something. The packet id of the previous session is reset: rumqttc assigns a new one.
fn resend_in_new_session(
    eventloop: &mut EventLoop,
    mut events: Vec<Publish>,
) -> (usize, Vec<EncodedEvent>) {
    let window = usize::from(eventloop.mqtt_options.inflight())
        .saturating_sub(1)
        .max(1);
    let rest = events
        .split_off(window.min(events.len()))
        .into_iter()
        .map(encoded_event)
        .collect();
    let resent = events.len();
    for mut publish in events {
        publish.pkid = 0;
        publish.dup = false;
        eventloop.pending.push_back(Request::Publish(publish));
    }
    (resent, rest)
}

/// `initial * 2^(failures-1)`, but no more than `max`.
fn backoff(initial: Duration, max: Duration, failures: u32) -> Duration {
    let factor = 2u32.saturating_pow(failures.saturating_sub(1).min(16));
    initial.saturating_mul(factor).min(max)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_id_is_stable_and_depends_on_the_password() {
        let id = |username: &str, password: &str| {
            PublisherConfig {
                credentials: Some(Credentials {
                    username: username.to_owned(),
                    password: password.to_owned(),
                }),
                ..PublisherConfig::default()
            }
            .connection_id()
        };
        let secret = id("weatherd", "hunter2");
        assert_eq!(secret, id("weatherd", "hunter2"));
        assert_eq!(secret.len(), "weatherd-".len() + 32);
        assert!(secret.starts_with("weatherd-"));
        assert_ne!(secret, id("weatherd", "hunter3"));
        assert_ne!(secret, id("weatherdh", "unter2"));
        assert_eq!(PublisherConfig::default().connection_id(), "weatherd");
    }

    #[test]
    fn debug_of_the_config_hides_the_password() {
        let config = PublisherConfig {
            credentials: Some(Credentials {
                username: "weatherd".to_owned(),
                password: "hunter2".to_owned(),
            }),
            ..PublisherConfig::default()
        };
        let text = format!("{config:?}");
        assert!(text.contains("username"));
        assert!(!text.contains("hunter2"));
    }

    #[test]
    fn backoff_doubles_from_initial_and_is_capped() {
        let (i, max) = (Duration::from_secs(1), Duration::from_secs(30));
        assert_eq!(backoff(i, max, 1), Duration::from_secs(1));
        assert_eq!(backoff(i, max, 2), Duration::from_secs(2));
        assert_eq!(backoff(i, max, 5), Duration::from_secs(16));
        assert_eq!(backoff(i, max, 6), max);
        assert_eq!(backoff(i, max, u32::MAX), max);
    }

    #[test]
    fn only_events_are_kept_from_pending_requests() {
        let pending = [
            Request::Publish(Publish::new("status/weatherd", QoS::AtLeastOnce, "online")),
            Request::Publish(Publish::new("events/msc-a/frost", QoS::AtLeastOnce, "{}")),
            Request::Publish(Publish::new("alerts/msc-a/frost", QoS::AtLeastOnce, "{}")),
            Request::Publish(Publish::new("weather/msc-a", QoS::AtMostOnce, "{}")),
            Request::PingReq(rumqttc::PingReq),
        ];
        let kept = unacked_events_in(&pending);
        let topics: Vec<_> = kept.iter().map(|p| p.topic.as_str()).collect();
        assert_eq!(topics, ["events/msc-a/frost"]);
    }

    #[test]
    fn unsent_messages_are_taken_back_and_sent_ones_stay() {
        let publish = |topic: &str, qos, pkid| {
            let mut p = Publish::new(topic, qos, "{}");
            p.pkid = pkid;
            Request::Publish(p)
        };
        let mut pending: VecDeque<Request> = [
            // Sent before the disconnect, not confirmed: rumqttc resends them with their own ids.
            publish("events/msc-a/frost", QoS::AtLeastOnce, 7),
            publish("alerts/msc-a/frost", QoS::AtLeastOnce, 8),
            // From the client queue: never reached the network.
            publish("events/msc-b/frost", QoS::AtLeastOnce, 0),
            publish("alerts/msc-b/frost", QoS::AtLeastOnce, 0),
            publish("weather/msc-b", QoS::AtMostOnce, 0),
            publish("status/weatherd", QoS::AtLeastOnce, 0),
            publish("users/alice/events/msc-b/gale", QoS::AtLeastOnce, 0),
            Request::Disconnect(rumqttc::Disconnect),
            Request::PubRel(rumqttc::PubRel::new(3)),
        ]
        .into();
        let mut collision = Publish::new("events/msc-c/frost", QoS::AtLeastOnce, "{}");
        collision.pkid = 9;

        let unsent = take_unsent(&mut pending, Some(collision));
        let topics: Vec<_> = unsent.events.iter().map(|e| e.topic.as_str()).collect();
        assert_eq!(
            topics,
            [
                "events/msc-c/frost",
                "events/msc-b/frost",
                "users/alice/events/msc-b/gale"
            ]
        );
        // State, status and DISCONNECT.
        assert_eq!(unsent.dropped, 4);
        let left: Vec<_> = pending
            .iter()
            .map(|r| match r {
                Request::Publish(p) => p.topic.as_str(),
                _ => "other",
            })
            .collect();
        assert_eq!(left, ["events/msc-a/frost", "alerts/msc-a/frost", "other"]);
    }

    #[test]
    fn options_use_persistent_session_and_offline_last_will() {
        let config = PublisherConfig::default();
        let options = mqtt_options(&config);
        assert!(!options.clean_session());
        let will = options.last_will().expect("last will is set");
        assert_eq!(will.topic, "status/weatherd");
        assert_eq!(will.message.as_ref(), b"offline");
        assert!(will.retain);
    }
}
