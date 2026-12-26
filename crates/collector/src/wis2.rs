//! WIS 2.0, the system through which weather services exchange data: an MQTT subscription to a WMO
//! broker (`globalbroker.meteo.fr`), SYNOP reports in BUFR right inside the messages.
//!
//! The only source that sends data itself. The collecting loop does not see that: a separate task
//! (`listen`) holds the subscription and puts messages into a channel, and [`Provider::poll`] takes
//! what has accumulated. Specifics (more in `docs/develop/source-notes/wis2.md`):
//! - the broker does not return the past: what came while there was no connection is lost. There is
//!   no archive;
//! - stations send once an hour, all at the same time, so an empty poll between the measurement
//!   times is normal;
//! - several WMO caches send each report, a copy each;
//! - we take only the `core` section: open data without restrictions on its use;
//! - a country is a `centre-id` in the topic: `at-geosphere`, `rs-rhmz`.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use chrono::{DateTime, TimeDelta, Utc};
use rumqttc::tokio_rustls::rustls::ClientConfig;
use rumqttc::{
    AsyncClient, Event, MqttOptions, Packet, Publish, QoS, SubscribeFilter, SubscribeReasonCode,
    TlsConfiguration, Transport,
};
use rustls_platform_verifier::ConfigVerifierExt;
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use ventus_core::{Batch, Observation, Source};

use crate::bufr::Tables;
use crate::dwd_synop::{Report, Stations, assemble, parse_bufr};
use crate::emitted::Emitted;
use crate::{Provider, ProviderError, Span, batch_of, config_delta};

/// Messages in the channel between polls. About 1000 come per measurement time; on overflow the
/// extra ones are dropped and counted.
const CHANNEL_CAPACITY: usize = 10_000;
/// A report is 2 KB, by the standard an embedded one is up to 4 KB. The default of `rumqttc` is 10
/// KB, and a longer message breaks the connection.
const MAX_PACKET: usize = 32 * 1024;
const KEEP_ALIVE: Duration = Duration::from_secs(30);
/// How long a poll waits for the connection: right after startup there is none yet.
const CONNECT_WAIT: Duration = Duration::from_secs(10);
const RECONNECT: (Duration, Duration) = (Duration::from_secs(1), Duration::from_secs(60));
/// There was no connection for longer than this: the runner warns about what was lost.
const NOTABLE_GAP: TimeDelta = TimeDelta::minutes(10);
/// A subscription shorter than this is not a success: otherwise a broker that breaks the connection
/// right after it would get a new connection every second.
const STABLE: TimeDelta = TimeDelta::minutes(1);
/// A measurement time further in the future than this is a wrong clock: we do not take such a
/// report.
const MAX_AHEAD: TimeDelta = TimeDelta::hours(1);
/// Hourly precipitation is summed from the ten-minute reports over this period.
const LOOKBACK: TimeDelta = TimeDelta::hours(1);

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct Wis2Config {
    pub host: String,
    pub port: u16,
    /// Without TLS: only a fake broker in the tests.
    pub tls: bool,
    pub username: String,
    pub password: String,
    /// Whose reports to take: `centre-id` of the WIS 2.0 topics.
    pub centres: Vec<String>,
    /// How long after its measurement time a station does not yet count as silent.
    pub window: Duration,
}

/// A message of the broker and when it came.
type Received = (Vec<u8>, DateTime<Utc>);

/// The subscription as seen by a poll.
struct Link {
    messages: mpsc::Receiver<Received>,
    /// Since when the subscription has been in effect; `None`: there is no connection.
    online: watch::Receiver<Option<DateTime<Utc>>>,
    /// How many messages did not fit into the channel.
    overflowed: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct Wis2 {
    options: MqttOptions,
    topics: Vec<String>,
    window: TimeDelta,
    tables: Tables,
    stations: Stations,
    /// The subscription: begins with the first poll.
    link: Option<Link>,
    /// Reports for the polling window and an hour before it.
    reports: Vec<(Report, DateTime<Utc>)>,
    emitted: Emitted,
}

/// Message counters since the previous poll, for the logs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub messages: usize,
    /// Messages and reports that could not be parsed.
    pub malformed: usize,
    /// The report is not embedded, there is only a link to it: we do not download such ones.
    pub without_content: usize,
    pub dropped_values: usize,
    /// Reports of stations outside Europe and of those whose location is unknown.
    pub foreign: usize,
    /// Reports from the future.
    pub from_future: usize,
}

/// A WIS 2.0 notification (WNM): GeoJSON, the data is in `properties.content`.
#[derive(Deserialize)]
struct Notification {
    properties: Properties,
}

#[derive(Deserialize)]
struct Properties {
    content: Option<Content>,
}

#[derive(Deserialize)]
struct Content {
    encoding: String,
    value: String,
}

/// Reports of one message.
pub fn parse_message(
    payload: &[u8],
    tables: &Tables,
    stations: &mut Stations,
    stats: &mut Stats,
) -> Vec<Report> {
    stats.messages += 1;
    let Ok(message) = serde_json::from_slice::<Notification>(payload) else {
        stats.malformed += 1;
        return Vec::new();
    };
    let Some(content) = message.properties.content else {
        stats.without_content += 1;
        return Vec::new();
    };
    let bytes = match content.encoding.as_str() {
        "base64" => BASE64_STANDARD.decode(content.value).ok(),
        _ => None,
    };
    let Some(bytes) = bytes else {
        stats.malformed += 1;
        return Vec::new();
    };
    let file = parse_bufr(&bytes, tables, stations);
    stats.malformed += file.malformed;
    stats.dropped_values += file.dropped_values;
    stats.foreign += file.foreign;
    file.reports
}

impl Wis2 {
    pub fn new(config: Wis2Config) -> Result<Self, ProviderError> {
        let window = config_delta("window", config.window)?;
        let mut topics = Vec::new();
        for centre in &config.centres {
            // Gets into the subscription filter: `#` would subscribe to the whole world.
            let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b);
            if centre.is_empty() || !centre.bytes().all(valid) {
                return Err(ProviderError::InvalidUrl(format!("centre id {centre:?}")));
            }
            topics.push(format!(
                "cache/a/wis2/{centre}/data/core/weather/surface-based-observations/synop"
            ));
        }
        if topics.is_empty() {
            return Err(ProviderError::InvalidUrl("no centre ids".to_owned()));
        }
        // The connection name is random: the broker would break someone else's one with the same
        // name.
        let id = RandomState::new().hash_one(&config.host);
        let mut options = MqttOptions::new(format!("weather-{id:016x}"), config.host, config.port);
        options
            .set_credentials(config.username, config.password)
            .set_keep_alive(KEEP_ALIVE)
            .set_max_packet_size(MAX_PACKET, MAX_PACKET);
        if config.tls {
            let tls = ClientConfig::with_platform_verifier()
                .map_err(|e| ProviderError::InvalidUrl(format!("tls: {e}")))?;
            let tls = TlsConfiguration::Rustls(Arc::new(tls));
            options.set_transport(Transport::tls_with_config(tls));
        }
        Ok(Self {
            options,
            topics,
            window,
            tables: Tables::embedded().map_err(|e| ProviderError::Format(e.to_string()))?,
            stations: Stations::embedded(Source::Wis2).map_err(ProviderError::Format)?,
            link: None,
            reports: Vec::new(),
            emitted: Emitted::default(),
        })
    }

    fn connect(&self) -> Link {
        let (sender, messages) = mpsc::channel(CHANNEL_CAPACITY);
        let (online_sender, online) = watch::channel(None);
        let overflowed = Arc::new(AtomicU64::new(0));
        let filter = |topic: &String| SubscribeFilter::new(topic.clone(), QoS::AtLeastOnce);
        let subscription = Subscription {
            options: self.options.clone(),
            filters: self.topics.iter().map(filter).collect(),
            messages: sender,
            online: online_sender,
            overflowed: Arc::clone(&overflowed),
        };
        Link {
            messages,
            online,
            overflowed,
            task: tokio::spawn(subscription.listen()),
        }
    }

    /// Takes the accumulated messages. Returns since when there is a connection.
    async fn receive(&mut self) -> (Option<DateTime<Utc>>, Stats, u64) {
        let link = match self.link.take() {
            Some(link) if !link.task.is_finished() => link,
            old => {
                if old.is_some() {
                    // It never ends by itself.
                    tracing::error!(provider = "wis2", "subscription task died, starting again");
                }
                self.connect()
            }
        };
        let link = self.link.insert(link);
        let connected = link.online.wait_for(Option::is_some);
        // If we have not waited long enough, that is fine: it is visible below that there is no
        // connection.
        let _ = tokio::time::timeout(CONNECT_WAIT, connected).await;

        let mut stats = Stats::default();
        while let Ok((payload, at)) = link.messages.try_recv() {
            let reports = parse_message(&payload, &self.tables, &mut self.stations, &mut stats);
            for report in reports {
                if report.observed_at > at + MAX_AHEAD {
                    stats.from_future += 1;
                    continue;
                }
                // Every WMO cache sends a copy of the same report.
                if !self.reports.iter().any(|(known, _)| *known == report) {
                    self.reports.push((report, at));
                }
            }
        }
        let online = *link.online.borrow();
        (online, stats, link.overflowed.swap(0, Ordering::Relaxed))
    }

    fn observations(&self, from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<Observation> {
        let reports = self.reports.iter().map(|(report, at)| (report, *at));
        assemble(reports, &self.stations, from, to)
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(Source::Wis2, observations, self.stations.iter())
    }
}

/// A subscription that holds while the provider is alive.
struct Subscription {
    options: MqttOptions,
    filters: Vec<SubscribeFilter>,
    messages: mpsc::Sender<Received>,
    online: watch::Sender<Option<DateTime<Utc>>>,
    overflowed: Arc<AtomicU64>,
}

impl Subscription {
    async fn listen(self) {
        let (min_pause, max_pause) = RECONNECT;
        let mut pause = min_pause;
        loop {
            let error = self.connection().await;
            let since = self.online.send_replace(None);
            if since.is_some_and(|since| Utc::now() - since >= STABLE) {
                pause = min_pause;
            }
            tracing::warn!(
                provider = "wis2",
                %error,
                retry_in_s = pause.as_secs(),
                "not connected, messages are being lost"
            );
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(max_pause);
        }
    }

    /// One connection, until it breaks or is refused. From scratch every time: the queue of the
    /// previous one still has its events, and an old reply to a subscription would pass for a new
    /// one.
    async fn connection(&self) -> String {
        let (client, mut events) = AsyncClient::new(self.options.clone(), 10);
        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::ConnAck(_))) => {
                    if let Err(error) = client.try_subscribe_many(self.filters.clone()) {
                        return error.to_string();
                    }
                }
                Ok(Event::Incoming(Packet::SubAck(ack))) => {
                    if ack.return_codes.contains(&SubscribeReasonCode::Failure) {
                        return "subscription refused".to_owned();
                    }
                    self.online.send_replace(Some(Utc::now()));
                    tracing::info!(provider = "wis2", "subscribed");
                }
                Ok(Event::Incoming(Packet::Publish(message))) => self.pass(message),
                Ok(_) => {}
                Err(error) => {
                    // Came together with the break.
                    for event in events.state.events.drain(..) {
                        if let Event::Incoming(Packet::Publish(message)) = event {
                            self.pass(message);
                        }
                    }
                    return error.to_string();
                }
            }
        }
    }

    fn pass(&self, message: Publish) {
        let message = (message.payload.to_vec(), Utc::now());
        if self.messages.try_send(message).is_err() {
            self.overflowed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Provider for Wis2 {
    fn name(&self) -> &'static str {
        "wis2"
    }

    fn source(&self) -> Source {
        Source::Wis2
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let (online, stats, overflowed) = self.receive().await;
        let now = Utc::now();
        let from = now - self.window;
        self.reports
            .retain(|(report, _)| report.observed_at >= from - LOOKBACK);
        // The time of a report may be minutes later than its publication: such a report waits until
        // it comes.
        let mut observations = self.observations(from, now);
        let rows = observations.len();
        observations.retain(|obs| self.emitted.is_news(obs));
        self.emitted.prune(from - TimeDelta::minutes(1));
        if overflowed > 0 {
            tracing::warn!(provider = self.name(), overflowed, "messages dropped");
        }
        let batch = self.batch(observations);
        // On an error too: without this it is not visible that messages come but cannot be parsed.
        tracing::info!(
            provider = self.name(),
            connected = online.is_some(),
            messages = stats.messages,
            rows,
            new = batch.observations.len(),
            malformed = stats.malformed,
            without_content = stats.without_content,
            foreign = stats.foreign,
            from_future = stats.from_future,
            dropped_values = stats.dropped_values,
            stations = batch.stations.len(),
            remembered = self.emitted.len(),
            "poll done"
        );
        match online {
            // We return what came before the break; the error comes from the next poll on.
            None if batch.is_empty() => {
                Err(ProviderError::Disconnected(self.options.broker_address().0))
            }
            // Subscribed for longer than the window, while the stations are silent.
            Some(since) if rows == 0 && since < from => Err(ProviderError::NoData),
            _ => Ok(batch),
        }
    }

    fn poll_window(&self) -> TimeDelta {
        NOTABLE_GAP.min(self.window)
    }

    /// There is no past: only what is still in memory. The runner does not ask for it
    /// (`archive_depth` is zero).
    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        Ok(self.batch(self.observations(span.from, span.to)))
    }

    fn fetch_span(&self) -> TimeDelta {
        self.window
    }

    fn step(&self) -> TimeDelta {
        TimeDelta::hours(1)
    }

    fn archive_depth(&self) -> TimeDelta {
        TimeDelta::zero()
    }
}
