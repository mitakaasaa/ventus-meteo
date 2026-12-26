//! The publisher's queue: what to send to the broker and in what order. A plain struct without
//! async and network: conflation, priorities and resending the snapshot are tested without a
//! broker.
//!
//! Sending order: status → events → rule states → metric states → mark. After reconnecting not all
//! of the state goes out again, only what the broker may not have ([`Outbox::resend`]): how far it
//! got is told by the **mark**, a retained message with a number ([`Outbox::mark`]) that each
//! station and pair remembers when it is sent (`sent_seq`). Below, "snapshot" is what is resent:
//! everything if the broker has no mark.
//! - **Metric states** (`weather/{station}`, retained, QoS 0), one message per station with the
//!   last known value of each metric, are **conflated**: only the latest is kept, so memory is
//!   bounded by the number of stations however long the broker is down. What is "newer" is decided
//!   by the `observed_at` of each metric separately: an hourly report with pressure is not lost
//!   because a one-minute report without pressure came earlier. A message replaces the previous one
//!   at the broker as a whole, so what was known before a restart is taken from the database
//!   ([`Outbox::restore_values`]), otherwise the first one-minute report would erase the hourly
//!   pressure. QoS 0: what is lost in a disconnect is restored by the snapshot after reconnecting,
//!   and the broker does not flood offline consumers with outdated values.
//! - **Rule states** (`alerts/...`, retained, QoS 1) are conflated too: for each (station, rule)
//!   pair, the last transition and the flag that the data behind it is stale. They are part of the
//!   snapshot, like metric states. The state of rules that are no longer tracked (disabled,
//!   deleted, the station is out of scope) is cleared with an empty retained message, in every
//!   snapshot as well, otherwise `active: true` would stay at the broker forever.
//! - While missed data is being caught up ([`Origin::CatchUp`]), its values and changes of rule
//!   states accumulate but are not sent: `weather/...` and `alerts/...` are "what it is like now",
//!   and there is no point in replaying yesterday in them. The outcome goes out with the first live
//!   data ([`Outbox::release_state`]); if catching up was interrupted, only the rule states do
//!   ([`Outbox::release_rules`]). Fresh values ([`Origin::Preview`]) do not wait. Rule states known
//!   before catching up (from the database, with the staleness flag) go out during it too, in every
//!   snapshot: otherwise until its end the broker would keep what the previous run sent, with
//!   `stale: false`.
//! - **Events of catching up** are conflated: for each (station, rule) pair, the last transition
//!   (newer by `observed_at`, then by id, as for rule states), the others are only in the database
//!   (`/v1/events`). They go out in the order of ids at the end of catching up, when it pauses and
//!   every 30 s ([`Outbox::release_events`]): after an hour of downtime 30k stations would give
//!   ~157 thousand events at once, while a consumer of the live stream needs the outcome. Every 30
//!   s because otherwise a crash of weatherd in the middle of catching up would lose transitions
//!   already written to the database: the next start will not repeat them, the state is restored
//!   from them.
//! - **Other events** (`events/...`, QoS 1) are **not conflated** (each one matters): a FIFO with a
//!   limit that applies only while the broker is down (the publisher trims it,
//!   [`Outbox::drop_excess_events`]): the oldest are dropped. The snapshot does not restore them,
//!   so events not confirmed by the broker are sent again when the session is lost (`publisher`):
//!   some straight from rumqttc, the rest returns here, to the head of the queue
//!   ([`Outbox::requeue_events`]). That is why events in the queue are already encoded.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

use chrono::{DateTime, Utc};
use uuid::Uuid;
use ventus_core::{
    Batch, Cause, Event, Measurement, Metric, Observation, Origin, RuleId, Source, SourceSet,
    StationId,
};

use crate::message::{
    self, ClientId, MetricValue, STATUS_OFFLINE, STATUS_ONLINE, StationValues, SyncMessage,
};
use crate::{Freshness, RuleChanges};

/// The MQTT client queue is full: retry later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Full;

/// Delivery guarantee of a message (a type of our own, so that the queue does not depend on the
/// MQTT client).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Qos {
    AtMostOnce,
    AtLeastOnce,
}

/// Where to send messages. A separate trait, to test the queue without a broker.
pub(crate) trait Sink {
    fn try_publish(
        &mut self,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
        qos: Qos,
    ) -> Result<(), Full>;
}

/// Value of the retained topic `status/{client_id}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    Online,
    Offline,
}

impl Status {
    fn payload(self) -> &'static str {
        match self {
            Self::Online => STATUS_ONLINE,
            Self::Offline => STATUS_OFFLINE,
        }
    }
}

/// A rule at a station: the key of rule states and of the events of catching up.
type Pair = (StationId, RuleId);

/// The latest metric values of one station.
#[derive(Debug, Default)]
struct StationSlots {
    /// Contents of the `weather/{station}` message.
    values: StationValues,
    /// Values from catching up: they wait for its end and do not get into the message before that,
    /// even if the station is being sent. The broker may have newer ones (after a crash in the
    /// middle of the previous catch-up it had received fresh values that are not in the database),
    /// and this way it keeps the outcome.
    held: Option<Box<StationValues>>,
    /// There are values of this run, not only from the database: the station is part of the
    /// snapshot. What is known only from the database was sent by the previous run, and the broker
    /// sometimes has newer.
    collected: bool,
    /// The station is in `Outbox::station_queue`: its message has not been sent.
    queued: bool,
    /// Which mark (`Outbox::seq`) will confirm the last send; 0: never sent.
    sent_seq: u64,
}

impl StationSlots {
    /// Takes a new value of the metric with this index into the message. `false`: nothing to send.
    fn update(&mut self, metric: usize, new: MetricValue) -> bool {
        if let Some(held) = &mut self.held {
            // Something newer is waiting: this is already the past.
            if held[metric].is_some_and(|waiting| waiting.observed_at > new.observed_at) {
                return false;
            }
            // The same as what waits for the end of catching up, or newer: nothing to wait for.
            held[metric] = None;
        }
        let repeat = self.unsent_repeat(metric, &new);
        merge(&mut self.values[metric], new) || repeat
    }

    /// Keeps a value from catching up until its end. It is compared with the last known one: only
    /// what changes the outcome waits.
    fn hold(&mut self, metric: usize, new: MetricValue) {
        let waiting = self.held.as_ref().and_then(|held| held[metric]);
        let mut last = waiting.or(self.values[metric]);
        let repeat = waiting.is_none() && self.unsent_repeat(metric, &new);
        if merge(&mut last, new) || repeat {
            self.held.get_or_insert_default()[metric] = last;
        }
    }

    /// A repeat of what is known from the database while this run has not sent the station yet. For
    /// merging it is not news, but it has to be sent: the database may have received the value and
    /// the broker not (it stopped before weatherd), and until the next report it would keep the
    /// previous one.
    fn unsent_repeat(&self, metric: usize, new: &MetricValue) -> bool {
        !self.collected && self.values[metric].is_some_and(|v| v.observed_at == new.observed_at)
    }

    /// The message has to be sent. `true`: the station is not in `Outbox::station_queue` yet, the
    /// caller adds it.
    fn mark_unsent(&mut self) -> bool {
        self.collected = true;
        !std::mem::replace(&mut self.queued, true)
    }
}

/// Takes a new value of a metric into account: one newer than the known replaces it, one for the
/// same time is merged as in the hot state and the database (the new one wins). `false`: nothing
/// has changed for a consumer, the value is older or the same, and there is no need to publish
/// again.
fn merge(slot: &mut Option<MetricValue>, new: MetricValue) -> bool {
    match slot {
        Some(cur) if new.observed_at < cur.observed_at => false,
        Some(cur) if new.observed_at == cur.observed_at => {
            let changed = cur.value != new.value || cur.source != new.source;
            *cur = MetricValue {
                fetched_at: cur.fetched_at.max(new.fetched_at),
                ..new
            };
            changed
        }
        slot => {
            *slot = Some(new);
            true
        }
    }
}

/// An event ready to be sent: the `events/...` topic and the CloudEvents payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedEvent {
    pub topic: String,
    pub payload: Vec<u8>,
}

/// What is in the retained `alerts/{station}/{rule}`.
#[derive(Debug, Clone)]
enum AlertState {
    Last {
        /// The last transition of the rule at the station.
        event: Event,
        /// Time of the last measurement if the data is stale.
        stale_since: Option<DateTime<Utc>>,
    },
    /// The rule is not tracked at the station: the retained message is cleared with an empty one.
    Cleared,
}

/// State of a rule at a station.
#[derive(Debug, Default)]
struct AlertSlot {
    /// What to send now and in every snapshot; `None`: nothing yet.
    state: Option<AlertState>,
    /// The pair is in `Outbox::alert_queue`: `state` has not been sent.
    queued: bool,
    /// A new state that came while catching up: it replaces `state` at its end. Such a key is in
    /// `Outbox::held_alerts` exactly once.
    held: Option<AlertState>,
    /// Which mark (`Outbox::seq`) will confirm the last send; 0: never sent.
    sent_seq: u64,
}

impl AlertSlot {
    /// The last known state, including the one waiting for the end of catching up.
    fn latest(&self) -> Option<&AlertState> {
        self.held.as_ref().or(self.state.as_ref())
    }

    /// `state` has to be sent. `true`: the pair is not in `Outbox::alert_queue` yet, the caller adds
    /// it.
    fn mark_unsent(&mut self) -> bool {
        !std::mem::replace(&mut self.queued, true)
    }
}

/// What the broker still has of the state that was sent, by the mark ([`SyncMessage`]) it returned
/// after connecting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BrokerState {
    /// Everything this run sent before the mark with this number. Messages of the broken connection
    /// and whatever the broker forgot when it came up from an older copy on disk are newer.
    UpTo(u64),
    /// State of a previous run (or no answer): what is in it is unknown.
    Unknown,
    /// No mark: the broker has lost everything or sees us for the first time.
    Empty,
}

/// How much is waiting to be sent, for the logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Backlog {
    pub states: usize,
    pub alerts: usize,
    pub events: usize,
}

/// The value for `key`, created on first use (so it is always `Some`). Two lookups instead of
/// `entry()`: this way the key is cloned only when it is new.
fn get_or_default<'a, K: Clone + Eq + Hash, V: Default>(
    map: &'a mut HashMap<K, V>,
    key: &K,
) -> Option<&'a mut V> {
    if !map.contains_key(key) {
        map.insert(key.clone(), V::default());
    }
    map.get_mut(key)
}

#[derive(Debug)]
pub(crate) struct Outbox {
    status_topic: String,
    sync_topic: String,
    /// This run of the publisher: the mark numbers of another one are not comparable with ours.
    run: Uuid,
    /// Number of the next mark: it will confirm all the state sent before it.
    seq: u64,
    /// `seq` at the moment of connecting: whatever was sent in the current connection has a number
    /// no smaller.
    connected_seq: u64,
    /// State has been sent since the last mark.
    unmarked: bool,
    /// It is time to send a mark, after everything in the queues.
    mark_due: bool,
    /// Connected, but what the broker still has is not known yet: a mark must not be sent. It would
    /// also confirm what was lost in the disconnect and has not been resent yet.
    syncing: bool,
    stations: HashMap<StationId, StationSlots>,
    /// Stations with an unsent message in the order of appearance, each at most once.
    station_queue: VecDeque<StationId>,
    /// Stations that have values waiting for the end of catching up (`StationSlots::held`); their
    /// fresh values may already have been sent.
    held_stations: Vec<StationId>,
    /// Sources that are catching up: changes of rule states at their stations wait for live data of
    /// the same source.
    catching_up: SourceSet,
    alerts: HashMap<Pair, AlertSlot>,
    /// Keys with an unsent rule state in the order of appearance, each at most once.
    alert_queue: VecDeque<Pair>,
    /// Keys whose state waits for the end of catching up (`AlertSlot::held`).
    held_alerts: Vec<Pair>,
    /// Events in the order of creation (the id is inside the payload).
    events: VecDeque<EncodedEvent>,
    /// Events of catching up not yet moved to `events`: the last transition of each pair.
    held_events: HashMap<Pair, Event>,
    max_events: usize,
    dropped_events: u64,
    /// The status to be sent first.
    status: Option<Status>,
}

impl Outbox {
    pub fn new(client_id: &ClientId, max_events: usize) -> Self {
        Self {
            status_topic: message::status_topic(client_id),
            sync_topic: message::sync_topic(client_id),
            run: Uuid::now_v7(),
            seq: 1,
            connected_seq: 1,
            unmarked: false,
            mark_due: false,
            syncing: false,
            stations: HashMap::new(),
            station_queue: VecDeque::new(),
            held_stations: Vec::new(),
            catching_up: SourceSet::default(),
            alerts: HashMap::new(),
            alert_queue: VecDeque::new(),
            held_alerts: Vec::new(),
            events: VecDeque::new(),
            held_events: HashMap::new(),
            max_events: max_events.max(1),
            dropped_events: 0,
            status: None,
        }
    }

    pub fn observe_batch(&mut self, batch: &Batch) {
        match batch.origin {
            Origin::Live => self.release_state(batch.source),
            Origin::CatchUp => self.catching_up.insert(batch.source),
            // Current values tell the rules nothing: their state keeps waiting.
            Origin::Preview => {}
            // Older than what has already been sent, but the first run learns hourly values from
            // here.
            Origin::History => {}
        }
        for obs in &batch.observations {
            self.record(obs, batch.origin == Origin::CatchUp);
        }
    }

    /// The latest values from the database: the previous run has already sent them, so by
    /// themselves they send nothing and are not part of the snapshot. They are needed for two
    /// things: a station message replaces the previous one as a whole, and without them the first
    /// one-minute report would erase the hourly pressure at the broker; and the past collected
    /// after live data would look like news. A repeat of the last value from the database does send
    /// the station (`StationSlots::unsent_repeat`).
    ///
    /// The broker may have newer values than the database: [`Origin::Preview`] is published but not
    /// stored. After a shutdown in the middle of catching up, such a metric has its previous time
    /// from the database in the station message until catching up ends (unless a fresh report
    /// brings it).
    pub fn restore_values(&mut self, measurements: &[Measurement]) {
        for m in measurements {
            if !message::is_valid_station(&m.station) {
                continue;
            }
            let Some(slots) = get_or_default(&mut self.stations, &m.station) else {
                continue;
            };
            let value = MetricValue {
                value: m.value,
                observed_at: m.observed_at,
                fetched_at: m.fetched_at,
                source: m.source,
            };
            merge(&mut slots.values[m.metric.index()], value);
        }
    }

    /// Whether the source of this station is catching up.
    fn is_catching_up(&self, station: &StationId) -> bool {
        !self.catching_up.is_empty()
            && Source::of_station(station).is_some_and(|s| self.catching_up.contains(s))
    }

    /// Catching up of a source was interrupted (there have been no batches from it for long): send
    /// the rule states, otherwise, if the source fails in the middle of catching up, the `stale`
    /// flag would not go out either. Caught-up metric values wait for live data: the broker may
    /// have newer ones (see `StationSlots::held`), and fresh values go out anyway.
    pub fn release_rules(&mut self, source: Source) {
        self.catching_up.remove(source);
        self.release_settled_events();
        let (waiting, ready): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held_alerts)
            .into_iter()
            .partition(|(station, _)| self.is_catching_up(station));
        self.held_alerts = waiting;
        for key in ready {
            let Some(slot) = self.alerts.get_mut(&key) else {
                continue;
            };
            if let Some(state) = slot.held.take() {
                slot.state = Some(state);
                if slot.mark_unsent() {
                    self.alert_queue.push_back(key);
                }
            }
        }
    }

    /// Catching up of a source is over: send what is known about its stations.
    pub fn release_state(&mut self, source: Source) {
        self.release_rules(source);
        let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held_stations)
            .into_iter()
            .partition(|station| Source::of_station(station).is_none_or(|s| s == source));
        self.held_stations = waiting;
        for station in ready {
            let Some(slots) = self.stations.get_mut(&station) else {
                continue;
            };
            // Only what is new or not sent yet is waiting (`unsent_repeat`).
            let mut changed = !slots.collected;
            for (slot, held) in slots
                .values
                .iter_mut()
                .zip(*slots.held.take().unwrap_or_default())
            {
                if let Some(held) = held {
                    changed |= merge(slot, held);
                }
            }
            if changed && slots.mark_unsent() {
                self.station_queue.push_back(station);
            }
        }
    }

    /// Takes an observation into account. The station is queued if at least one value is newer than
    /// the known one (by the `observed_at` of that metric) or corrects a value for the same time.
    /// Metrics that are not in the observation are left alone: the message keeps the last known
    /// value.
    ///
    /// `hold`: do not send the values until [`Self::release_state`]; the other metrics of the
    /// station do not wait because of that.
    fn record(&mut self, obs: &Observation, hold: bool) {
        if obs.metrics.is_empty() {
            return;
        }
        if !message::is_valid_station(&obs.station) {
            tracing::warn!(station = %obs.station, "station id is not a valid topic level, not published");
            return;
        }
        let Some(slots) = get_or_default(&mut self.stations, &obs.station) else {
            return;
        };

        let was_waiting = slots.held.is_some();
        let mut changed = false;
        for metric in Metric::ALL {
            let Some(value) = metric.get(&obs.metrics) else {
                continue;
            };
            let new = MetricValue {
                value,
                observed_at: obs.observed_at,
                fetched_at: obs.fetched_at,
                source: obs.source,
            };
            if hold {
                slots.hold(metric.index(), new);
            } else {
                changed |= slots.update(metric.index(), new);
            }
        }
        if !was_waiting && slots.held.is_some() {
            self.held_stations.push(obs.station.clone());
        }
        if changed && slots.mark_unsent() {
            self.station_queue.push_back(obs.station.clone());
        }
    }

    /// Queues an event and updates the rule state by it. The event already has an id (assigned on
    /// creation), and it does not change on repeated attempts to send. There is no limit here: the
    /// publisher trims the queue while the broker is down ([`Outbox::drop_excess_events`]). While
    /// catching up, an event waits for [`Self::release_events`] and replaces an older transition of
    /// its pair.
    pub fn push_event(&mut self, event: Event) {
        self.update_alert(&event);
        if self.is_catching_up(&event.station) {
            self.hold_event(event);
            return;
        }
        self.queue_event(&event);
    }

    fn queue_event(&mut self, event: &Event) {
        // If it cannot be encoded, it is not queued (the reason is in the log), otherwise the whole
        // queue would get stuck.
        if let Some(encoded) = encode_event(event) {
            self.events.push_back(encoded);
        }
    }

    fn hold_event(&mut self, event: Event) {
        let key = (event.station.clone(), event.rule.clone());
        match self.held_events.entry(key) {
            Entry::Occupied(mut held) => {
                // By id, that is by the order of creation: the closing of a disabled rule has the
                // closing time as its `observed_at`, and by time a transition that started after it
                // from a caught-up measurement would be older.
                if event.id > held.get().id {
                    held.insert(event);
                }
            }
            Entry::Vacant(slot) => {
                slot.insert(event);
            }
        }
    }

    /// Events of catching up, the last transition of each pair, go to the queue in the order of ids
    /// (the order of creation): at the end of catching up, when it pauses, every 30 s and on
    /// shutdown.
    pub fn release_events(&mut self) {
        let events = self.held_events.drain().map(|(_, e)| e).collect();
        self.queue_events(events);
    }

    /// The same for the events of stations whose catching up is over or was interrupted. The others
    /// keep waiting: without a connection to the broker the limit would trim them in the queue.
    fn release_settled_events(&mut self) {
        let catching_up = self.catching_up;
        let held = self.held_events.extract_if(|(station, _), _| {
            !Source::of_station(station).is_some_and(|s| catching_up.contains(s))
        });
        let events = held.map(|(_, e)| e).collect();
        self.queue_events(events);
    }

    fn queue_events(&mut self, mut events: Vec<Event>) {
        events.sort_unstable_by_key(|e| e.id);
        for event in &events {
            self.queue_event(event);
        }
    }

    /// Events that `drive` took from the rumqttc client: on a disconnect, those from its queue that
    /// were not sent; after a lost session, those sent but not confirmed. They go to the head of
    /// the queue in their previous order: they are older than everything waiting in it.
    pub fn requeue_events(&mut self, events: Vec<EncodedEvent>) {
        for event in events.into_iter().rev() {
            self.events.push_front(event);
        }
    }

    /// Limit of the event queue: drops the oldest (rule states stay correct). The publisher calls
    /// it only while the broker is down: the limit saves memory during the outage, while a burst
    /// over a live connection, hundreds of thousands of events at once after downtime of weatherd
    /// or disabling a rule, goes out in full.
    pub fn drop_excess_events(&mut self) {
        let excess = self.events.len().saturating_sub(self.max_events);
        if excess == 0 {
            return;
        }
        self.events.drain(..excess);
        self.dropped_events += excess as u64;
        tracing::error!(
            dropped = excess,
            dropped_total = self.dropped_events,
            queued = self.events.len(),
            "event queue full, oldest events dropped"
        );
    }

    /// Rule states known before startup (the last transition of each rule at each station from the
    /// database): they go out in the snapshot after connecting and produce no events.
    pub fn restore_alerts(&mut self, last_transitions: impl IntoIterator<Item = Event>) {
        for event in last_transitions {
            self.update_alert(&event);
        }
    }

    /// The set of rules was changed (at startup, since the previous run): events of the closed
    /// states, clearing of `alerts/...` for pairs that are no longer tracked, and staleness flags.
    pub fn apply_rule_changes(&mut self, changes: RuleChanges) {
        for event in changes.closed {
            self.push_event(event);
        }
        for key in changes.retired {
            if message::is_valid_station(&key.0) {
                self.set_alert(key, AlertState::Cleared);
            }
        }
        self.set_freshness(changes.freshness);
    }

    /// The data behind a rule state has gone stale or is fresh again. Pairs without a state (there
    /// were no transitions or the rule is not tracked) are skipped: they have no `alerts/...`.
    /// While catching up, the flag belongs to the last known state and waits together with it, and
    /// what is being sent stays as it was before catching up.
    pub fn set_freshness(&mut self, changes: impl IntoIterator<Item = Freshness>) {
        for change in changes {
            let catching_up = self.is_catching_up(&change.station);
            let key = (change.station, change.rule);
            let Some(slot) = self.alerts.get_mut(&key) else {
                continue;
            };
            let Some(AlertState::Last { stale_since, .. }) = slot.latest() else {
                continue;
            };
            if *stale_since == change.stale_since {
                continue;
            }
            if catching_up {
                let first = slot.held.is_none();
                let held = slot
                    .held
                    .get_or_insert_with(|| slot.state.clone().unwrap_or(AlertState::Cleared));
                if let AlertState::Last { stale_since, .. } = held {
                    *stale_since = change.stale_since;
                }
                if first {
                    self.held_alerts.push(key);
                }
                continue;
            }
            if let Some(AlertState::Last { stale_since, .. }) = &mut slot.state {
                *stale_since = change.stale_since;
            }
            if slot.mark_unsent() {
                self.alert_queue.push_back(key);
            }
        }
    }

    /// Stores a transition as the current state of the rule if it is newer than the known one (by
    /// `observed_at`, then by id). An old transition does not roll the state back. If the rule is
    /// disabled at the station, it has no state any more and the retained message is cleared. A
    /// transition is caused by a measurement, so the data is considered fresh until the rule engine
    /// says otherwise.
    fn update_alert(&mut self, event: &Event) {
        if !message::is_valid_station(&event.station) {
            // The event will not go out either (the reason is logged on sending); the state is not
            // kept, otherwise it would show up as an error in every snapshot.
            return;
        }
        let key = (event.station.clone(), event.rule.clone());
        let stale = match self.alerts.get(&key).and_then(AlertSlot::latest) {
            Some(AlertState::Last { event: last, .. }) => {
                (event.observed_at, event.id) <= (last.observed_at, last.id)
            }
            Some(AlertState::Cleared) | None => false,
        };
        if stale {
            return;
        }
        let state = match event.cause {
            Cause::Threshold(_) | Cause::RuleChanged(_) => AlertState::Last {
                event: event.clone(),
                stale_since: None,
            },
            Cause::RuleDisabled => AlertState::Cleared,
        };
        self.set_alert(key, state);
    }

    /// A new state of a rule at a station; while catching up, it waits for the end.
    fn set_alert(&mut self, key: Pair, state: AlertState) {
        let catching_up = self.is_catching_up(&key.0);
        let Some(slot) = get_or_default(&mut self.alerts, &key) else {
            return;
        };
        if catching_up {
            if slot.held.replace(state).is_none() {
                self.held_alerts.push(key);
            }
            return;
        }
        slot.state = Some(state);
        if slot.mark_unsent() {
            self.alert_queue.push_back(key);
        }
    }

    /// After every (re)connection: `online` goes first. [`Self::resend`] decides what to resend of
    /// the state once it is known what the broker still has; new state and events do not wait for
    /// that.
    pub fn on_connected(&mut self) {
        self.syncing = true;
        // What was sent before the disconnect and after the connection is confirmed by different
        // marks.
        self.seq += 1;
        self.connected_seq = self.seq;
        self.status = Some(Status::Online);
    }

    /// Queues the state that the broker may not have: what was sent before the disconnect may not
    /// have arrived, and a restart of the broker may have erased the retained messages (or, with
    /// persistence, brought old ones back). Values from an ongoing catch-up wait for its end here
    /// too. Returns how many stations and rule states were queued.
    pub fn resend(&mut self, broker: BrokerState) -> (usize, usize) {
        let confirmed = match broker {
            BrokerState::UpTo(seq) => seq,
            BrokerState::Unknown | BrokerState::Empty => 0,
        };
        // There is no need to repeat what was sent in this connection while the broker was
        // answering.
        let lost = confirmed + 1..self.connected_seq;
        self.syncing = false;
        let (mut stations, mut alerts) = (0, 0);
        for (id, slots) in &mut self.stations {
            // What is known only from the database was sent by the previous run, and the broker
            // sometimes has newer; an empty broker never does.
            let missing = if slots.collected {
                lost.contains(&slots.sent_seq)
            } else {
                broker == BrokerState::Empty && slots.values.iter().any(Option::is_some)
            };
            if missing && slots.mark_unsent() {
                self.station_queue.push_back(id.clone());
                stations += 1;
            }
        }
        for (key, slot) in &mut self.alerts {
            if slot.state.is_some() && lost.contains(&slot.sent_seq) && slot.mark_unsent() {
                self.alert_queue.push_back(key.clone());
                alerts += 1;
            }
        }
        (stations, alerts)
    }

    pub fn run(&self) -> Uuid {
        self.run
    }

    /// It is time to mark at the broker up to where the state has been sent. The mark goes after
    /// everything waiting in the queues; if nothing has been sent since the last one and nothing is
    /// waiting, a new one is not needed.
    pub fn mark(&mut self) {
        self.mark_due =
            self.unmarked || !self.station_queue.is_empty() || !self.alert_queue.is_empty();
    }

    fn mark_ready(&self) -> bool {
        self.mark_due && !self.syncing
    }

    /// The status that goes out first; replaces an unsent one (on shutdown `offline` displaces
    /// `online`).
    pub fn set_status(&mut self, status: Status) {
        self.status = Some(status);
    }

    /// Nothing to send (what waits for the end of catching up does not count).
    pub fn is_idle(&self) -> bool {
        self.status.is_none()
            && self.events.is_empty()
            && self.station_queue.is_empty()
            && self.alert_queue.is_empty()
            && !self.mark_ready()
    }

    /// Number of keys in memory: stations with values and (station, rule) pairs.
    pub fn keys(&self) -> (usize, usize) {
        (self.stations.len(), self.alerts.len())
    }

    pub fn backlog(&self) -> Backlog {
        Backlog {
            states: self.station_queue.len() + self.held_stations.len(),
            alerts: self.alert_queue.len() + self.held_alerts.len(),
            events: self.events.len() + self.held_events.len(),
        }
    }

    /// Sends everything that `sink` accepts: status → events → rule states → metric states → mark.
    /// Stops at the first `Full`, whatever is unsent stays in the queue. Returns the number of
    /// messages sent.
    pub fn drain<S: Sink>(&mut self, sink: &mut S) -> usize {
        let mut sent = 0;
        // `Full` is not an error here: the rest goes out next time.
        let _ = self.send_queued(sink, &mut sent);
        sent
    }

    /// [`Self::drain`]; adds the number of messages sent to `sent`.
    fn send_queued<S: Sink>(&mut self, sink: &mut S, sent: &mut usize) -> Result<(), Full> {
        if self.status.is_some() {
            self.send_status(sink)?;
            *sent += 1;
        }
        self.send_events(sink, sent)?;
        self.send_alerts(sink, sent)?;
        self.send_stations(sink, sent)?;
        if self.mark_ready() {
            self.send_mark(sink)?;
            *sent += 1;
        }
        Ok(())
    }

    /// Sends only the status if it is waiting (on shutdown `offline` must not drag the tail of the
    /// state along).
    pub fn send_status<S: Sink>(&mut self, sink: &mut S) -> Result<(), Full> {
        let Some(status) = self.status else {
            return Ok(());
        };
        let payload = status.payload().as_bytes().to_vec();
        sink.try_publish(self.status_topic.clone(), payload, true, Qos::AtLeastOnce)?;
        self.status = None;
        Ok(())
    }

    fn send_events<S: Sink>(&mut self, sink: &mut S, sent: &mut usize) -> Result<(), Full> {
        while let Some(event) = self.events.front() {
            // A copy in case of `Full`: the event stays in the queue until the next attempt.
            sink.try_publish(
                event.topic.clone(),
                event.payload.clone(),
                false,
                Qos::AtLeastOnce,
            )?;
            *sent += 1;
            self.events.pop_front();
        }
        Ok(())
    }

    fn send_alerts<S: Sink>(&mut self, sink: &mut S, sent: &mut usize) -> Result<(), Full> {
        while let Some(key) = self.alert_queue.front() {
            if let Some(slot) = self.alerts.get_mut(key) {
                let encoded = slot
                    .state
                    .as_ref()
                    .and_then(|state| encode_alert(key, state));
                if let Some((topic, payload)) = encoded {
                    sink.try_publish(topic, payload, true, Qos::AtLeastOnce)?;
                    *sent += 1;
                    slot.sent_seq = self.seq;
                    self.unmarked = true;
                }
                slot.queued = false;
            }
            self.alert_queue.pop_front();
        }
        Ok(())
    }

    fn send_stations<S: Sink>(&mut self, sink: &mut S, sent: &mut usize) -> Result<(), Full> {
        while let Some(station) = self.station_queue.front() {
            if let Some(slots) = self.stations.get_mut(station) {
                if let Some((topic, payload)) = encode_state(station, &slots.values) {
                    sink.try_publish(topic, payload, true, Qos::AtMostOnce)?;
                    *sent += 1;
                    slots.sent_seq = self.seq;
                    self.unmarked = true;
                }
                slots.queued = false;
            }
            self.station_queue.pop_front();
        }
        Ok(())
    }

    fn send_mark<S: Sink>(&mut self, sink: &mut S) -> Result<(), Full> {
        let mark = SyncMessage::Mark {
            run: self.run,
            seq: self.seq,
        };
        // QoS 0: if it does not arrive, the broker keeps the previous one, and more goes out after
        // a disconnect.
        sink.try_publish(
            self.sync_topic.clone(),
            mark.encode(),
            true,
            Qos::AtMostOnce,
        )?;
        self.seq += 1;
        self.unmarked = false;
        self.mark_due = false;
        Ok(())
    }
}

fn encode_state(station: &StationId, values: &StationValues) -> Option<(String, Vec<u8>)> {
    // The station was checked in `record`, so there is always a topic; `None` is just in case.
    let topic = message::state_topic(station)?;
    match message::state_payload(station, values) {
        Ok(payload) => Some((topic, payload)),
        Err(error) => {
            tracing::error!(%error, %station, "cannot serialize state, dropped");
            None
        }
    }
}

fn encode_alert((station, rule): &Pair, state: &AlertState) -> Option<(String, Vec<u8>)> {
    // The station was checked before it was written into the slot; `None` is just in case.
    let topic = message::alert_topic(station, rule)?;
    let (event, stale_since) = match state {
        AlertState::Last { event, stale_since } => (event, *stale_since),
        AlertState::Cleared => return Some((topic, Vec::new())),
    };
    match message::alert_payload(event, stale_since) {
        Ok(payload) => Some((topic, payload)),
        Err(error) => {
            tracing::error!(%error, %station, %rule, "cannot serialize alert, dropped");
            None
        }
    }
}

fn encode_event(event: &Event) -> Option<EncodedEvent> {
    let Some(topic) = message::event_topic(&event.station, &event.rule) else {
        tracing::error!(station = %event.station, rule = %event.rule, "station id is not a valid topic level, event dropped");
        return None;
    };
    match message::event_payload(event) {
        Ok(payload) => Some(EncodedEvent { topic, payload }),
        Err(error) => {
            tracing::error!(%error, station = %event.station, rule = %event.rule, "cannot serialize event, dropped");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::Value;
    use uuid::Uuid;
    use ventus_core::{Metrics, Source, Transition, Trigger};

    use super::*;

    /// What went to the broker.
    #[derive(Debug)]
    struct Sent {
        topic: String,
        payload: Value,
        retain: bool,
        qos: Qos,
    }

    /// A fake broker: accepts no more than `capacity` messages in all, and remembers the rejected
    /// attempts too.
    #[derive(Default)]
    struct FakeSink {
        capacity: usize,
        sent: Vec<Sent>,
        rejected: Vec<Value>,
    }

    impl FakeSink {
        fn with_capacity(capacity: usize) -> Self {
            Self {
                capacity,
                ..Self::default()
            }
        }

        fn topics(&self) -> Vec<&str> {
            self.sent.iter().map(|s| s.topic.as_str()).collect()
        }
    }

    impl Sink for FakeSink {
        fn try_publish(
            &mut self,
            topic: String,
            payload: Vec<u8>,
            retain: bool,
            qos: Qos,
        ) -> Result<(), Full> {
            // The status is a string, not JSON; we store it as a JSON string.
            let payload = serde_json::from_slice(&payload)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&payload).into()));
            if self.sent.len() >= self.capacity {
                self.rejected.push(payload);
                return Err(Full);
            }
            self.sent.push(Sent {
                topic,
                payload,
                retain,
                qos,
            });
            Ok(())
        }
    }

    /// The rules of these transitions are no longer tracked at their stations.
    fn retire(last_transitions: &[&Event]) -> RuleChanges {
        RuleChanges {
            retired: last_transitions
                .iter()
                .map(|e| (e.station.clone(), e.rule.clone()))
                .collect(),
            ..RuleChanges::default()
        }
    }

    impl Outbox {
        fn observe(&mut self, obs: &Observation) {
            self.record(obs, false);
        }

        /// A reconnection after which the whole snapshot goes out.
        fn reconnected(&mut self) {
            self.on_connected();
            self.resend(BrokerState::Unknown);
        }
    }

    fn outbox() -> Outbox {
        Outbox::new(&ClientId::new("weatherd").expect("valid client id"), 3)
    }

    fn at(min: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 9, 18, min, 0)
            .single()
            .expect("valid time")
    }

    fn obs(min: u32, metrics: Metrics) -> Observation {
        Observation {
            station: StationId::new("msc", "a"),
            source: Source::MscSwob,
            observed_at: at(min),
            fetched_at: at(min),
            metrics,
        }
    }

    fn temp(t: f32) -> Metrics {
        Metrics {
            temperature: Some(t),
            ..Metrics::default()
        }
    }

    /// A transition of the rule `frost` at station `msc-a` at 18:`min`.
    fn transition(min: u32, transition: Transition, value: f32) -> Event {
        Event {
            id: Uuid::now_v7(),
            rule: RuleId::new("frost").expect("valid rule id"),
            station: StationId::new("msc", "a"),
            transition,
            observed_at: at(min),
            metric: Metric::Temperature,
            window: None,
            cause: Cause::Threshold(Trigger {
                value,
                previous_value: None,
                threshold: 0.0,
                fetched_at: at(min),
                source: Source::MscSwob,
            }),
        }
    }

    fn event(value: f32) -> Event {
        transition(0, Transition::Started, value)
    }

    /// How fresh the data behind the state after `event` is.
    fn freshness(event: &Event, stale_since: Option<DateTime<Utc>>) -> Freshness {
        Freshness {
            station: event.station.clone(),
            rule: event.rule.clone(),
            stale_since,
        }
    }

    fn drain_all(o: &mut Outbox) -> FakeSink {
        let mut sink = FakeSink::with_capacity(usize::MAX);
        o.drain(&mut sink);
        sink
    }

    /// Metric values in the station message.
    fn values(sent: &Sent) -> Vec<(&str, f64)> {
        assert!(sent.topic.starts_with("weather/"), "{}", sent.topic);
        sent.payload["metrics"]
            .as_object()
            .expect("metrics object")
            .iter()
            .map(|(name, v)| (name.as_str(), v["value"].as_f64().expect("number")))
            .collect()
    }

    /// Trigger values of the events that were sent, in order.
    fn event_values(sink: &FakeSink) -> Vec<f64> {
        sink.sent
            .iter()
            .filter_map(|s| s.payload["data"]["value"].as_f64())
            .collect()
    }

    fn pressure(p: f32) -> Metrics {
        Metrics {
            pressure_msl: Some(p),
            ..Metrics::default()
        }
    }

    fn measurement(min: u32, metric: Metric, value: f32) -> Measurement {
        Measurement {
            station: StationId::new("msc", "a"),
            metric,
            observed_at: at(min),
            fetched_at: at(min),
            source: Source::MscSwob,
            value,
        }
    }

    #[test]
    fn state_is_one_retained_message_per_station_with_qos_0() {
        let mut o = outbox();
        o.observe(&obs(
            0,
            Metrics {
                pressure_msl: Some(1013.0),
                ..temp(-0.5)
            },
        ));
        let sink = drain_all(&mut o);
        let [sent] = sink.sent.as_slice() else {
            panic!("one message expected: {:?}", sink.sent);
        };
        assert_eq!(sent.topic, "weather/msc-a");
        assert!(sent.retain);
        // QoS 0: the broker does not accumulate state for offline consumers.
        assert_eq!(sent.qos, Qos::AtMostOnce);
        assert_eq!(
            values(sent),
            [("pressure_msl", 1013.0), ("temperature", -0.5)]
        );
        assert_eq!(sent.payload["metrics"]["temperature"]["unit"], "°C");
        assert!(o.is_idle());
    }

    #[test]
    fn metric_missing_from_newer_observation_keeps_last_known_value() {
        let mut o = outbox();
        // An hourly report for 18:00 with pressure, then a one-minute report for 18:01 without it.
        o.observe(&obs(
            0,
            Metrics {
                temperature: Some(1.0),
                pressure_msl: Some(1013.0),
                ..Metrics::default()
            },
        ));
        drain_all(&mut o);
        o.observe(&obs(1, temp(2.0)));
        let sink = drain_all(&mut o);
        // The message replaces the previous one as a whole: the pressure for 18:00 stays in it,
        // with its own time.
        assert_eq!(
            values(&sink.sent[0]),
            [("pressure_msl", 1013.0), ("temperature", 2.0)]
        );
        let metrics = &sink.sent[0].payload["metrics"];
        assert_eq!(
            metrics["pressure_msl"]["observed_at"],
            "2026-12-09T18:00:00Z"
        );
        assert_eq!(
            metrics["temperature"]["observed_at"],
            "2026-12-09T18:01:00Z"
        );
    }

    #[test]
    fn late_observation_publishes_metrics_that_are_newer_per_metric() {
        let mut o = outbox();
        o.observe(&obs(1, temp(2.0)));
        drain_all(&mut o);
        // The hourly report for 18:00 is late: its temperature is older than the known one (18:01),
        // while pressure has never been there and is added to the previous temperature.
        o.observe(&obs(
            0,
            Metrics {
                temperature: Some(1.0),
                pressure_msl: Some(1013.0),
                ..Metrics::default()
            },
        ));
        let sink = drain_all(&mut o);
        assert_eq!(
            values(&sink.sent[0]),
            [("pressure_msl", 1013.0), ("temperature", 2.0)]
        );
    }

    #[test]
    fn repeat_is_not_republished_but_correction_is() {
        let mut o = outbox();
        o.observe(&obs(0, temp(1.0)));
        drain_all(&mut o);

        o.observe(&obs(0, temp(1.0)));
        assert!(o.is_idle(), "the same value at the same time is not news");

        o.observe(&obs(0, temp(1.5)));
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1);
        assert_eq!(values(&sink.sent[0]), [("temperature", 1.5)]);
    }

    #[test]
    fn values_are_conflated_while_unsent() {
        let mut o = outbox();
        for (min, t) in [(0, 1.0), (1, 2.0), (2, 3.0)] {
            o.observe(&obs(min, temp(t)));
        }
        assert_eq!(o.backlog().states, 1);
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1);
        assert_eq!(values(&sink.sent[0]), [("temperature", 3.0)]);
    }

    fn batch(origin: Origin, observations: Vec<Observation>) -> Batch {
        Batch {
            origin,
            observations,
            ..Batch::new(Source::MscSwob)
        }
    }

    #[test]
    fn past_state_and_events_wait_for_live_data() {
        let mut o = outbox();
        o.reconnected();
        let hourly = Metrics {
            pressure_msl: Some(1013.0),
            ..temp(-3.0)
        };
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(0, hourly)]));
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(10, temp(-2.0))]));
        // Background past does not end the wait.
        o.observe_batch(&batch(Origin::History, vec![obs(5, temp(-9.0))]));
        o.push_event(event(-3.0));
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);
        // There is no point in retrying until live data comes.
        assert!(o.is_idle());
        assert_eq!(
            o.backlog(),
            Backlog {
                states: 1,
                alerts: 1,
                events: 1
            }
        );

        // The outcome goes out: the event, the live temperature and the pressure that the live
        // report does not have.
        o.observe_batch(&batch(Origin::Live, vec![obs(20, temp(-1.0))]));
        assert!(!o.is_idle());
        let sink = drain_all(&mut o);
        assert_eq!(
            sink.topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost", "weather/msc-a"]
        );
        assert_eq!(
            values(&sink.sent[2]),
            [("pressure_msl", 1013.0), ("temperature", -1.0)]
        );
        assert!(o.is_idle());
    }

    #[test]
    fn fresh_values_do_not_wait_for_the_end_of_catch_up() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::Preview, vec![obs(50, temp(-1.0))]));
        assert_eq!(values(&drain_all(&mut o).sent[0]), [("temperature", -1.0)]);

        // Missed data: the temperature is older than the one sent, the pressure is the only one
        // known.
        let past = vec![obs(0, temp(-9.0)), obs(0, pressure(1013.0))];
        o.observe_batch(&batch(Origin::CatchUp, past));
        o.push_event(event(-9.0));
        assert!(drain_all(&mut o).sent.is_empty());
        assert!(o.is_idle());

        // Fresh values go out although catching up is running; the pressure from catching up and
        // the rule state wait.
        o.observe_batch(&batch(Origin::Preview, vec![obs(51, temp(-2.0))]));
        assert!(!o.is_idle());
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1);
        assert_eq!(values(&sink.sent[0]), [("temperature", -2.0)]);

        o.observe_batch(&batch(Origin::CatchUp, vec![obs(30, pressure(1014.0))]));
        assert!(drain_all(&mut o).sent.is_empty());
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        let sink = drain_all(&mut o);
        assert_eq!(
            sink.topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost", "weather/msc-a"]
        );
        assert_eq!(
            values(&sink.sent[2]),
            [("pressure_msl", 1014.0), ("temperature", -2.0)]
        );
        assert_eq!(o.backlog(), Backlog::default());
    }

    /// Sources catch up independently: live data of one does not release what is waiting for the
    /// other and does not wait itself.
    #[test]
    fn catch_up_of_one_source_does_not_hold_or_release_another() {
        let shmu = |min, metrics| Observation {
            station: StationId::new("shmu", "a"),
            source: Source::Shmu,
            ..obs(min, metrics)
        };
        let of_shmu = |origin, observations| Batch {
            source: Source::Shmu,
            ..batch(origin, observations)
        };
        let mut o = outbox();
        o.observe_batch(&of_shmu(Origin::CatchUp, vec![shmu(0, temp(-3.0))]));
        o.push_event(Event {
            station: StationId::new("shmu", "a"),
            ..event(-3.0)
        });

        o.observe_batch(&batch(Origin::Live, vec![obs(20, temp(-1.0))]));
        o.push_event(event(-1.0));
        assert_eq!(
            drain_all(&mut o).topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost", "weather/msc-a"]
        );
        assert!(o.is_idle());

        o.observe_batch(&of_shmu(Origin::Live, Vec::new()));
        assert_eq!(
            drain_all(&mut o).topics(),
            [
                "events/shmu-a/frost",
                "alerts/shmu-a/frost",
                "weather/shmu-a"
            ]
        );
        assert_eq!(o.backlog(), Backlog::default());
    }

    /// After a crash in the middle of catching up the broker may have newer values than the
    /// database: they were sent as fresh ones, but catching up never got to storing them. Until
    /// catching up ends, caught-up values do not get into the station message, neither together
    /// with its fresh values nor in the snapshot after reconnecting.
    #[test]
    fn caught_up_values_wait_even_when_their_station_is_sent() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(10, pressure(1013.0))]));
        o.observe_batch(&batch(Origin::Preview, vec![obs(50, temp(-1.0))]));
        assert_eq!(values(&drain_all(&mut o).sent[0]), [("temperature", -1.0)]);
        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(sink.topics(), ["status/weatherd", "weather/msc-a"]);
        assert_eq!(values(&sink.sent[1]), [("temperature", -1.0)]);

        // The same value came as a fresh one: nothing to wait for.
        o.observe_batch(&batch(Origin::Preview, vec![obs(10, pressure(1013.0))]));
        assert_eq!(
            values(&drain_all(&mut o).sent[0]),
            [("pressure_msl", 1013.0), ("temperature", -1.0)]
        );

        o.observe_batch(&batch(Origin::CatchUp, vec![obs(20, pressure(1014.0))]));
        assert!(drain_all(&mut o).sent.is_empty());
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        assert_eq!(
            values(&drain_all(&mut o).sent[0]),
            [("pressure_msl", 1014.0), ("temperature", -1.0)]
        );
    }

    /// A rule was disabled and enabled again in the middle of catching up: the closing has the time
    /// "now", while the next transition comes from a measurement of the past. The latter is the
    /// last one.
    #[test]
    fn start_after_a_disabled_rule_is_the_last_transition() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(0, temp(-3.0))]));
        let closed = Event {
            cause: Cause::RuleDisabled,
            ..transition(50, Transition::Ended, 0.0)
        };
        let started = transition(10, Transition::Started, -2.0);
        o.push_event(closed);
        o.push_event(started.clone());
        o.release_events();
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1);
        assert_eq!(sink.sent[0].payload["id"], started.id.to_string());
    }

    /// Catching up repeats what is known (the overlap with the database). This run has not sent the
    /// station yet, so the last value goes out: the broker may not have received it. Further
    /// repeats are not news.
    #[test]
    fn caught_up_repeats_are_published_once_after_restart() {
        let mut o = outbox();
        o.restore_values(&[measurement(10, Metric::Temperature, 1.0)]);
        // Older than what is known from the database: not news even for a station not sent yet.
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(5, temp(3.0))]));
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        assert!(o.is_idle());

        let repeat = || vec![obs(5, temp(3.0)), obs(10, temp(1.0))];
        o.observe_batch(&batch(Origin::CatchUp, repeat()));
        assert!(o.is_idle(), "waits for the end of the catch-up");
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        assert_eq!(values(&drain_all(&mut o).sent[0]), [("temperature", 1.0)]);
        o.observe_batch(&batch(Origin::CatchUp, repeat()));
        o.observe_batch(&batch(Origin::Live, repeat()));
        assert!(o.is_idle());
    }

    /// The same without catching up: the first poll after a restart brings the repeat.
    #[test]
    fn live_repeat_of_the_database_value_is_published_once() {
        let mut o = outbox();
        o.restore_values(&[measurement(10, Metric::Temperature, 1.0)]);
        o.observe_batch(&batch(Origin::Live, vec![obs(10, temp(1.0))]));
        assert_eq!(drain_all(&mut o).topics(), ["weather/msc-a"]);
        o.observe_batch(&batch(Origin::Live, vec![obs(10, temp(1.0))]));
        assert!(o.is_idle());
    }

    /// The fresh value is newer than the one waiting for the end of catching up: the outcome is the
    /// fresh one.
    #[test]
    fn caught_up_value_does_not_replace_a_newer_fresh_one() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(10, temp(-5.0))]));
        o.observe_batch(&batch(Origin::Preview, vec![obs(50, temp(-1.0))]));
        drain_all(&mut o);
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        assert!(o.is_idle(), "nothing newer than what was sent");
        o.reconnected();
        assert_eq!(values(&drain_all(&mut o).sent[1]), [("temperature", -1.0)]);
    }

    /// A station message replaces the previous one at the broker as a whole: after a restart the
    /// first one-minute report must not erase the hourly pressure sent by the previous run.
    #[test]
    fn values_known_before_restart_stay_in_the_station_message() {
        let mut o = outbox();
        o.restore_values(&[
            measurement(0, Metric::PressureMsl, 1012.0),
            measurement(30, Metric::PressureMsl, 1013.0),
            measurement(30, Metric::Temperature, 5.0),
        ]);
        // By themselves they are not news: neither at once nor in the snapshot after connecting.
        assert!(o.is_idle());
        o.reconnected();
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);

        o.observe_batch(&batch(Origin::Live, vec![obs(31, temp(6.0))]));
        assert_eq!(
            values(&drain_all(&mut o).sent[0]),
            [("pressure_msl", 1013.0), ("temperature", 6.0)]
        );
        // Now the station is part of the snapshot too.
        o.reconnected();
        assert_eq!(
            drain_all(&mut o).topics(),
            ["status/weatherd", "weather/msc-a"]
        );
    }

    /// While catching up, only the last transition of a pair goes out (the others are in
    /// `/v1/events`), in the order of ids.
    #[test]
    fn caught_up_events_are_the_last_transition_of_each_pair() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(0, temp(-3.0))]));
        let fog = |min, transition| Event {
            rule: RuleId::new("fog").expect("valid rule id"),
            ..self::transition(min, transition, 900.0)
        };
        let frost_started = transition(1, Transition::Started, -3.0);
        let fog_started = fog(2, Transition::Started);
        let frost_ended = transition(3, Transition::Ended, 1.0);
        let fog_ended = fog(4, Transition::Ended);
        for e in [&frost_started, &fog_started, &frost_ended, &fog_ended] {
            o.push_event(e.clone());
        }
        assert_eq!(o.backlog().events, 2);
        assert!(drain_all(&mut o).sent.is_empty());

        o.release_events();
        let sink = drain_all(&mut o);
        let ids: Vec<&Value> = sink.sent.iter().map(|s| &s.payload["id"]).collect();
        assert_eq!(
            ids,
            [&frost_ended.id.to_string(), &fog_ended.id.to_string()]
        );
        assert!(o.is_idle());

        // Catching up is still running: the next events wait for the next time.
        o.push_event(transition(5, Transition::Started, -2.0));
        assert!(drain_all(&mut o).sent.is_empty());
        // Live data: catching up is over, what was waiting goes out, new events go at once.
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        o.push_event(transition(6, Transition::Ended, 1.0));
        assert_eq!(
            drain_all(&mut o).topics(),
            [
                "events/msc-a/frost",
                "events/msc-a/frost",
                "alerts/msc-a/frost",
                "alerts/msc-a/fog",
                "weather/msc-a"
            ]
        );
    }

    #[test]
    fn history_after_restart_does_not_replace_what_the_broker_has() {
        let mut o = outbox();
        o.restore_values(&[
            measurement(45, Metric::Temperature, 1.0),
            measurement(30, Metric::Temperature, 0.5),
        ]);
        o.observe_batch(&batch(Origin::History, vec![obs(40, temp(-9.0))]));
        assert!(drain_all(&mut o).sent.is_empty());

        // Nothing is known about the station's other metrics.
        let wind = Metrics {
            wind_speed: Some(3.0),
            ..Metrics::default()
        };
        o.observe_batch(&batch(Origin::History, vec![obs(40, wind)]));
        assert_eq!(
            values(&drain_all(&mut o).sent[0]),
            [("temperature", 1.0), ("wind_speed", 3.0)]
        );
    }

    #[test]
    fn interrupted_catch_up_releases_rule_state_only() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(0, temp(-3.0))]));
        o.push_event(event(-3.0));
        assert!(drain_all(&mut o).sent.is_empty());
        o.release_rules(Source::MscSwob);
        assert_eq!(
            drain_all(&mut o).topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost"]
        );
        assert!(o.is_idle());
        o.observe_batch(&batch(Origin::Live, Vec::new()));
        assert_eq!(drain_all(&mut o).topics(), ["weather/msc-a"]);
        // The past that follows live data holds nothing back.
        o.observe_batch(&batch(Origin::History, vec![obs(10, temp(-2.0))]));
        assert_eq!(drain_all(&mut o).sent.len(), 1);
    }

    /// The broker became available in the middle of catching up: it has the state sent by the
    /// previous run (`stale: false`). The state before the downtime goes out at once with the
    /// staleness flag, while the transition and the flags from catching up wait for live data.
    #[test]
    fn state_before_downtime_is_published_during_catch_up() {
        let mut o = outbox();
        let started = transition(0, Transition::Started, -3.0);
        o.restore_alerts([started.clone()]);
        o.set_freshness([freshness(&started, Some(at(0)))]);
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(10, temp(2.0))]));
        o.push_event(transition(10, Transition::Ended, 2.0));
        o.set_freshness([freshness(&started, Some(at(10)))]);
        assert_eq!(o.backlog().alerts, 2, "restored and held states wait");

        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(sink.topics(), ["status/weatherd", "alerts/msc-a/frost"]);
        let alert = &sink.sent[1].payload;
        assert_eq!(alert["event_id"], started.id.to_string());
        assert_eq!(alert["active"], true);
        assert_eq!(alert["stale"], true);
        assert_eq!(alert["stale_since"], "2026-12-09T18:00:00Z");
        assert!(o.is_idle());

        // A reconnection in the middle of catching up: the same again, not the outcome of catching
        // up.
        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["event_id"], started.id.to_string());

        o.observe_batch(&batch(Origin::Live, vec![obs(20, temp(2.5))]));
        let sink = drain_all(&mut o);
        assert_eq!(
            sink.topics()[..2],
            ["events/msc-a/frost", "alerts/msc-a/frost"]
        );
        let alert = &sink.sent[1].payload;
        assert_eq!(alert["active"], false);
        assert_eq!(alert["stale_since"], "2026-12-09T18:10:00Z");
        assert_eq!(o.backlog(), Backlog::default());
    }

    /// A pair about which nothing was known before catching up: nothing to publish while it is
    /// running.
    #[test]
    fn pair_unknown_before_catch_up_waits_for_live_data() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::CatchUp, vec![obs(0, temp(-3.0))]));
        o.push_event(event(-3.0));
        o.reconnected();
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);
        o.reconnected();
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);
        o.release_rules(Source::MscSwob);
        assert_eq!(
            drain_all(&mut o).topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost"]
        );
    }

    /// The temperature `t` at station `msc-{id}` at 18:`min`.
    fn temp_at(id: &str, min: u32, t: f32) -> Observation {
        Observation {
            station: StationId::new("msc", id),
            ..obs(min, temp(t))
        }
    }

    /// Temperature observations of four stations: `msc-a` … `msc-d`.
    fn four_stations() -> Vec<Observation> {
        ["a", "b", "c", "d"].map(|id| temp_at(id, 0, 1.0)).into()
    }

    #[test]
    fn full_sink_stops_drain_and_nothing_is_lost_or_duplicated() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::Live, four_stations()));
        let mut sink = FakeSink::with_capacity(2);
        assert_eq!(o.drain(&mut sink), 2);
        assert_eq!(o.backlog().states, 2);

        sink.capacity = usize::MAX;
        assert_eq!(o.drain(&mut sink), 2);
        assert!(o.is_idle());
        assert_eq!(
            sink.topics(),
            [
                "weather/msc-a",
                "weather/msc-b",
                "weather/msc-c",
                "weather/msc-d"
            ]
        );
    }

    #[test]
    fn reconnect_republishes_snapshot_after_online_status() {
        let mut o = outbox();
        o.observe(&obs(0, temp(1.0)));
        o.observe(&temp_at("b", 0, 2.0));
        o.push_event(event(1.0));
        drain_all(&mut o);

        o.reconnected();
        let sink = drain_all(&mut o);
        // online + the rule state + 2 values; the event itself is not sent again.
        assert_eq!(sink.sent.len(), 4, "{:?}", sink.topics());
        assert_eq!(sink.sent[0].topic, "status/weatherd");
        assert_eq!(sink.sent[0].payload, "online");
        assert!(sink.sent[0].retain, "status is retained");
        assert_eq!(sink.sent[0].qos, Qos::AtLeastOnce);
        assert_eq!(sink.sent[1].topic, "alerts/msc-a/frost");
        let mut states = sink.topics()[2..].to_vec();
        states.sort_unstable();
        assert_eq!(states, ["weather/msc-a", "weather/msc-b"]);
    }

    #[test]
    fn reconnect_during_partial_drain_does_not_duplicate_station() {
        let mut o = outbox();
        o.observe_batch(&batch(Origin::Live, four_stations()));
        // 2 stations out of 4 have left, the others are still in the queue.
        o.drain(&mut FakeSink::with_capacity(2));
        assert_eq!(o.backlog().states, 2);

        o.reconnected();
        // The snapshot is all 4 stations, each in the queue once.
        assert_eq!(o.station_queue.len(), 4);

        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1 + 4, "{:?}", sink.topics());
        assert!(o.is_idle());
        assert_eq!(o.backlog(), Backlog::default());
    }

    /// The last mark the publisher put at the broker.
    fn mark_in(sink: &FakeSink) -> BrokerState {
        let sent = sink.sent.last().expect("mark is sent");
        assert_eq!(sent.topic, "status/weatherd/sync");
        assert!(sent.retain, "the mark is retained");
        let payload = serde_json::to_vec(&sent.payload).expect("json");
        match SyncMessage::decode(&payload) {
            Some(SyncMessage::Mark { seq, .. }) => BrokerState::UpTo(seq),
            other => panic!("{other:?}"),
        }
    }

    /// A network failure: the broker has everything sent before the mark. Only what came later goes
    /// out.
    #[test]
    fn reconnect_sends_again_only_what_was_sent_after_the_mark() {
        let mut o = outbox();
        o.observe(&temp_at("a", 0, 1.0));
        o.observe(&temp_at("b", 0, 1.0));
        o.push_event(event(-1.0));
        o.mark();
        let mark = mark_in(&drain_all(&mut o));
        assert!(o.is_idle());

        o.observe(&temp_at("b", 1, 2.0));
        drain_all(&mut o);
        o.on_connected();
        // Until the broker has answered: `online`, but no snapshot.
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);
        assert_eq!(o.resend(mark), (1, 0));
        assert_eq!(drain_all(&mut o).topics(), ["weather/msc-b"]);

        // A second disconnect before a new mark: what was resent is in question again.
        o.on_connected();
        assert_eq!(o.resend(mark), (1, 0));
        drain_all(&mut o);
        o.mark();
        let mark = mark_in(&drain_all(&mut o));
        o.on_connected();
        assert_eq!(o.resend(mark), (0, 0));
    }

    /// The broker came up from a copy on disk: its mark is old, so everything newer goes out.
    #[test]
    fn older_mark_means_more_is_sent_again() {
        let mut o = outbox();
        o.observe(&temp_at("a", 0, 1.0));
        o.mark();
        let old = mark_in(&drain_all(&mut o));
        o.push_event(event(-1.0));
        o.observe(&temp_at("b", 0, 1.0));
        o.mark();
        let new = mark_in(&drain_all(&mut o));
        assert_ne!(old, new);
        o.on_connected();
        assert_eq!(o.resend(old), (1, 1));
        drain_all(&mut o);
        // There is no mark or it is someone else's: the whole snapshot.
        o.on_connected();
        assert_eq!(o.resend(BrokerState::Unknown), (2, 1));
    }

    /// Until it is known what the broker still has, a mark would also confirm what was lost.
    #[test]
    fn mark_waits_until_the_lost_state_is_queued_again() {
        let mut o = outbox();
        o.observe(&temp_at("a", 0, 1.0));
        drain_all(&mut o);
        o.mark();
        o.on_connected();
        assert_eq!(drain_all(&mut o).topics(), ["status/weatherd"]);
        assert!(o.is_idle(), "nothing can be sent before the answer");
        o.resend(BrokerState::Empty);
        assert_eq!(
            drain_all(&mut o).topics(),
            ["weather/msc-a", "status/weatherd/sync"]
        );
        // No new mark is needed while nothing has been sent.
        o.mark();
        assert!(o.is_idle());
    }

    /// What was sent in the new connection while the broker was answering does not go out twice.
    #[test]
    fn state_sent_while_the_broker_answers_is_not_repeated() {
        let mut o = outbox();
        o.on_connected();
        o.observe(&temp_at("a", 0, 1.0));
        drain_all(&mut o);
        assert_eq!(o.resend(BrokerState::Empty), (0, 0));
        assert!(o.is_idle());
    }

    /// An empty broker also needs the stations known only from the database: it has nothing newer.
    #[test]
    fn empty_broker_gets_values_known_only_from_the_database() {
        let mut o = outbox();
        o.restore_values(&[measurement(0, Metric::Temperature, 5.0)]);
        o.on_connected();
        assert_eq!(o.resend(BrokerState::Unknown), (0, 0));
        o.on_connected();
        assert_eq!(o.resend(BrokerState::Empty), (1, 0));
        let sink = drain_all(&mut o);
        assert_eq!(values(&sink.sent[1]), [("temperature", 5.0)]);
        // Sent by this run: from here on a station like any other.
        o.on_connected();
        assert_eq!(o.resend(BrokerState::Unknown), (1, 0));
    }

    #[test]
    fn events_go_first_then_alerts_then_state() {
        let mut o = outbox();
        o.observe(&obs(0, temp(-0.4)));
        o.push_event(event(-0.4));
        let sink = drain_all(&mut o);
        assert_eq!(
            sink.topics(),
            ["events/msc-a/frost", "alerts/msc-a/frost", "weather/msc-a"]
        );
        let event = &sink.sent[0];
        assert!(!event.retain, "events are not retained");
        assert_eq!(event.qos, Qos::AtLeastOnce);
        let alert = &sink.sent[1];
        assert!(alert.retain, "rule state is retained");
        assert_eq!(alert.qos, Qos::AtLeastOnce);
        assert_eq!(alert.payload["active"], true);
        assert_eq!(alert.payload["event_id"], event.payload["id"]);
    }

    #[test]
    fn rule_state_is_conflated_to_the_last_transition() {
        let mut o = outbox();
        o.push_event(transition(0, Transition::Started, -0.4));
        o.push_event(transition(30, Transition::Ended, 0.6));
        assert_eq!(o.backlog().alerts, 1);
        let sink = drain_all(&mut o);
        // Both events in order; one rule state, the last.
        assert_eq!(
            sink.topics(),
            [
                "events/msc-a/frost",
                "events/msc-a/frost",
                "alerts/msc-a/frost"
            ]
        );
        assert_eq!(sink.sent[0].payload["type"], "frost.started");
        assert_eq!(sink.sent[1].payload["type"], "frost.ended");
        assert_eq!(sink.sent[2].payload["active"], false);
        assert_eq!(sink.sent[2].payload["since"], "2026-12-09T18:30:00Z");
    }

    #[test]
    fn older_transition_does_not_roll_back_rule_state() {
        let mut o = outbox();
        o.push_event(transition(30, Transition::Ended, 0.6));
        drain_all(&mut o);
        o.restore_alerts([transition(0, Transition::Started, -0.4)]);
        assert!(o.is_idle(), "older transition must not change rule state");

        o.reconnected();
        let sink = drain_all(&mut o);
        let alert = sink
            .sent
            .iter()
            .find(|s| s.topic == "alerts/msc-a/frost")
            .expect("rule state in snapshot");
        assert_eq!(alert.payload["active"], false);
    }

    #[test]
    fn restored_rule_state_goes_out_with_snapshot_without_events() {
        let mut o = outbox();
        let restored = transition(0, Transition::Started, -0.4);
        o.restore_alerts([restored.clone()]);
        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(sink.topics(), ["status/weatherd", "alerts/msc-a/frost"]);
        assert_eq!(sink.sent[1].payload["event_id"], restored.id.to_string());
        assert_eq!(o.backlog(), Backlog::default());
    }

    #[test]
    fn retired_rule_state_is_cleared_in_every_snapshot() {
        let mut o = outbox();
        let live = transition(0, Transition::Started, -0.4);
        let mut retired = transition(0, Transition::Started, -0.4);
        retired.rule = RuleId::new("fog").expect("valid rule id");
        o.restore_alerts([live, retired.clone()]);
        o.apply_rule_changes(retire(&[&retired, &retired]));
        assert_eq!(o.backlog().alerts, 2);

        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(
            sink.topics(),
            ["status/weatherd", "alerts/msc-a/frost", "alerts/msc-a/fog"]
        );
        let clear = &sink.sent[2];
        assert!(clear.retain, "empty retained message clears the topic");
        assert_eq!(clear.qos, Qos::AtLeastOnce);
        assert_eq!(clear.payload, Value::String(String::new()));
        assert!(o.is_idle());

        // The broker may not have received the clearing before the disconnect: it is repeated in
        // the snapshot.
        o.reconnected();
        let sink = drain_all(&mut o);
        assert!(sink.topics().contains(&"alerts/msc-a/fog"));
    }

    #[test]
    fn retired_pair_loses_its_live_state_until_the_next_transition() {
        let mut o = outbox();
        let ended = transition(10, Transition::Ended, 0.6);
        o.push_event(ended.clone());
        drain_all(&mut o);

        // The rule was deleted on the fly: its state had been sent and is now cleared.
        o.apply_rule_changes(retire(&[&ended]));
        let sink = drain_all(&mut o);
        assert_eq!(sink.topics(), ["alerts/msc-a/frost"]);
        assert_eq!(sink.sent[0].payload, Value::String(String::new()));

        o.push_event(transition(20, Transition::Started, -1.0));
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["active"], true);
    }

    #[test]
    fn freshness_changes_only_an_existing_state_and_a_transition_resets_it() {
        let mut o = outbox();
        let started = transition(0, Transition::Started, -0.4);
        o.set_freshness([freshness(&started, Some(at(5)))]);
        assert!(o.is_idle(), "no state, nothing to publish");

        o.push_event(started.clone());
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["stale"], false);

        o.set_freshness([freshness(&started, Some(at(5)))]);
        let sink = drain_all(&mut o);
        assert_eq!(sink.topics(), ["alerts/msc-a/frost"], "not an event");
        let payload = &sink.sent[0].payload;
        assert_eq!(payload["active"], true, "staleness is not an end");
        assert_eq!(payload["stale"], true);
        assert_eq!(payload["stale_since"], "2026-12-09T18:05:00Z");
        o.set_freshness([freshness(&started, Some(at(5)))]);
        assert!(o.is_idle(), "nothing new");

        // The snapshot after reconnecting keeps the flag.
        o.reconnected();
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["stale"], true);

        o.push_event(transition(30, Transition::Ended, 0.6));
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["stale"], false);
        assert_eq!(sink.sent[1].payload["stale_since"], Value::Null);
    }

    #[test]
    fn freshness_does_not_revive_a_cleared_state() {
        let mut o = outbox();
        let started = transition(0, Transition::Started, -0.4);
        o.push_event(started.clone());
        let mut changes = retire(&[&started]);
        changes.freshness.push(freshness(&started, Some(at(5))));
        o.apply_rule_changes(changes);
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload, Value::String(String::new()));
    }

    #[test]
    fn disabled_rule_sends_ended_and_clears_its_state() {
        let mut o = outbox();
        o.push_event(transition(0, Transition::Started, -0.4));
        drain_all(&mut o);

        let disabled = Event {
            cause: Cause::RuleDisabled,
            ..transition(10, Transition::Ended, 0.0)
        };
        o.push_event(disabled.clone());
        let sink = drain_all(&mut o);
        // A subscriber of events alone learns that the rule has ended; there is no state any more.
        assert_eq!(sink.topics(), ["events/msc-a/frost", "alerts/msc-a/frost"]);
        assert_eq!(sink.sent[0].payload["type"], "frost.ended");
        assert_eq!(sink.sent[0].payload["data"]["reason"], "rule_disabled");
        assert_eq!(sink.sent[1].payload, Value::String(String::new()));

        // The same transition from the database (the rule is enabled again): still no state.
        let mut o = outbox();
        o.restore_alerts([disabled]);
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[0].payload, Value::String(String::new()));
        // A new started brings the state back.
        o.push_event(transition(20, Transition::Started, -1.0));
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent[1].payload["active"], true);
    }

    #[test]
    fn retired_clearing_waits_for_a_full_sink() {
        let mut o = outbox();
        o.apply_rule_changes(retire(&[&transition(0, Transition::Started, -0.4)]));
        o.reconnected();
        let mut sink = FakeSink::with_capacity(1); // the status only
        o.drain(&mut sink);
        assert!(!o.is_idle());
        sink.capacity = 2;
        o.drain(&mut sink);
        assert_eq!(sink.topics(), ["status/weatherd", "alerts/msc-a/frost"]);
        assert!(o.is_idle());
    }

    #[test]
    fn event_keeps_its_id_across_retries() {
        let mut o = outbox();
        let e = event(-0.4);
        let id = e.id.to_string();
        o.push_event(e);
        let mut sink = FakeSink::with_capacity(0);
        o.drain(&mut sink);
        sink.capacity = 1;
        o.drain(&mut sink);

        assert_eq!(sink.rejected[0]["id"], id.as_str());
        assert_eq!(sink.sent[0].payload["id"], id.as_str());
    }

    #[test]
    fn events_beyond_the_cap_wait_until_trimmed() {
        let mut o = outbox(); // the limit is 3 events
        for v in [1.0, 2.0, 3.0, 4.0, 5.0] {
            o.push_event(event(v));
        }
        // The broker is available: a burst above the limit goes out in full.
        assert_eq!(event_values(&drain_all(&mut o)), [1.0, 2.0, 3.0, 4.0, 5.0]);
    }

    #[test]
    fn event_queue_overflow_drops_oldest_but_keeps_rule_state() {
        let mut o = outbox(); // the limit is 3 events
        for (min, v) in [(0, 1.0), (1, 2.0), (2, 3.0), (3, 4.0)] {
            o.push_event(transition(min, Transition::Started, v));
        }
        // The broker is down: the publisher trims the queue.
        o.drop_excess_events();
        let sink = drain_all(&mut o);
        assert_eq!(event_values(&sink), [2.0, 3.0, 4.0]);
        let alert = sink.sent.last().expect("rule state");
        assert_eq!(alert.topic, "alerts/msc-a/frost");
        assert_eq!(alert.payload["value"].as_f64(), Some(4.0));
    }

    #[test]
    fn requeued_events_go_before_queued_ones_and_count_toward_the_cap() {
        let mut o = outbox(); // the limit is 3 events
        let encoded = |v: f32| encode_event(&event(v)).expect("encodable");
        o.push_event(event(3.0));
        // Those returned after a lost session are older than everything in the queue: they go to
        // its head in their previous order.
        o.requeue_events(vec![encoded(1.0), encoded(2.0)]);
        assert_eq!(event_values(&drain_all(&mut o)), [1.0, 2.0, 3.0]);

        // Beyond the limit the oldest are dropped, which means the returned ones.
        o.push_event(event(4.0));
        o.push_event(event(5.0));
        o.requeue_events(vec![encoded(1.0), encoded(2.0)]);
        o.drop_excess_events();
        assert_eq!(event_values(&drain_all(&mut o)), [2.0, 4.0, 5.0]);
    }

    #[test]
    fn offline_replaces_unsent_online() {
        let mut o = outbox();
        o.reconnected();
        o.set_status(Status::Offline);
        let sink = drain_all(&mut o);
        assert_eq!(sink.sent.len(), 1);
        assert_eq!(sink.sent[0].payload, "offline");
    }

    #[test]
    fn station_that_breaks_topic_structure_is_skipped() {
        let mut o = outbox();
        let evil = StationId::from("msc/evil".to_owned());
        o.observe(&Observation {
            station: evil.clone(),
            ..obs(0, temp(1.0))
        });
        assert!(o.is_idle());

        o.push_event(Event {
            station: evil,
            ..event(-0.4)
        });
        let sink = drain_all(&mut o);
        assert!(sink.sent.is_empty(), "{:?}", sink.topics());
        assert!(o.is_idle());
    }
}
