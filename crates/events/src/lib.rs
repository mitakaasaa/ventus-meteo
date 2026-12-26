//! Publishing to MQTT (Mosquitto): retained state of metrics `weather/{station}` (all metrics of a
//! station in one message, QoS 0), retained state of rules `alerts/{station}/{rule}` (QoS 1), rule
//! events `events/{station}/{rule}` in the CloudEvents 1.0 format (QoS 1) and the service status
//! `status/{client_id}` (`status/weatherd` by default, QoS 1). Topics of a user's rules are in the
//! user's branch: `users/{owner}/alerts/...` and `users/{owner}/events/...`.
//!
//! The processor sends an [`Update`] through a bounded channel and never waits for the broker:
//! [`run_publisher`] accumulates what is unsent in a queue with conflation (only the latest state
//! is kept for each station and each "station, rule" pair) and after every (re)connection resends
//! the state that the broker may not have (the retained mark in `status/{client_id}/sync` tells
//! what it has). QoS 1 is "at least once": consumers must be ready for duplicates (of events, by
//! `id`).

mod message;
mod outbox;
mod publisher;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use ventus_core::{Batch, Event, RuleId, StationId};

pub use message::{
    ALERT_SCHEMA_VERSION, ClientId, EVENT_SCHEMA_VERSION, EVENT_SOURCE, InvalidClientId,
    STATE_SCHEMA_VERSION, STATUS_OFFLINE, STATUS_ONLINE, alert_topic, event_topic, state_topic,
    status_topic,
};
pub use publisher::{Credentials, PublisherConfig, run_publisher};

/// State of the rules at startup.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuleStates {
    /// The last transition of each rule at each station (from the database): the retained
    /// `alerts/...` of the snapshot come from them. They do not produce events.
    pub transitions: Vec<Event>,
    /// What has changed since the previous run; applied on top of `transitions`.
    pub changes: RuleChanges,
}

/// What loading a new set of rules changed in their state, at startup or on the fly.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuleChanges {
    /// New events: the rule engine closed the active states of changed and disabled rules.
    /// Published as ordinary events.
    pub closed: Vec<Event>,
    /// Pairs that are no longer tracked (the rule is disabled or deleted, or the station is out of
    /// its scope): their retained `alerts/...` is cleared, otherwise it would stay forever.
    pub retired: Vec<(StationId, RuleId)>,
    pub freshness: Vec<Freshness>,
}

impl RuleChanges {
    pub fn is_empty(&self) -> bool {
        self.closed.is_empty() && self.retired.is_empty() && self.freshness.is_empty()
    }
}

/// Whether fresh measurements confirm the state of a rule at a station. Not an event: the weather
/// has not changed, the station just went silent or started talking again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Freshness {
    pub station: StationId,
    pub rule: RuleId,
    /// Time of the last measurement by which the rule could be checked, if that was too long ago;
    /// `None`: the data is fresh again.
    pub stale_since: Option<DateTime<Utc>>,
}

/// What the processor passes to the publisher.
#[derive(Debug, Clone, PartialEq)]
pub enum Update {
    /// A batch after it was applied to the hot state, all of it, including observations that are
    /// outdated for the hot state: the publisher decides whether a value is newer by the
    /// `observed_at` of each metric. Shared with the database writer (`Arc`), the processor does
    /// not copy it.
    Batch(Arc<Batch>),
    /// Rule events (transitions) of one batch, in the order of creation. One message per batch: a
    /// cold spell over the whole network gives hundreds of events at once, and the channel is
    /// short.
    Events(Vec<Event>),
    /// The data behind rule states has gone stale or is fresh again; changes only.
    Freshness(Vec<Freshness>),
    /// The set of rules was changed on the fly.
    Rules(RuleChanges),
}
