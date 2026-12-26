//! Format of messages on the wire: topics and payloads.
//!
//! This is a public contract with consumers (as `api/src/model.rs` is for REST). Versioning: a new
//! field does not change `schemaversion` (consumers ignore unknown fields); a breaking change means
//! a new `schemaversion` and a new topic prefix (`v2/weather/...`), while the old topics are
//! published in parallel: a retained topic holds one message, so two versions cannot share it.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use uuid::Uuid;
use ventus_core::{Event, Metric, RuleId, Source, StationId, Transition, Trigger};

/// Schema version of the `weather/{station}` payload.
pub const STATE_SCHEMA_VERSION: &str = "1";
/// Schema version of the `alerts/{station}/{rule}` payload.
pub const ALERT_SCHEMA_VERSION: &str = "1";
/// Schema version of events (the CloudEvents extension `schemaversion`).
pub const EVENT_SCHEMA_VERSION: &str = "1";
/// CloudEvents `source`: who produced the event.
pub const EVENT_SOURCE: &str = "/ventus/weatherd";

/// Payload of `status/{client_id}`: the service is connected to the broker.
pub const STATUS_ONLINE: &str = "online";
/// Payload of `status/{client_id}`: the service has disconnected (normally or by the Last Will).
pub const STATUS_OFFLINE: &str = "offline";

/// Maximum length of a [`ClientId`].
const CLIENT_ID_MAX_LEN: usize = 64;

/// Name of the service at the broker: the last level of the status topic `status/{client_id}`,
/// hence only `[A-Za-z0-9_-]`, 1–64 characters.
///
/// The client id of the connection begins with it, but as a whole that one is secret
/// ([`crate::PublisherConfig::connection_id`]): everyone can see the name in the status topic.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientId(String);

impl ClientId {
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidClientId> {
        let id = id.into();
        let valid = !id.is_empty()
            && id.len() <= CLIENT_ID_MAX_LEN
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        if valid {
            Ok(Self(id))
        } else {
            Err(InvalidClientId(id))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for ClientId {
    /// `weatherd`: the default status topic is `status/weatherd`.
    fn default() -> Self {
        Self("weatherd".to_owned())
    }
}

impl fmt::Display for ClientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ClientId {
    type Err = InvalidClientId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid mqtt client id {0:?}: expected 1-64 characters from [A-Za-z0-9_-]")]
pub struct InvalidClientId(pub String);

/// Topic of the current state of a station: `weather/{station}` (retained), all metrics in one
/// message. `None`: the station id cannot be a topic level (empty, or contains `/`, `+`, `#`).
pub fn state_topic(station: &StationId) -> Option<String> {
    is_valid_station(station).then(|| format!("weather/{station}"))
}

/// Service topic of the publisher: `status/{client_id}/sync`, the mark up to which all state has
/// been sent ([`SyncMessage`]). Consumers do not need it.
pub(crate) fn sync_topic(client_id: &ClientId) -> String {
    format!("status/{client_id}/sync")
}

/// A message in [`sync_topic`] that the publisher writes to itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SyncMessage {
    /// Retained: the broker has all the state sent by the run `run` before this message, since it
    /// processes the messages of a connection in order. The number grows with every mark.
    Mark { run: Uuid, seq: u64 },
    /// Not retained, right after subscribing: a retained mark, if there is one, arrives earlier. If
    /// only the probe came back, the broker has no mark.
    Probe { run: Uuid },
}

impl SyncMessage {
    pub fn encode(&self) -> Vec<u8> {
        // The fields are numbers and a uuid: serialization does not fail.
        serde_json::to_vec(self).unwrap_or_default()
    }

    pub fn decode(payload: &[u8]) -> Option<Self> {
        serde_json::from_slice(payload).ok()
    }
}

/// Topic level of events.
const EVENTS: &str = "events";
/// Topic level of rule states.
const ALERTS: &str = "alerts";
/// First level of the users' branches.
const USERS: &str = "users";

/// Topic of events: `events/{station}/{rule}` (not retained); for a user rule,
/// `users/{owner}/events/{station}/{rule}`. `None`: the station id cannot be a topic level.
pub fn event_topic(station: &StationId, rule: &RuleId) -> Option<String> {
    rule_topic(EVENTS, station, rule)
}

/// A publication to a topic of events: such messages must not be lost when the broker loses the
/// session (the snapshot will not restore them).
pub(crate) fn is_event_topic(topic: &str) -> bool {
    let mut levels = topic.split('/');
    match levels.next() {
        // users/{owner}/events/...
        Some(USERS) => levels.nth(1) == Some(EVENTS),
        first => first == Some(EVENTS),
    }
}

/// Topic of the current state of a rule: `alerts/{station}/{rule}` (retained); for a user rule,
/// `users/{owner}/alerts/{station}/{rule}`. `None`: the station id cannot be a topic level.
pub fn alert_topic(station: &StationId, rule: &RuleId) -> Option<String> {
    rule_topic(ALERTS, station, rule)
}

/// User rules are visible only to their owners, so their topics are in a separate branch: the
/// broker decides who may do what by whole topic levels (`deploy/mosquitto.acl`).
fn rule_topic(kind: &str, station: &StationId, rule: &RuleId) -> Option<String> {
    // RuleId was checked on creation, and the owner is a part of it; the station is checked here.
    is_valid_station(station).then(|| match rule.owner() {
        Some(owner) => format!("{USERS}/{owner}/{kind}/{station}/{rule}"),
        None => format!("{kind}/{station}/{rule}"),
    })
}

/// Status topic of the service: `status/{client_id}` (retained), `status/weatherd` by default.
pub fn status_topic(client_id: &ClientId) -> String {
    format!("status/{client_id}")
}

/// Whether a station id can be a topic level: not empty, without the separator `/`, the wildcards
/// `+`/`#` and NUL.
pub(crate) fn is_valid_station(station: &StationId) -> bool {
    let id = station.as_str();
    !id.is_empty() && !id.contains(['/', '+', '#', '\0'])
}

/// The last known value of a metric at a station.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct MetricValue {
    pub value: f32,
    pub observed_at: DateTime<Utc>,
    pub fetched_at: DateTime<Utc>,
    pub source: Source,
}

/// The last known values of all metrics of a station, indexed by [`Metric::index`].
pub(crate) type StationValues = [Option<MetricValue>; Metric::COUNT];

/// Payload of `weather/{station}`: the last known value of each metric. Each has its own times and
/// source: hourly pressure stays in the message next to one-minute temperature. A metric about
/// which nothing is known is absent from `metrics` (there is never a `null`).
#[derive(Serialize)]
struct StatePayload<'a> {
    station: &'a str,
    metrics: Metrics<'a>,
    schemaversion: &'static str,
}

struct Metrics<'a>(&'a StationValues);

impl Serialize for Metrics<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for metric in Metric::ALL {
            if let Some(v) = &self.0[metric.index()] {
                let payload = MetricPayload {
                    value: v.value,
                    unit: metric.unit(),
                    observed_at: v.observed_at,
                    fetched_at: v.fetched_at,
                    source: v.source.as_str(),
                };
                map.serialize_entry(metric.name(), &payload)?;
            }
        }
        map.end()
    }
}

/// Value of a metric in `weather/{station}`: SI units.
#[derive(Serialize)]
struct MetricPayload {
    value: f32,
    unit: &'static str,
    observed_at: DateTime<Utc>,
    fetched_at: DateTime<Utc>,
    source: &'static str,
}

pub(crate) fn state_payload(
    station: &StationId,
    values: &StationValues,
) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&StatePayload {
        station: station.as_str(),
        metrics: Metrics(values),
        schemaversion: STATE_SCHEMA_VERSION,
    })
}

/// Payload of `alerts/{station}/{rule}`: the current state of a rule at a station, flat JSON like
/// `weather/...` (this is a state, not an event). The last transition determines the state:
/// `active` after `started`, `since` is the time of that transition, `metric`…`threshold` are its
/// values (for a window rule `value` is the aggregate over the window; for others `aggregate` and
/// `window_secs` are `null`), `event_id` is the id of the transition event (it can be found in
/// `/v1/events`). If the rule is disabled at the station, there is no state and the topic is
/// cleared (an empty payload), so the values here are always present.
///
/// `stale`: the station went silent (or the rule window has too large a gap), and nothing confirms
/// `active` any more; `stale_since` is the time of the last measurement by which the rule could be
/// checked (`null` while the data is fresh).
#[derive(Serialize)]
struct AlertPayload<'a> {
    station: &'a str,
    rule: &'a str,
    active: bool,
    since: DateTime<Utc>,
    metric: &'static str,
    aggregate: Option<&'static str>,
    window_secs: Option<u32>,
    value: Option<f32>,
    threshold: Option<f32>,
    stale: bool,
    stale_since: Option<DateTime<Utc>>,
    event_id: Uuid,
    schemaversion: &'static str,
}

/// State of a rule after the transition `event`; `stale_since` is the time of the last measurement
/// if the data is stale.
pub(crate) fn alert_payload(
    event: &Event,
    stale_since: Option<DateTime<Utc>>,
) -> serde_json::Result<Vec<u8>> {
    let trigger = event.cause.trigger();
    serde_json::to_vec(&AlertPayload {
        station: event.station.as_str(),
        rule: event.rule.as_str(),
        active: event.transition == Transition::Started,
        since: event.observed_at,
        metric: event.metric.name(),
        aggregate: event.window.map(|w| w.aggregate.name()),
        window_secs: event.window.map(|w| w.secs),
        value: trigger.map(|t| t.value),
        threshold: trigger.map(|t| t.threshold),
        stale: stale_since.is_some(),
        stale_since,
        event_id: event.id,
        schemaversion: ALERT_SCHEMA_VERSION,
    })
}

/// CloudEvents 1.0 envelope in structured mode. Top-level attributes are only `a-z0-9` (a
/// requirement of the specification), the payload is in `data`.
#[derive(Serialize)]
struct CloudEvent<'a> {
    specversion: &'static str,
    id: Uuid,
    source: &'static str,
    #[serde(rename = "type")]
    kind: String,
    subject: &'a str,
    time: DateTime<Utc>,
    datacontenttype: &'static str,
    schemaversion: &'static str,
    data: EventData<'a>,
}

/// `data` of an event. `value` and `previous_value` are measurements, or, for a window rule
/// (`aggregate` and `window_secs` are not `null`), aggregates over the window. `fetched_at` and
/// `source` are those of the measurement that caused the transition (`source` here is the provider,
/// as in `weather/...` and REST; `source` of the envelope is weatherd). `reason` is why the
/// transition happened ([`ventus_core::Cause`]); `rule_disabled` has no measurement, and all of its
/// fields are `null`.
#[derive(Serialize)]
struct EventData<'a> {
    rule: &'a str,
    reason: &'static str,
    metric: &'static str,
    aggregate: Option<&'static str>,
    window_secs: Option<u32>,
    value: Option<f32>,
    previous_value: Option<f32>,
    threshold: Option<f32>,
    fetched_at: Option<DateTime<Utc>>,
    source: Option<&'static str>,
}

/// An event in the CloudEvents format. `id` is the one assigned to the event on creation: resending
/// does not change it, and it equals the `id` in `/v1/events` (consumers deduplicate by it).
pub(crate) fn event_payload(event: &Event) -> serde_json::Result<Vec<u8>> {
    let trigger: Option<&Trigger> = event.cause.trigger();
    serde_json::to_vec(&CloudEvent {
        specversion: "1.0",
        id: event.id,
        source: EVENT_SOURCE,
        kind: format!("{}.{}", event.rule, event.transition.as_str()),
        subject: event.station.as_str(),
        time: event.observed_at,
        datacontenttype: "application/json",
        schemaversion: EVENT_SCHEMA_VERSION,
        data: EventData {
            rule: event.rule.as_str(),
            reason: event.cause.reason(),
            metric: event.metric.name(),
            aggregate: event.window.map(|w| w.aggregate.name()),
            window_secs: event.window.map(|w| w.secs),
            value: trigger.map(|t| t.value),
            previous_value: trigger.and_then(|t| t.previous_value),
            threshold: trigger.map(|t| t.threshold),
            fetched_at: trigger.map(|t| t.fetched_at),
            source: trigger.map(|t| t.source.as_str()),
        },
    })
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::{Value, json};
    use ventus_core::{Cause, Window, WindowAggregate};

    use super::*;

    fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 7, h, m, s)
            .single()
            .expect("valid time")
    }

    fn station() -> StationId {
        StationId::new("msc", "2202578")
    }

    fn frost_started() -> Event {
        Event {
            id: Uuid::now_v7(),
            rule: RuleId::new("frost").expect("valid rule id"),
            station: station(),
            transition: Transition::Started,
            observed_at: at(6, 41, 0),
            metric: Metric::Temperature,
            window: None,
            cause: Cause::Threshold(Trigger {
                value: -0.4,
                previous_value: Some(0.3),
                threshold: 0.0,
                fetched_at: at(6, 41, 31),
                source: Source::MscSwob,
            }),
        }
    }

    fn event_json(event: &Event) -> Value {
        let payload = event_payload(event).expect("serializable");
        serde_json::from_slice(&payload).expect("valid json")
    }

    fn alert_json(event: &Event, stale_since: Option<DateTime<Utc>>) -> Value {
        let payload = alert_payload(event, stale_since).expect("serializable");
        serde_json::from_slice(&payload).expect("valid json")
    }

    #[test]
    fn state_payload_has_every_known_metric_in_documented_order() {
        let mut values = StationValues::default();
        values[Metric::Temperature.index()] = Some(MetricValue {
            value: -0.4,
            observed_at: at(6, 41, 0),
            fetched_at: at(6, 41, 31),
            source: Source::MscSwob,
        });
        // Hourly pressure with its own time.
        values[Metric::PressureMsl.index()] = Some(MetricValue {
            value: 1013.2,
            observed_at: at(6, 0, 0),
            fetched_at: at(6, 1, 12),
            source: Source::MscSwob,
        });
        let json = state_payload(&station(), &values).expect("serializable");
        assert_eq!(
            String::from_utf8(json).expect("utf-8"),
            concat!(
                r#"{"station":"msc-2202578","metrics":{"#,
                r#""temperature":{"value":-0.4,"unit":"°C","observed_at":"2026-12-07T06:41:00Z","fetched_at":"2026-12-07T06:41:31Z","source":"msc-swob"},"#,
                r#""pressure_msl":{"value":1013.2,"unit":"hPa","observed_at":"2026-12-07T06:00:00Z","fetched_at":"2026-12-07T06:01:12Z","source":"msc-swob"}"#,
                r#"},"schemaversion":"1"}"#
            )
        );
    }

    #[test]
    fn event_matches_cloudevents_example_from_claude_md() {
        let event = frost_started();
        let id = event.id;
        let json = event_json(&event);
        assert_eq!(
            json,
            json!({
                "specversion": "1.0", "id": id.to_string(), "source": "/ventus/weatherd",
                "type": "frost.started", "subject": "msc-2202578", "time": "2026-12-07T06:41:00Z",
                "datacontenttype": "application/json", "schemaversion": "1",
                "data": {"rule": "frost", "reason": "threshold", "metric": "temperature",
                         "aggregate": null, "window_secs": null, "value": -0.4, "previous_value": 0.3, "threshold": 0.0,
                         "fetched_at": "2026-12-07T06:41:31Z", "source": "msc-swob"}
            })
        );
    }

    #[test]
    fn missing_previous_value_is_null_and_ended_type() {
        let event = Event {
            transition: Transition::Ended,
            observed_at: at(9, 0, 0),
            cause: Cause::Threshold(Trigger {
                value: 0.6,
                previous_value: None,
                threshold: 0.5,
                fetched_at: at(9, 0, 31),
                source: Source::MscSwob,
            }),
            ..frost_started()
        };
        let json = event_json(&event);
        assert_eq!(json["type"], "frost.ended");
        assert!(json["data"]["previous_value"].is_null());
        // Top-level CloudEvents attributes are only [a-z0-9].
        let attrs = json.as_object().expect("object");
        assert!(attrs.keys().all(|k| {
            k.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        }));
    }

    #[test]
    fn event_of_disabled_rule_has_reason_and_no_measurement() {
        let event = Event {
            transition: Transition::Ended,
            observed_at: at(9, 0, 0),
            cause: Cause::RuleDisabled,
            ..frost_started()
        };
        let json = event_json(&event);
        assert_eq!(json["type"], "frost.ended");
        assert_eq!(json["time"], "2026-12-07T09:00:00Z");
        assert_eq!(
            json["data"],
            json!({"rule": "frost", "reason": "rule_disabled", "metric": "temperature",
                   "aggregate": null, "window_secs": null, "value": null,
                   "previous_value": null, "threshold": null, "fetched_at": null,
                   "source": null})
        );
    }

    #[test]
    fn window_rule_names_its_aggregate_in_both_payloads() {
        let event = Event {
            metric: Metric::Precipitation1h,
            window: Some(Window {
                aggregate: WindowAggregate::Sum,
                secs: 21600,
            }),
            ..frost_started()
        };
        for data in [&event_json(&event)["data"], &alert_json(&event, None)] {
            assert_eq!(data["metric"], "precipitation_1h");
            assert_eq!(data["aggregate"], "sum");
            assert_eq!(data["window_secs"], 21600);
        }
    }

    #[test]
    fn alert_payload_is_flat_json_with_transition_values() {
        let started = frost_started();
        let json = alert_json(&started, None);
        assert_eq!(
            json,
            json!({
                "station": "msc-2202578", "rule": "frost", "active": true,
                "since": "2026-12-07T06:41:00Z", "metric": "temperature", "aggregate": null,
                "window_secs": null, "value": -0.4, "threshold": 0.0, "stale": false, "stale_since": null,
                "event_id": started.id.to_string(), "schemaversion": "1"
            })
        );

        let ended = Event {
            transition: Transition::Ended,
            ..frost_started()
        };
        let json = alert_json(&ended, Some(at(8, 0, 0)));
        assert_eq!(json["active"], false);
        assert_eq!(json["stale"], true);
        assert_eq!(json["stale_since"], "2026-12-07T08:00:00Z");
    }

    #[test]
    fn sync_messages_survive_the_round_trip() {
        let run = Uuid::now_v7();
        for message in [
            SyncMessage::Mark { run, seq: 7 },
            SyncMessage::Probe { run },
        ] {
            assert_eq!(SyncMessage::decode(&message.encode()), Some(message));
        }
        // An empty message (retained cleared) or a foreign one is not a mark.
        assert_eq!(SyncMessage::decode(b""), None);
        assert_eq!(SyncMessage::decode(b"online"), None);
        let client = ClientId::new("weatherd").expect("valid client id");
        assert_eq!(sync_topic(&client), "status/weatherd/sync");
    }

    #[test]
    fn topics_follow_documented_layout() {
        let rule = RuleId::new("frost").expect("valid rule id");
        assert_eq!(
            state_topic(&station()).as_deref(),
            Some("weather/msc-2202578")
        );
        assert_eq!(
            event_topic(&station(), &rule).as_deref(),
            Some("events/msc-2202578/frost")
        );
        assert_eq!(
            alert_topic(&station(), &rule).as_deref(),
            Some("alerts/msc-2202578/frost")
        );
        assert!(is_event_topic("events/msc-2202578/frost"));
        assert!(!is_event_topic("alerts/msc-2202578/frost"));
        assert!(!is_event_topic("weather/msc-2202578/temperature"));
        let client = ClientId::new("weatherd").expect("valid client id");
        assert_eq!(status_topic(&client), "status/weatherd");
    }

    #[test]
    fn topics_of_a_user_rule_are_in_the_branch_of_its_owner() {
        let rule = RuleId::new("alice-gale").expect("valid rule id");
        let event = event_topic(&station(), &rule).expect("valid topic");
        assert_eq!(event, "users/alice/events/msc-2202578/alice-gale");
        let alert = alert_topic(&station(), &rule).expect("valid topic");
        assert_eq!(alert, "users/alice/alerts/msc-2202578/alice-gale");
        // A user's event must not be lost any more than a system one, even if the user is called
        // "events".
        assert!(is_event_topic(&event));
        assert!(!is_event_topic(&alert));
        assert!(!is_event_topic("users/events/alerts/msc-1/events-x"));
        assert!(is_event_topic("users/events/events/msc-1/events-x"));
    }

    #[test]
    fn station_that_breaks_topic_structure_gets_no_topic() {
        for bad in ["", "a/b", "a+", "a#"] {
            let id = StationId::from(bad.to_owned());
            assert_eq!(state_topic(&id), None, "{bad:?}");
            let rule = RuleId::new("frost").expect("valid rule id");
            assert_eq!(alert_topic(&id, &rule), None, "{bad:?}");
        }
    }

    #[test]
    fn client_id_is_a_safe_topic_level() {
        assert!(ClientId::new("weatherd").is_ok());
        assert!(ClientId::new("test-0193f5c2_A").is_ok());
        for bad in ["", "a/b", "a+b", "a#", "a b", "weatherd.1"] {
            assert!(ClientId::new(bad).is_err(), "{bad:?} must be rejected");
        }
    }
}
