//! Format of the module's responses. Separate from the domain types: internals can be changed
//! without breaking consumers. A change of these structs is a change of the public contract.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;
use ventus_core::{
    Cause, Direction, Event, Metric, RuleSpec, StationId, ThresholdSpec, Transition, Window,
    WindowAggregate, WindowSpec,
};
use ventus_storage::UserRule;

/// A user rule.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct RuleItem {
    /// Identifier: the name of the owner and the `slug`, for example `alice-gale`. It is also in
    /// the MQTT topics `users/alice/events/{station}/alice-gale`.
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    /// A disabled rule is not checked. An enabled one is checked while its owner has a valid key
    /// and for another 30 minutes after the last one has expired or been revoked.
    pub enabled: bool,
    /// What to check; `null`: the definition is broken, see `error`.
    pub definition: Option<RuleDefinition>,
    /// Why the rule is not checked although it is enabled: the definition cannot be parsed. The API
    /// does not let such a rule be saved, only an edit past it can do that. `null`: everything is
    /// fine.
    pub error: Option<String>,
    /// Stations from `definition.stations` from which the service has received no data yet: a typo
    /// or a station that is silent for now. The rule works nevertheless.
    pub unknown_stations: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl RuleItem {
    /// `unknown_stations`: the unknown stations; may contain stations of other rules too.
    pub(super) fn new(rule: UserRule, unknown_stations: &HashSet<StationId>) -> Self {
        let (spec, error) = match rule.definition {
            Ok(spec) => (Some(spec), None),
            Err(error) => (None, Some(error)),
        };
        let stations = spec.as_ref().and_then(RuleSpec::stations);
        let unknown_stations = stations
            .unwrap_or_default()
            .iter()
            .filter(|s| unknown_stations.contains(s))
            .map(StationId::to_string)
            .collect();
        Self {
            id: rule.id.to_string(),
            name: rule.name,
            description: rule.description,
            enabled: rule.enabled,
            definition: spec.map(RuleDefinition::from),
            error,
            unknown_stations,
            created_at: rule.created_at,
            updated_at: rule.updated_at,
        }
    }
}

/// Rules of the user by ascending `id`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct RuleList {
    pub data: Vec<RuleItem>,
}

/// A new rule.
#[derive(Debug, Clone, PartialEq, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateRule {
    /// Short name for the `id`: 1–40 characters `[a-z0-9_-]`. Not reused even if the rule is
    /// deleted: the history of two rules would be mixed under one `id`.
    #[schema(example = "gale", pattern = "^[a-z0-9_-]{1,40}$")]
    pub slug: String,
    /// Name for people, 1–100 characters.
    #[schema(example = "Storm in the port")]
    pub name: String,
    /// Up to 1000 characters.
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default = "enabled_by_default")]
    #[schema(default = true)]
    pub enabled: bool,
    pub definition: RuleDefinition,
}

fn enabled_by_default() -> bool {
    true
}

/// An edit of a rule: a field that is absent does not change.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateRule {
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = String, required = false)]
    pub name: Option<String>,
    /// `null`: remove the description.
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = Option<String>, required = false)]
    pub description: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = bool, required = false)]
    pub enabled: Option<bool>,
    /// Replaced as a whole. The kind, metric, aggregate and direction of a rule that has worked
    /// cannot be changed: that would be another rule. The threshold and the window length can.
    #[serde(default, deserialize_with = "present")]
    #[schema(value_type = RuleDefinition, required = false)]
    pub definition: Option<RuleDefinition>,
}

/// The field is in the request. Needed to tell `null` from absence: a `null` where it is not
/// expected is an error rather than "do not change".
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

/// What to check on every measurement. The kind of the rule is in the `kind` field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuleDefinition {
    Threshold(ThresholdDefinition),
    Window(WindowDefinition),
}

/// A threshold rule: starts when the value of the metric is strictly below (`below`) or above
/// (`above`) the threshold, ends when it has come back past the threshold by `hysteresis`. Units
/// are the SI units of the metric, as in `/v1/current`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ThresholdDefinition {
    /// The metric, as in `/v1/current`; `wind_direction` is not allowed (an angle is circular).
    #[schema(value_type = String, example = "wind_speed")]
    pub metric: Metric,
    pub direction: RuleDirection,
    #[schema(example = 20.0)]
    pub threshold: f32,
    /// How far the value must come back past the threshold for the rule to end: suppresses flapping
    /// around the threshold.
    #[serde(default)]
    #[schema(minimum = 0)]
    pub hysteresis: f32,
    /// For how many seconds the condition must hold for the rule to start or end. At stations that
    /// send data less often the transition is immediate.
    #[serde(default)]
    #[schema(maximum = 604_800)]
    pub debounce_secs: u32,
    /// For how many seconds after the end the rule does not start again.
    #[serde(default)]
    #[schema(maximum = 604_800)]
    pub cooldown_secs: u32,
    /// Only these stations; no field: all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Vec<String>>, example = json!(["msc-2202578"]))]
    pub stations: Option<Vec<StationId>>,
}

/// A window rule: a threshold rule where an aggregate over the last `window_secs` seconds is
/// compared with the threshold instead of a measurement. It is recomputed on every measurement of
/// the metric.
///
/// If over a tenth of the data is missing in the window (the station was silent), the rule starts
/// or ends only when the gap cannot change that: 25 mm over half of the window is already "more
/// than 20 mm", while an incomplete window does not show that the rain has ended. A single
/// measurement after a long silence does not count as a full hour.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WindowDefinition {
    /// The metric, as in `/v1/current`; `wind_direction` is not allowed (an angle is circular).
    #[schema(value_type = String, example = "precipitation_1h")]
    pub metric: Metric,
    pub aggregate: RuleAggregate,
    /// Window length: a whole number of hours, from 3600 to 86400 seconds.
    #[schema(minimum = 3600, maximum = 86_400, multiple_of = 3600, example = 21_600)]
    pub window_secs: u32,
    pub direction: RuleDirection,
    /// In the units of the aggregate, the SI units of the metric.
    #[schema(example = 20.0)]
    pub threshold: f32,
    /// How far the aggregate must come back past the threshold for the rule to end.
    #[serde(default)]
    #[schema(minimum = 0)]
    pub hysteresis: f32,
    /// For how many seconds the condition must hold for the rule to start or end. At stations that
    /// send data less often the transition is immediate.
    #[serde(default)]
    #[schema(maximum = 604_800)]
    pub debounce_secs: u32,
    /// For how many seconds after the end the rule does not start again.
    #[serde(default)]
    #[schema(maximum = 604_800)]
    pub cooldown_secs: u32,
    /// Only these stations; no field: all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Vec<String>>, example = json!(["msc-2202578"]))]
    pub stations: Option<Vec<StationId>>,
}

/// What to compute from the measurements of the window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RuleAggregate {
    /// The lowest value.
    Min,
    /// The highest value.
    Max,
    /// Mean of the measurements.
    Avg,
    /// How much fell during the window, mm. Only for `precipitation_1h`.
    Sum,
    /// How much the last value is above the lowest one in the window.
    Rise,
    /// How much the last value is below the highest one in the window.
    Drop,
}

impl From<WindowAggregate> for RuleAggregate {
    fn from(a: WindowAggregate) -> Self {
        match a {
            WindowAggregate::Min => Self::Min,
            WindowAggregate::Max => Self::Max,
            WindowAggregate::Avg => Self::Avg,
            WindowAggregate::Sum => Self::Sum,
            WindowAggregate::Rise => Self::Rise,
            WindowAggregate::Drop => Self::Drop,
        }
    }
}

impl From<RuleAggregate> for WindowAggregate {
    fn from(a: RuleAggregate) -> Self {
        match a {
            RuleAggregate::Min => Self::Min,
            RuleAggregate::Max => Self::Max,
            RuleAggregate::Avg => Self::Avg,
            RuleAggregate::Sum => Self::Sum,
            RuleAggregate::Rise => Self::Rise,
            RuleAggregate::Drop => Self::Drop,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RuleDirection {
    Below,
    Above,
}

impl From<Direction> for RuleDirection {
    fn from(d: Direction) -> Self {
        match d {
            Direction::Below => Self::Below,
            Direction::Above => Self::Above,
        }
    }
}

impl From<RuleDirection> for Direction {
    fn from(d: RuleDirection) -> Self {
        match d {
            RuleDirection::Below => Self::Below,
            RuleDirection::Above => Self::Above,
        }
    }
}

impl From<RuleSpec> for RuleDefinition {
    fn from(spec: RuleSpec) -> Self {
        match spec {
            RuleSpec::Window(WindowSpec {
                window,
                condition: t,
            }) => Self::Window(WindowDefinition {
                metric: t.metric,
                aggregate: window.aggregate.into(),
                window_secs: window.secs,
                direction: t.direction.into(),
                threshold: t.threshold,
                hysteresis: t.hysteresis,
                debounce_secs: t.debounce_secs,
                cooldown_secs: t.cooldown_secs,
                stations: t.stations,
            }),
            RuleSpec::Threshold(t) => Self::Threshold(ThresholdDefinition {
                metric: t.metric,
                direction: t.direction.into(),
                threshold: t.threshold,
                hysteresis: t.hysteresis,
                debounce_secs: t.debounce_secs,
                cooldown_secs: t.cooldown_secs,
                stations: t.stations,
            }),
        }
    }
}

/// The meaning (`RuleSpec::validate`) is not checked here.
impl From<RuleDefinition> for RuleSpec {
    fn from(definition: RuleDefinition) -> Self {
        match definition {
            RuleDefinition::Window(w) => Self::Window(WindowSpec {
                window: Window {
                    aggregate: w.aggregate.into(),
                    secs: w.window_secs,
                },
                condition: ThresholdSpec {
                    metric: w.metric,
                    direction: w.direction.into(),
                    threshold: w.threshold,
                    hysteresis: w.hysteresis,
                    debounce_secs: w.debounce_secs,
                    cooldown_secs: w.cooldown_secs,
                    stations: w.stations,
                },
            }),
            RuleDefinition::Threshold(t) => Self::Threshold(ThresholdSpec {
                metric: t.metric,
                direction: t.direction.into(),
                threshold: t.threshold,
                hysteresis: t.hysteresis,
                debounce_secs: t.debounce_secs,
                cooldown_secs: t.cooldown_secs,
                stations: t.stations,
            }),
        }
    }
}

/// Transition of a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EventTransition {
    /// The condition of the rule began to hold (for example, frost has started).
    Started,
    /// The condition no longer holds.
    Ended,
}

impl From<Transition> for EventTransition {
    fn from(t: Transition) -> Self {
        match t {
            Transition::Started => Self::Started,
            Transition::Ended => Self::Ended,
        }
    }
}

/// Why the transition happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EventReason {
    /// The measurement crossed the threshold.
    Threshold,
    /// The condition of the rule was changed, and the last measurement does not match it. Only for
    /// `ended`; it says nothing about the weather.
    RuleChanged,
    /// The rule is no longer checked at this station: it was disabled or deleted, the station was
    /// removed from its scope, or its owner has had no valid key for over half an hour. Only for
    /// `ended`; there is no measurement, its fields are `null`.
    RuleDisabled,
}

impl From<&Cause> for EventReason {
    fn from(c: &Cause) -> Self {
        match c {
            Cause::Threshold(_) => Self::Threshold,
            Cause::RuleChanged(_) => Self::RuleChanged,
            Cause::RuleDisabled => Self::RuleDisabled,
        }
    }
}

/// A rule event: a `started` or `ended` transition at a station. The same event as in the MQTT
/// topic `events/{station}/{rule}` (for your own rules, `users/{owner}/events/{station}/{rule}`),
/// with the same `id`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct EventItem {
    /// Identifier of the event (UUIDv7), the same as the `id` of the event in MQTT (CloudEvents).
    /// The order of ids is the order in which events were created.
    pub id: Uuid,
    /// Station, for example `msc-2202578`.
    pub station: String,
    /// Rule, for example `frost`.
    pub rule: String,
    pub transition: EventTransition,
    pub reason: EventReason,
    /// Time of the measurement that caused the transition (UTC); for `rule_disabled`, the closing
    /// time.
    pub observed_at: DateTime<Utc>,
    /// When the service received this measurement from the source (UTC); `null` for
    /// `rule_disabled`.
    pub fetched_at: Option<DateTime<Utc>>,
    /// Source of the measurement, for example `msc-swob`; `null` for `rule_disabled`.
    pub source: Option<String>,
    /// Metric of the rule, for example `temperature`. The units of `value`, `previous_value` and
    /// `threshold` are the SI units of this metric, as in `/v1/current`.
    pub metric: String,
    /// What the rule computes over the window; `null`: it compares every measurement with the
    /// threshold.
    pub aggregate: Option<RuleAggregate>,
    /// Window length at the moment of the transition; `null`: there is no window.
    pub window_secs: Option<u32>,
    /// The value on which the transition happened: a measurement or, for a window rule, the
    /// aggregate over the window that it closed. If the rule has a confirmation delay (debounce),
    /// this is the confirming measurement: the condition held earlier too. `null` for
    /// `rule_disabled`.
    pub value: Option<f32>,
    /// The previous measurement of this metric at the station (for a window rule, the previous
    /// aggregate); `null` if unknown: the first check after the station appeared, after a restart
    /// of the service or after a change of the rule's condition; for a new rule, if the last
    /// measurement is older than 25 h.
    pub previous_value: Option<f32>,
    /// The threshold that fired: for `started`, the threshold of the rule; for `ended`, the exit
    /// threshold (the threshold of the rule shifted by the hysteresis: 0.5 for a "below 0 °C" rule
    /// with a hysteresis of 0.5); for `rule_changed`, the threshold of the new condition. `null`
    /// for `rule_disabled`.
    pub threshold: Option<f32>,
}

impl From<Event> for EventItem {
    fn from(e: Event) -> Self {
        let trigger = e.cause.trigger();
        Self {
            id: e.id,
            station: e.station.to_string(),
            rule: e.rule.to_string(),
            transition: e.transition.into(),
            reason: EventReason::from(&e.cause),
            observed_at: e.observed_at,
            fetched_at: trigger.map(|t| t.fetched_at),
            source: trigger.map(|t| t.source.to_string()),
            metric: e.metric.name().to_owned(),
            aggregate: e.window.map(|w| w.aggregate.into()),
            window_secs: e.window.map(|w| w.secs),
            value: trigger.map(|t| t.value),
            previous_value: trigger.and_then(|t| t.previous_value),
            threshold: trigger.map(|t| t.threshold),
        }
    }
}

/// A page of events.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct EventList {
    /// Events by ascending `id` (in the order of creation).
    pub data: Vec<EventItem>,
    /// Cursor for the next request: pass it as `after`. `null` only if `after` was not given and no
    /// event matched the filter (`station`, `rule`, `from`, `to`). On an empty page the cursor
    /// equals the `after` that was passed, so the polling loop is simply `after = next_after`.
    pub next_after: Option<Uuid>,
    /// There are more events after this page: request the next one at once. `false`: caught up (at
    /// the moment of the request); new events will appear after `next_after`.
    pub has_more: bool,
    /// `true`: the requested beginning (`after`, `from`; without them, the first event of the page)
    /// is older than the retention period (90 days), and some of the events after it may have been
    /// deleted. The last transition of each rule at each station is never deleted. Check it on
    /// every page. The age is counted from the cursor and not from the previous request: for a rare
    /// rule the first event after 90 days of silence also comes with `true`, even if nothing was
    /// deleted.
    pub expired: bool,
}
