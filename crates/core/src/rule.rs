//! Rules: what to check on every measurement and when to consider the state changed.
//!
//! The definition of a rule is stored in the database as JSON (table `rule`, column `definition`),
//! but the schema is here: the JSON is parsed into [`RuleSpec`] and checked by
//! [`RuleSpec::validate`]. A typo in a field or an impossible threshold is an error on load, not a
//! rule that silently does nothing. How a rule is executed (state, debounce, cooldown) is in
//! `processor`.

use chrono::TimeDelta;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::event::RuleId;
use crate::metric::Metric;
use crate::station::StationId;
use crate::window::{Window, WindowAggregate};

/// Upper limit for debounce and cooldown: waiting for more than a day is almost certainly a mistake
/// in units (seconds against minutes), and a week certainly is.
pub const MAX_DURATION_SECS: u32 = 7 * 24 * 3600;

/// A rule with its identifier: `id` is a column of the table, `spec` is the parsed `definition`.
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    pub id: RuleId,
    pub spec: RuleSpec,
}

/// Enabled rules: what the engine must check. A rule that is not here is disabled or deleted.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuleSet {
    /// Rules in effect.
    pub rules: Vec<Rule>,
    /// Enabled rules whose definition cannot be parsed. This is not "disabled": they cannot be
    /// checked, but their state must not be touched either, a typo must not close an ongoing frost.
    pub broken: Vec<BrokenRule>,
}

/// An enabled rule with a broken definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokenRule {
    pub id: RuleId,
    /// What is wrong, for the log.
    pub error: String,
}

/// Definition of a rule: the contents of `definition`. The kind is in the `kind` field; a new kind
/// of rule (for example, a composite one) is a new variant, and the table does not change.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuleSpec {
    /// Every measurement is compared with the threshold.
    Threshold(ThresholdSpec),
    /// An aggregate over a window is compared with the threshold.
    Window(WindowSpec),
}

impl RuleSpec {
    /// The threshold and everything that different kinds of rules have in common.
    pub fn condition(&self) -> &ThresholdSpec {
        match self {
            Self::Threshold(t) => t,
            Self::Window(w) => &w.condition,
        }
    }

    pub fn window(&self) -> Option<Window> {
        match self {
            Self::Threshold(_) => None,
            Self::Window(w) => Some(w.window),
        }
    }

    /// The metric whose measurements trigger a check of the rule.
    pub fn metric(&self) -> Metric {
        self.condition().metric
    }

    /// Stations the rule applies to; `None`: all of them.
    pub fn stations(&self) -> Option<&[StationId]> {
        self.condition().stations.as_deref()
    }

    pub fn validate(&self) -> Result<(), InvalidRule> {
        let metric = self.metric();
        let range = match self.window() {
            None => metric.valid_range(),
            Some(window) => {
                window.validate(metric)?;
                window.valid_range(metric)
            }
        };
        self.condition().validate(range)
    }
}

/// A window rule is a threshold rule where an aggregate over a window is compared with the
/// threshold instead of a measurement. Hysteresis, debounce and cooldown are the same. In JSON it
/// is one flat object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "WindowFields", into = "WindowFields")]
pub struct WindowSpec {
    pub window: Window,
    /// Threshold and hysteresis are in the units of the aggregate (SI units of the metric).
    pub condition: ThresholdSpec,
}

/// Fields of [`WindowSpec`] in JSON. A separate struct because `serde(flatten)` is incompatible
/// with `deny_unknown_fields`, and without the latter a typo in a field would go unnoticed.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowFields {
    metric: Metric,
    aggregate: WindowAggregate,
    window_secs: u32,
    direction: Direction,
    threshold: f32,
    #[serde(default)]
    hysteresis: f32,
    #[serde(default)]
    debounce_secs: u32,
    #[serde(default)]
    cooldown_secs: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stations: Option<Vec<StationId>>,
}

impl From<WindowFields> for WindowSpec {
    fn from(f: WindowFields) -> Self {
        Self {
            window: Window {
                aggregate: f.aggregate,
                secs: f.window_secs,
            },
            condition: ThresholdSpec {
                metric: f.metric,
                direction: f.direction,
                threshold: f.threshold,
                hysteresis: f.hysteresis,
                debounce_secs: f.debounce_secs,
                cooldown_secs: f.cooldown_secs,
                stations: f.stations,
            },
        }
    }
}

impl From<WindowSpec> for WindowFields {
    fn from(WindowSpec { window, condition }: WindowSpec) -> Self {
        Self {
            metric: condition.metric,
            aggregate: window.aggregate,
            window_secs: window.secs,
            direction: condition.direction,
            threshold: condition.threshold,
            hysteresis: condition.hysteresis,
            debounce_secs: condition.debounce_secs,
            cooldown_secs: condition.cooldown_secs,
            stations: condition.stations,
        }
    }
}

/// On which side of the threshold the condition of the rule holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Below the threshold: frost, fog (visibility).
    Below,
    /// Above the threshold: strong wind.
    Above,
}

/// A threshold rule. All values are in the SI units of the metric.
///
/// Taking `below` as an example (threshold T, hysteresis H; `above` is the mirror image):
/// - inactive → `started` when `value < T` (strictly);
/// - active → `ended` when `value ≥ T + H`;
/// - between T and T + H the state does not change (the hysteresis band suppresses flapping around
///   the threshold).
///
/// A transition happens only if its condition has held for at least `debounce_secs` (by
/// `observed_at`), and a new `started` comes no earlier than `cooldown_secs` after `ended`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThresholdSpec {
    pub metric: Metric,
    pub direction: Direction,
    pub threshold: f32,
    #[serde(default)]
    pub hysteresis: f32,
    #[serde(default)]
    pub debounce_secs: u32,
    #[serde(default)]
    pub cooldown_secs: u32,
    /// Only these stations; no field: all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stations: Option<Vec<StationId>>,
}

impl ThresholdSpec {
    /// The threshold at which the rule ends: shifted from `threshold` by the hysteresis towards
    /// "normal".
    ///
    /// Rounded to 0.001: in `f32` 0.1 + 0.6 is slightly more than 0.7, and a value exactly at the
    /// threshold would not end the rule. For a threshold given more precisely, rounding never
    /// crosses it: otherwise the same value would both start and end the rule.
    pub fn exit_threshold(&self) -> f32 {
        let (threshold, hysteresis) = (f64::from(self.threshold), f64::from(self.hysteresis));
        let rounded = |exit: f64| ((exit * 1000.0).round() / 1000.0) as f32;
        match self.direction {
            Direction::Below => rounded(threshold + hysteresis).max(self.threshold),
            Direction::Above => rounded(threshold - hysteresis).min(self.threshold),
        }
    }

    /// The value starts the rule (if it is inactive).
    pub fn enters(&self, value: f32) -> bool {
        match self.direction {
            Direction::Below => value < self.threshold,
            Direction::Above => value > self.threshold,
        }
    }

    /// The value ends the rule (if it is active).
    pub fn exits(&self, value: f32) -> bool {
        match self.direction {
            Direction::Below => value >= self.exit_threshold(),
            Direction::Above => value <= self.exit_threshold(),
        }
    }

    /// Whether the rules decide in the same way if a value matches. Debounce, cooldown and stations
    /// are not part of the condition: editing them does not make a rule that has started wrong.
    pub fn same_condition(&self, other: &Self) -> bool {
        (self.metric, self.direction, self.threshold, self.hysteresis)
            == (
                other.metric,
                other.direction,
                other.threshold,
                other.hysteresis,
            )
    }

    pub fn debounce(&self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.debounce_secs))
    }

    pub fn cooldown(&self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.cooldown_secs))
    }

    /// `range`: which values are compared with the threshold.
    fn validate(&self, range: (f32, f32)) -> Result<(), InvalidRule> {
        // An angle is circular: 359° and 1° are neighbours, while a threshold splits the scale as
        // if they were at opposite ends.
        if self.metric == Metric::WindDirection {
            return Err(InvalidRule::CircularMetric);
        }
        if !self.threshold.is_finite() {
            return Err(InvalidRule::Threshold);
        }
        if !self.hysteresis.is_finite() || self.hysteresis < 0.0 {
            return Err(InvalidRule::Hysteresis);
        }
        self.validate_exit(range)?;
        self.validate_durations()?;
        self.validate_stations()
    }

    /// With an exit threshold outside the physical range a rule that has started would never end,
    /// and `alerts/...` would be stuck at `active: true`. An unreachable entry is not forbidden:
    /// this is a way to "mute" a rule without disabling it.
    fn validate_exit(&self, (min, max): (f32, f32)) -> Result<(), InvalidRule> {
        let exit = self.exit_threshold();
        let reachable = match self.direction {
            Direction::Below => exit <= max,
            Direction::Above => exit >= min,
        };
        if !exit.is_finite() || !reachable {
            return Err(InvalidRule::UnreachableExit);
        }
        Ok(())
    }

    fn validate_durations(&self) -> Result<(), InvalidRule> {
        for (field, secs) in [
            ("debounce_secs", self.debounce_secs),
            ("cooldown_secs", self.cooldown_secs),
        ] {
            if secs > MAX_DURATION_SECS {
                return Err(InvalidRule::Duration {
                    field,
                    max: MAX_DURATION_SECS,
                });
            }
        }
        Ok(())
    }

    fn validate_stations(&self) -> Result<(), InvalidRule> {
        let Some(stations) = &self.stations else {
            return Ok(());
        };
        if stations.is_empty() {
            return Err(InvalidRule::EmptyStations);
        }
        for station in stations {
            let id = station.as_str();
            // The station goes into the topics `events/{station}/{rule}`, where it is one topic
            // level.
            if id.is_empty() || id.contains(['/', '+', '#', '\0']) {
                return Err(InvalidRule::Station(id.to_owned()));
            }
        }
        Ok(())
    }
}

/// The definition was parsed but makes no sense.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InvalidRule {
    #[error("threshold must be a finite number")]
    Threshold,
    #[error("hysteresis must be a finite number >= 0")]
    Hysteresis,
    #[error(
        "threshold shifted by hysteresis is outside the metric's physical range: \
         the rule could never end"
    )]
    UnreachableExit,
    #[error("window_secs must be a whole number of hours (3600, 7200, ...), at most {max}")]
    Window { max: u32 },
    #[error("aggregate `sum` applies only to precipitation_1h")]
    SumOfLevels,
    #[error("wind_direction is circular (359° is next to 1°): threshold rules do not apply")]
    CircularMetric,
    #[error("{field} must be at most {max} seconds")]
    Duration { field: &'static str, max: u32 },
    #[error("stations must not be empty: omit the field to apply the rule to all stations")]
    EmptyStations,
    #[error("station {0:?} is not a valid station id")]
    Station(String),
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn parse(v: Value) -> Result<RuleSpec, serde_json::Error> {
        serde_json::from_value(v)
    }

    fn frost() -> Value {
        json!({"kind": "threshold", "metric": "temperature", "direction": "below",
               "threshold": 0.0, "hysteresis": 0.5, "debounce_secs": 300, "cooldown_secs": 1800})
    }

    /// A threshold rule for all stations without debounce and cooldown.
    fn threshold_spec(
        metric: Metric,
        direction: Direction,
        threshold: f32,
        hysteresis: f32,
    ) -> ThresholdSpec {
        ThresholdSpec {
            metric,
            direction,
            threshold,
            hysteresis,
            debounce_secs: 0,
            cooldown_secs: 0,
            stations: None,
        }
    }

    #[test]
    fn threshold_rule_parses_from_documented_json() {
        let spec = parse(frost()).expect("valid json");
        assert_eq!(
            spec,
            RuleSpec::Threshold(ThresholdSpec {
                metric: Metric::Temperature,
                direction: Direction::Below,
                threshold: 0.0,
                hysteresis: 0.5,
                debounce_secs: 300,
                cooldown_secs: 1800,
                stations: None,
            })
        );
        assert_eq!(spec.validate(), Ok(()));
        // Back to the same JSON (without the `stations` field if it is for all stations).
        assert_eq!(serde_json::to_value(&spec).expect("serializable"), frost());
    }

    #[test]
    fn only_threshold_and_hysteresis_change_the_condition() {
        let base = parse(frost()).expect("valid json");
        for (field, value, same) in [
            ("threshold", json!(-1.0), false),
            ("hysteresis", json!(1.0), false),
            ("debounce_secs", json!(60), true),
            ("cooldown_secs", json!(0), true),
            ("stations", json!(["msc-a"]), true),
        ] {
            let mut changed = frost();
            changed[field] = value;
            let changed = parse(changed).expect("valid json");
            let equal = base.condition().same_condition(changed.condition());
            assert_eq!(equal, same, "{field}");
        }
    }

    #[test]
    fn optional_fields_default_to_zero_and_all_stations() {
        let spec = parse(json!({"kind": "threshold", "metric": "wind_speed",
                                "direction": "above", "threshold": 15.0}))
        .expect("valid json");
        let t = spec.condition();
        assert_eq!(
            (t.hysteresis, t.debounce_secs, t.cooldown_secs),
            (0.0, 0, 0)
        );
        assert!(t.stations.is_none());
    }

    #[test]
    fn unknown_kind_field_or_metric_is_an_error() {
        for bad in [
            json!({"kind": "median", "metric": "temperature", "direction": "below", "threshold": 0.0}),
            json!({"metric": "temperature", "direction": "below", "threshold": 0.0}),
            json!({"kind": "threshold", "metric": "temperature", "direction": "below", "treshold": 0.0}),
            json!({"kind": "threshold", "metric": "temperature", "direction": "below",
                   "threshold": 0.0, "extra": 1}),
            json!({"kind": "threshold", "metric": "temp", "direction": "below", "threshold": 0.0}),
            json!({"kind": "threshold", "metric": "temperature", "direction": "down", "threshold": 0.0}),
            json!({"kind": "threshold", "metric": "temperature", "direction": "below",
                   "threshold": 0.0, "debounce_secs": -1}),
        ] {
            assert!(parse(bad.clone()).is_err(), "{bad} must be rejected");
        }
    }

    #[test]
    fn validate_rejects_meaningless_values() {
        let spec = |patch: fn(&mut ThresholdSpec)| {
            let Ok(RuleSpec::Threshold(mut t)) = parse(frost()) else {
                panic!("frost parses");
            };
            patch(&mut t);
            RuleSpec::Threshold(t).validate()
        };
        assert_eq!(
            spec(|t| t.threshold = f32::NAN),
            Err(InvalidRule::Threshold)
        );
        assert_eq!(
            spec(|t| t.threshold = f32::INFINITY),
            Err(InvalidRule::Threshold)
        );
        assert_eq!(spec(|t| t.hysteresis = -0.1), Err(InvalidRule::Hysteresis));
        assert_eq!(
            spec(|t| {
                t.threshold = f32::MAX;
                t.hysteresis = f32::MAX;
            }),
            Err(InvalidRule::UnreachableExit)
        );
        // Frost that ends only at +70 °C (the maximum for temperature is 65 °C).
        assert_eq!(
            spec(|t| t.hysteresis = 70.0),
            Err(InvalidRule::UnreachableExit)
        );
        // Exactly at the edge of the range is reachable.
        assert_eq!(spec(|t| t.hysteresis = 65.0), Ok(()));
        // An unreachable entry is allowed: the rule is "muted" but will not get stuck.
        assert_eq!(spec(|t| t.threshold = -100.0), Ok(()));
        assert_eq!(
            spec(|t| t.metric = Metric::WindDirection),
            Err(InvalidRule::CircularMetric)
        );
        assert!(matches!(
            spec(|t| t.cooldown_secs = MAX_DURATION_SECS + 1),
            Err(InvalidRule::Duration {
                field: "cooldown_secs",
                ..
            })
        ));
        assert_eq!(spec(|t| t.debounce_secs = MAX_DURATION_SECS), Ok(()));
        assert_eq!(
            spec(|t| t.stations = Some(Vec::new())),
            Err(InvalidRule::EmptyStations)
        );
        assert_eq!(
            spec(|t| t.stations = Some(vec![StationId::from("msc/evil".to_owned())])),
            Err(InvalidRule::Station("msc/evil".to_owned()))
        );
    }

    #[test]
    fn below_enters_strictly_and_exits_at_threshold_plus_hysteresis() {
        let Ok(RuleSpec::Threshold(t)) = parse(frost()) else {
            panic!("frost parses");
        };
        assert!(!t.enters(0.0), "exactly at the threshold is not below it");
        assert!(t.enters(-0.1));
        assert_eq!(t.exit_threshold(), 0.5);
        assert!(!t.exits(0.4), "inside the hysteresis band");
        assert!(t.exits(0.5));
    }

    #[test]
    fn above_exit_below_metric_minimum_is_rejected() {
        let validate_wind = |hysteresis| {
            let wind = threshold_spec(Metric::WindSpeed, Direction::Above, 15.0, hysteresis);
            RuleSpec::Threshold(wind).validate()
        };
        // Wind is never below 0 m/s: such a rule would not end.
        assert_eq!(validate_wind(16.0), Err(InvalidRule::UnreachableExit));
        assert_eq!(validate_wind(15.0), Ok(()));
    }

    #[test]
    fn above_is_mirrored() {
        let t = threshold_spec(Metric::WindSpeed, Direction::Above, 15.0, 2.0);
        assert!(!t.enters(15.0));
        assert!(t.enters(15.1));
        assert_eq!(t.exit_threshold(), 13.0);
        assert!(!t.exits(13.1));
        assert!(t.exits(13.0));
    }

    #[test]
    fn value_exactly_at_the_exit_threshold_ends_the_rule() {
        let spec = |direction, threshold, hysteresis| {
            threshold_spec(Metric::Temperature, direction, threshold, hysteresis)
        };
        // Tenths, as in measurements: in f32 0.1 + 0.6 is more than 0.7.
        let tenths = |n: i32| n as f32 / 10.0;
        for t in -200..400 {
            for h in 0..60 {
                let below = spec(Direction::Below, tenths(t), tenths(h));
                assert!(below.exits(tenths(t + h)), "{t} + {h}");
                let above = spec(Direction::Above, tenths(t), tenths(h));
                assert!(above.exits(tenths(t - h)), "{t} - {h}");
            }
        }
        // A threshold finer than the rounding: the same value must not both start and end a rule.
        for (direction, threshold, value) in [
            (Direction::Below, 0.0004, 0.0002),
            (Direction::Above, 0.0006, 0.0008),
        ] {
            let fine = spec(direction, threshold, 0.0);
            assert!(fine.enters(value));
            assert!(!fine.exits(value));
        }
    }

    /// More than 20 mm in 6 hours.
    fn heavy_rain() -> Value {
        json!({"kind": "window", "metric": "precipitation_1h", "aggregate": "sum",
               "window_secs": 21600, "direction": "above", "threshold": 20.0, "hysteresis": 5.0,
               "debounce_secs": 0, "cooldown_secs": 1800})
    }

    /// What is wrong with a rule that has these fields different.
    fn window_error(changes: Value) -> Option<InvalidRule> {
        let mut rule = heavy_rain();
        for (field, value) in changes.as_object().expect("object") {
            rule[field] = value.clone();
        }
        parse(rule).expect("valid json").validate().err()
    }

    #[test]
    fn window_rule_is_a_flat_object() {
        let spec = parse(heavy_rain()).expect("valid json");
        let window = Window {
            aggregate: WindowAggregate::Sum,
            secs: 21600,
        };
        assert_eq!(spec.window(), Some(window));
        assert_eq!(spec.metric(), Metric::Precipitation1h);
        assert_eq!(spec.condition().exit_threshold(), 15.0);
        assert_eq!(spec.validate(), Ok(()));
        assert_eq!(
            serde_json::to_value(&spec).expect("serializable"),
            heavy_rain()
        );

        // A typo or a missing required field is an error, as in a threshold rule.
        let mut typo = heavy_rain();
        typo["histeresis"] = json!(1.0);
        assert!(parse(typo).is_err());
        for field in ["aggregate", "window_secs", "threshold"] {
            let mut missing = heavy_rain();
            missing.as_object_mut().expect("object").remove(field);
            assert!(parse(missing).is_err(), "{field}");
        }
        let mut threshold = frost();
        threshold["window_secs"] = json!(3600);
        assert!(parse(threshold).is_err(), "only window rules have a window");
    }

    #[test]
    fn window_is_whole_hours_up_to_a_day() {
        for hours in [1, 24] {
            assert_eq!(window_error(json!({"window_secs": hours * 3600})), None);
        }
        for secs in [0, 600, 5400, 25 * 3600] {
            let error = window_error(json!({"window_secs": secs}));
            assert_eq!(error, Some(InvalidRule::Window { max: 86_400 }), "{secs}");
        }
    }

    #[test]
    fn sum_is_only_for_precipitation() {
        let sum_of_wind = json!({"metric": "wind_speed"});
        assert_eq!(window_error(sum_of_wind), Some(InvalidRule::SumOfLevels));
        let circular = json!({"metric": "wind_direction", "aggregate": "avg"});
        assert_eq!(window_error(circular), Some(InvalidRule::CircularMetric));
    }

    #[test]
    fn exit_must_be_reachable_by_the_aggregate() {
        // A 6-hour sum may be larger than an hourly one (400 mm) but not negative.
        let drizzle = |threshold, hysteresis| {
            window_error(json!({"direction": "below", "threshold": threshold,
                                "hysteresis": hysteresis}))
        };
        assert_eq!(drizzle(2400.0, 0.0), None);
        assert_eq!(drizzle(2400.0, 1.0), Some(InvalidRule::UnreachableExit));
        let never_ends = json!({"threshold": 2.0, "hysteresis": 3.0});
        assert_eq!(window_error(never_ends), Some(InvalidRule::UnreachableExit));
        // Pressure cannot drop "by −1", although the value itself is outside the range of the
        // metric.
        let pressure_drop = |hysteresis| {
            window_error(json!({"metric": "pressure_msl", "aggregate": "drop",
                                "threshold": 3.0, "hysteresis": hysteresis}))
        };
        assert_eq!(pressure_drop(3.0), None);
        assert_eq!(pressure_drop(4.0), Some(InvalidRule::UnreachableExit));
    }
}
