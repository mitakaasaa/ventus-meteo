//! Rule events: a transition of a rule's state at a station (edge-triggered).
//!
//! Only the domain type is here. The wire format (CloudEvents) is in the `events` crate.

use std::fmt;

use chrono::{DateTime, Utc};
use thiserror::Error;
use uuid::Uuid;

use crate::metric::Metric;
use crate::observation::Source;
use crate::station::StationId;
use crate::user::UserName;
use crate::window::Window;

/// Maximum length of a rule identifier.
const RULE_ID_MAX_LEN: usize = 64;
/// Maximum length of the part of the id chosen by the user.
const SLUG_MAX_LEN: usize = 40;
/// Separates the owner's name from the rest in the id of a user rule.
const OWNER_SEPARATOR: char = '-';

/// Rule identifier, for example `frost`.
///
/// It goes into the MQTT topic `events/{station}/{rule}` and into the CloudEvents `type`
/// (`frost.started`), hence only `[a-z0-9_-]`, 1–64 characters: no `/`, `+`, `#` (topic structure)
/// and no `.` (the separator in `type`).
///
/// The owner is visible from the id itself: system rules have no hyphen (`strong_wind`), in a user
/// rule the part before the first hyphen is the user's name (`alice-gale`). So rules of different
/// owners do not collide, and a new system rule does not take someone else's id. In the `rule`
/// table a `CHECK` guarantees this.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RuleId(String);

impl RuleId {
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidRuleId> {
        let id = id.into();
        let valid = !id.is_empty()
            && id.len() <= RULE_ID_MAX_LEN
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'));
        if valid {
            Ok(Self(id))
        } else {
            Err(InvalidRuleId(id))
        }
    }

    /// Id of a user rule: `{owner}-{slug}`.
    pub fn for_user(owner: &UserName, slug: &str) -> Result<Self, InvalidSlug> {
        let invalid = || InvalidSlug(slug.to_owned());
        if slug.is_empty() || slug.len() > SLUG_MAX_LEN {
            return Err(invalid());
        }
        Self::new(format!("{owner}{OWNER_SEPARATOR}{slug}")).map_err(|_| invalid())
    }

    /// Name of the owner; `None`: a system rule.
    pub fn owner(&self) -> Option<&str> {
        self.0.split_once(OWNER_SEPARATOR).map(|(owner, _)| owner)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RuleId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid rule id {0:?}: expected 1-64 characters from [a-z0-9_-]")]
pub struct InvalidRuleId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid slug {0:?}: expected 1-40 characters from [a-z0-9_-]")]
pub struct InvalidSlug(pub String);

/// Transition of a rule's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Transition {
    /// The condition of the rule began to hold (for example, frost has started).
    Started,
    /// The condition no longer holds.
    Ended,
}

impl Transition {
    /// Suffix of the CloudEvents `type`: `{rule}.started` / `{rule}.ended`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Ended => "ended",
        }
    }
}

impl std::str::FromStr for Transition {
    type Err = UnknownTransition;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "started" => Ok(Self::Started),
            "ended" => Ok(Self::Ended),
            other => Err(UnknownTransition(other.to_owned())),
        }
    }
}

/// The string is neither `started` nor `ended` (for example, when read from the database).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unknown transition {0:?}: expected `started` or `ended`")]
pub struct UnknownTransition(pub String);

/// The measurement that decided the transition and the threshold it was compared with. Values are
/// in SI, as in the API.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Trigger {
    /// What was compared with the threshold: the value of the measurement or, for a window rule,
    /// the aggregate over the window that this measurement closes.
    pub value: f32,
    /// The same at the previous check; `None` if unknown: the first check of the pair after the
    /// station appeared or after a restart; for a new rule (or a station added to its scope), if
    /// the last measurement is older than 25 h or the rule has a window; after a change of the
    /// window length and after a closing with [`Cause::RuleChanged`] at the moment of the edit (a
    /// postponed closing keeps it).
    pub previous_value: Option<f32>,
    /// The threshold that fired: for `started`, the threshold of the rule; for `ended`, the exit
    /// threshold (shifted by the hysteresis); with [`Cause::RuleChanged`], the threshold of the new
    /// condition.
    pub threshold: f32,
    /// When the measurement was received from the provider.
    pub fetched_at: DateTime<Utc>,
    /// Provider of the measurement: when a station has several sources, it matters whose value
    /// caused the transition.
    pub source: Source,
}

/// Why the transition happened.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Cause {
    /// The measurement crossed the threshold.
    Threshold(Trigger),
    /// The condition of the rule was changed, and the last measurement does not match the new one.
    /// Only for `ended`.
    RuleChanged(Trigger),
    /// The rule is no longer checked at the station: it was disabled or deleted, or the station was
    /// removed from its scope. Such a transition has no measurement. Only for `ended`.
    RuleDisabled,
}

impl Cause {
    /// Name of the cause on the wire and in the database: the `reason` field.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Threshold(_) => "threshold",
            Self::RuleChanged(_) => "rule_changed",
            Self::RuleDisabled => "rule_disabled",
        }
    }

    /// The reverse of [`Cause::reason`]. `None`: the cause is unknown or the measurement it needs
    /// is missing.
    pub fn from_parts(reason: &str, trigger: Option<Trigger>) -> Option<Self> {
        match (reason, trigger) {
            ("threshold", Some(t)) => Some(Self::Threshold(t)),
            ("rule_changed", Some(t)) => Some(Self::RuleChanged(t)),
            ("rule_disabled", _) => Some(Self::RuleDisabled),
            _ => None,
        }
    }

    pub fn trigger(&self) -> Option<&Trigger> {
        match self {
            Self::Threshold(t) | Self::RuleChanged(t) => Some(t),
            Self::RuleDisabled => None,
        }
    }
}

/// A rule event: a `started` or `ended` transition at a station.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Identifier (UUIDv7). Assigned once, when the event is created, and never changed: it is the
    /// same in MQTT (CloudEvents `id`), in the database and in `/v1/events`. Consumers deduplicate
    /// by it, and the order of ids is the order in which events were created.
    pub id: Uuid,
    pub rule: RuleId,
    pub station: StationId,
    pub transition: Transition,
    /// Time of the measurement that caused the transition (UTC); for [`Cause::RuleDisabled`], the
    /// closing time.
    pub observed_at: DateTime<Utc>,
    pub metric: Metric,
    /// Window of the rule at the moment of the transition; `None`: a rule on a single measurement.
    pub window: Option<Window>,
    pub cause: Cause,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rule_id_accepts_lowercase_digits_dash_underscore() {
        assert!(RuleId::new("frost").is_ok());
        assert!(RuleId::new("wind_gust-25").is_ok());
        assert!(RuleId::new("a".repeat(RULE_ID_MAX_LEN)).is_ok());
    }

    #[test]
    fn rule_id_rejects_topic_and_type_breaking_characters() {
        for bad in [
            "",
            "Frost",
            "frost/x",
            "frost+",
            "frost#",
            "frost.started",
            "моро",
            " frost",
        ] {
            assert!(RuleId::new(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(RuleId::new("a".repeat(RULE_ID_MAX_LEN + 1)).is_err());
    }

    #[test]
    fn owner_is_unambiguous_in_rule_id() {
        let alice = UserName::new("alice").expect("valid name");
        for slug in ["gale", "deep-frost", "-", "2"] {
            let id = RuleId::for_user(&alice, slug).expect("valid slug");
            assert_eq!(id.as_str(), format!("alice-{slug}"));
            assert_eq!(id.owner(), Some("alice"), "{slug:?}");
        }
        let longest = UserName::new("a".repeat(16)).expect("valid name");
        assert!(RuleId::for_user(&longest, &"s".repeat(40)).is_ok());
        for bad in ["", "Gale", "a/b", "a.b", "a+", &"s".repeat(41)] {
            assert!(RuleId::for_user(&alice, bad).is_err(), "{bad:?}");
        }
        // System rules: no owner.
        for system in ["frost", "strong_wind"] {
            assert_eq!(RuleId::new(system).expect("valid").owner(), None);
        }
    }

    #[test]
    fn cause_round_trips_and_needs_its_measurement() {
        let trigger = Trigger {
            value: -0.4,
            previous_value: None,
            threshold: 0.0,
            fetched_at: DateTime::UNIX_EPOCH,
            source: Source::MscSwob,
        };
        for cause in [
            Cause::Threshold(trigger),
            Cause::RuleChanged(trigger),
            Cause::RuleDisabled,
        ] {
            let back = Cause::from_parts(cause.reason(), cause.trigger().copied());
            assert_eq!(back, Some(cause));
        }
        assert_eq!(Cause::from_parts("threshold", None), None);
        assert_eq!(Cause::from_parts("rule_changed", None), None);
        assert_eq!(Cause::from_parts("storm", Some(trigger)), None);
    }

    #[test]
    fn transition_round_trips_through_str() {
        for t in [Transition::Started, Transition::Ended] {
            assert_eq!(t.as_str().parse::<Transition>(), Ok(t));
        }
        assert!("Started".parse::<Transition>().is_err());
    }
}
