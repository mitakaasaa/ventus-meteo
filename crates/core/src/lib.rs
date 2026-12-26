//! Domain types: stations, observations, metrics, units, rules and their events.
//!
//! No I/O and no async: only types, their invariants and pure functions. All values inside the
//! system are in SI (°C, m/s, hPa, mm, m), time is UTC.

pub mod attribution;
pub mod cadence;
pub mod derive;
pub mod event;
pub mod health;
pub mod metric;
pub mod observation;
pub mod rule;
pub mod station;
pub mod units;
pub mod user;
pub mod window;

pub use attribution::Attribution;
pub use cadence::{Cadence, RECENT_MEASUREMENTS};
pub use event::{
    Cause, Event, InvalidRuleId, InvalidSlug, RuleId, Transition, Trigger, UnknownTransition,
};
pub use health::{
    DELAY_BOUNDS_MIN, DELAY_BUCKETS, DelayCounts, Delays, FaultKind, HourlyHealth, Outage,
    OutageEnd, OutageScope, SensorFault, StationStatus,
};
pub use metric::Metric;
pub use observation::{
    Batch, Measurement, Metrics, Observation, Origin, Source, SourceSet, UnknownSource, WriterState,
};
pub use rule::{
    BrokenRule, Direction, InvalidRule, Rule, RuleSet, RuleSpec, ThresholdSpec, WindowSpec,
};
pub use station::{StationAliases, StationId, StationInfo};
pub use user::{InvalidUserName, UserName};
pub use window::{Window, WindowAggregate};
