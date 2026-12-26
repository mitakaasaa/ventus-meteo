//! Window of a rule: over what period and how exactly the measurements of a metric are reduced to a
//! single number that the rule compares with the threshold. How it is computed is in `processor`.

use serde::{Deserialize, Serialize};

use crate::metric::Metric;
use crate::rule::InvalidRule;

/// The longest window.
pub const MAX_WINDOW_SECS: u32 = 24 * HOUR_SECS;
/// A window is a whole number of hours: half of the stations report once an hour, and precipitation
/// comes as an hourly sum, so there is nothing finer to divide.
const HOUR_SECS: u32 = 3600;

/// The window that ends with the measurement being checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub aggregate: WindowAggregate,
    pub secs: u32,
}

/// How the measurements of a window are reduced to one number. Only what can be computed from the
/// minimum, maximum, sum and count: such windows can later be joined with aggregates from the
/// database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowAggregate {
    Min,
    Max,
    Avg,
    /// How much fell during the window. Precipitation only.
    Sum,
    /// How much the last value is above the lowest one in the window.
    Rise,
    /// How much the last value is below the highest one in the window.
    Drop,
}

impl WindowAggregate {
    pub const ALL: [Self; 6] = [
        Self::Min,
        Self::Max,
        Self::Avg,
        Self::Sum,
        Self::Rise,
        Self::Drop,
    ];

    /// Name in the rule definition, in events and in the database.
    pub fn name(self) -> &'static str {
        match self {
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
            Self::Sum => "sum",
            Self::Rise => "rise",
            Self::Drop => "drop",
        }
    }

    /// The reverse of [`WindowAggregate::name`].
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|a| a.name() == name)
    }
}

impl Window {
    /// Which values the aggregate can take at all.
    pub(crate) fn valid_range(self, metric: Metric) -> (f32, f32) {
        let (min, max) = metric.valid_range();
        match self.aggregate {
            WindowAggregate::Min | WindowAggregate::Max | WindowAggregate::Avg => (min, max),
            WindowAggregate::Sum => (0.0, max * (self.secs / HOUR_SECS) as f32),
            WindowAggregate::Rise | WindowAggregate::Drop => (0.0, max - min),
        }
    }

    pub(crate) fn validate(self, metric: Metric) -> Result<(), InvalidRule> {
        if self.secs == 0 || self.secs > MAX_WINDOW_SECS || !self.secs.is_multiple_of(HOUR_SECS) {
            return Err(InvalidRule::Window {
                max: MAX_WINDOW_SECS,
            });
        }
        // Adding up temperatures makes no sense, and precipitation already comes as an hourly sum.
        if self.aggregate == WindowAggregate::Sum && metric != Metric::Precipitation1h {
            return Err(InvalidRule::SumOfLevels);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_is_the_same_everywhere() {
        for aggregate in WindowAggregate::ALL {
            let json = serde_json::to_value(aggregate).expect("serializable");
            assert_eq!(json, aggregate.name());
            assert_eq!(
                WindowAggregate::from_name(aggregate.name()),
                Some(aggregate)
            );
        }
        assert_eq!(WindowAggregate::from_name("median"), None);
    }
}
