//! What the polls have already returned. A poll takes an overlapping window, so the same
//! measurement comes several times, and from sources without report ids also in parts.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use ventus_core::{Metrics, Observation, StationId};

#[derive(Debug, Default)]
pub(crate) struct Emitted(HashMap<(StationId, DateTime<Utc>), Metrics>);

impl Emitted {
    /// Whether the observation has a new or corrected value. Remembers it.
    pub fn is_news(&mut self, obs: &Observation) -> bool {
        let known = self
            .0
            .entry((obs.station.clone(), obs.observed_at))
            .or_default();
        let before = *known;
        known.merge_from(&obs.metrics);
        *known != before
    }

    /// Forgets measurements older than `cutoff`: the polling window will not return them any more.
    pub fn prune(&mut self, cutoff: DateTime<Utc>) {
        self.0.retain(|(_, at), _| *at >= cutoff);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;
    use ventus_core::Source;

    use super::*;

    #[test]
    fn repeats_are_not_news_but_new_and_corrected_values_are() {
        let at = DateTime::<Utc>::UNIX_EPOCH;
        let obs = |temperature, dew_point| Observation {
            station: StationId::new("shmu", "11816"),
            source: Source::Shmu,
            observed_at: at,
            fetched_at: at,
            metrics: Metrics {
                temperature,
                dew_point,
                ..Metrics::default()
            },
        };
        let mut emitted = Emitted::default();
        assert!(emitted.is_news(&obs(Some(1.0), None)));
        assert!(!emitted.is_news(&obs(Some(1.0), None)));
        assert!(
            emitted.is_news(&obs(None, Some(0.5))),
            "the rest came later"
        );
        assert!(!emitted.is_news(&obs(Some(1.0), Some(0.5))));
        assert!(emitted.is_news(&obs(Some(1.2), Some(0.5))), "corrected");
        assert!(!emitted.is_news(&obs(None, None)), "nothing in it");

        emitted.prune(at + TimeDelta::minutes(1));
        assert_eq!(emitted.len(), 0);
    }
}
