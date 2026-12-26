//! Hourly precipitation from ten-minute values: some stations give no hourly sum.

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

use chrono::{DateTime, TimeDelta, Utc};

const TEN_MINUTES: TimeDelta = TimeDelta::minutes(10);
/// Hourly precipitation at the moment `t` is six ten-minute values, the first of which ends 50
/// minutes before it.
pub(crate) const RAIN_LOOKBACK: TimeDelta = TimeDelta::minutes(50);

/// 10-minute precipitation by station and end time of the period.
#[derive(Debug)]
pub struct TenMinuteRain<K>(HashMap<K, BTreeMap<DateTime<Utc>, f32>>);

impl<K> Default for TenMinuteRain<K> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<K: Hash + Eq> TenMinuteRain<K> {
    pub(crate) fn insert<Q>(&mut self, station: &Q, at: DateTime<Utc>, mm: f32)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
    {
        if !self.0.contains_key(station) {
            self.0.insert(station.to_owned(), BTreeMap::new());
        }
        if let Some(values) = self.0.get_mut(station) {
            values.insert(at, mm);
        }
    }

    /// The sum for the hour that ends at `at`; `None`: at least one of the six values is missing.
    pub(crate) fn hour<Q>(&self, station: &Q, at: DateTime<Utc>) -> Option<f32>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let values = self.0.get(station)?;
        let sum = (0..6)
            .map(|i| values.get(&(at - TEN_MINUTES * i)))
            .sum::<Option<f32>>()?;
        Some((sum * 100.0).round() / 100.0)
    }

    pub fn prune(&mut self, cutoff: DateTime<Utc>) {
        self.0.retain(|_, values| {
            values.retain(|at, _| *at >= cutoff);
            !values.is_empty()
        });
    }
}
