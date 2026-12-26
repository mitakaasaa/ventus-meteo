//! Reading the state at startup: the last transitions of the rules, the latest values of the
//! stations (hot state), rule windows and the latest measurements of (station, metric) pairs, in
//! one pass over the observations instead of three queries over the same day.
//!
//! The stations are divided into parts by id (in the database order). Each part, first its
//! transitions and then its observations, is read by its own queries over its own connection,
//! several parts at a time. Rows come in any order (this is the cheapest way for Postgres to read
//! them, see [`Storage::scan_observations`]) and are not accumulated: each one goes straight into
//! the windows and the latest measurements, so parsing runs in parallel too, on all cores.
//!
//! Only pairs with a rule state that have fewer than [`RECENT_MEASUREMENTS`] measurements in the
//! pass (the station has been silent for long) need anything deeper than the pass: a separate query
//! reads it.

use std::collections::HashMap;
use std::time::Instant;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use tokio::task::JoinSet;
use ventus_core::{
    Event, Measurement, Metric, Observation, RECENT_MEASUREMENTS, Source, StationId, StationInfo,
};
use ventus_processor::Windows;
use ventus_storage::{StationRange, Storage, StorageError, Wanted};

/// Parts per connection: stations are unequal (one-minute ones have 60 times more rows than hourly
/// ones), and a query that got the heavy ones must not hold up the others.
const RANGES_PER_CONNECTION: usize = 4;

/// What is needed since when.
#[derive(Debug, Clone, Copy)]
pub struct Bounds {
    /// Rule windows: earlier measurements will not get into any window that the engine checks.
    pub windows_from: DateTime<Utc>,
    /// The latest measurements of the pairs: how often a metric arrives and what its last value
    /// was.
    pub recent_from: DateTime<Utc>,
    /// The latest observation of a station for `/v1/current`.
    pub hot_from: DateTime<Utc>,
}

impl Bounds {
    /// Start of the pass: the earliest of the three.
    fn start(&self) -> DateTime<Utc> {
        self.windows_from.min(self.recent_from).min(self.hot_from)
    }
}

/// What was read at startup.
#[derive(Debug, Default)]
pub struct Restored {
    /// The last transition of each rule at each station, by station and rule (in the database
    /// order).
    pub transitions: Vec<Event>,
    /// Stations whose latest observation is not older than `hot_from`, in the database order.
    pub stations: Vec<StationInfo>,
    /// Those observations, in the same order.
    pub latest: Vec<Observation>,
    pub windows: Windows,
    /// The latest measurements of each metric at each station: for a (station, metric) pair at most
    /// [`RECENT_MEASUREMENTS`], oldest first; pairs go one after another.
    pub recent: Vec<Measurement>,
}

/// Reads the state with `connections` queries at a time (no more than the connections of
/// `storage`). For pairs with a rule state the latest measurements are searched for deeper than
/// `recent_from`, down to the transition itself.
pub async fn restore(storage: &Storage, bounds: Bounds, connections: usize) -> Result<Restored> {
    let started = Instant::now();
    let stations = storage.station_infos().await?;
    let station_count = stations.len();
    let connections = connections.max(1);
    let ranges = ranges(split(stations, connections * RANGES_PER_CONNECTION));
    let range_count = ranges.len();

    // At most `connections` parts at a time: the next one starts when one of those running ends.
    let mut pending = ranges.into_iter().enumerate();
    let mut running = JoinSet::new();
    let mut parts: Vec<Option<Part>> = (0..range_count).map(|_| None).collect();
    loop {
        while running.len() < connections {
            let Some((index, (range, stations))) = pending.next() else {
                break;
            };
            let storage = storage.clone();
            running.spawn(async move {
                let part = read_range(&storage, bounds, range, stations).await;
                (index, part)
            });
        }
        let Some(done) = running.join_next().await else {
            break;
        };
        let (index, part) = done.context("startup read task failed")?;
        parts[index] = Some(part?);
    }

    let mut restored = Restored::default();
    let mut rows = 0;
    let mut deep_pairs = 0;
    restored
        .recent
        .reserve(parts.iter().flatten().map(|p| p.recent.len()).sum());
    // In the order of parts: transitions and the latest measurements are in the database order of
    // stations, as before.
    for part in parts.into_iter().flatten() {
        restored.transitions.extend(part.transitions);
        rows += part.rows;
        deep_pairs += part.deep_pairs;
        restored.windows.merge(part.windows);
        restored.recent.extend(part.recent);
        restored.stations.extend(part.stations);
        restored.latest.extend(part.latest);
    }
    tracing::info!(
        stations = station_count,
        rule_states = restored.transitions.len(),
        rows,
        current = restored.latest.len(),
        recent_measurements = restored.recent.len(),
        deep_pairs,
        ranges = range_count,
        connections,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "state restored from database"
    );
    Ok(restored)
}

/// Divides the stations into `ranges` consecutive parts of almost equal size.
fn split(mut stations: Vec<StationInfo>, ranges: usize) -> Vec<Vec<StationInfo>> {
    let ranges = ranges.clamp(1, stations.len().max(1));
    let mut parts = Vec::with_capacity(ranges);
    // From the end: `split_off` cuts off the tail without moving the rest.
    for i in (0..ranges).rev() {
        let at = stations.len() * i / (i + 1);
        parts.push(stations.split_off(at));
    }
    parts.reverse();
    parts.retain(|p| !p.is_empty());
    parts
}

/// Boundaries of the parts: from the first station of a part to the first station of the next one,
/// without a boundary at the edges, so that the parts cover all ids: there are events at stations
/// that are not in the `station` table too. If there are no stations, one part without boundaries.
fn ranges(parts: Vec<Vec<StationInfo>>) -> Vec<(StationRange, Vec<StationInfo>)> {
    if parts.is_empty() {
        return vec![(StationRange::default(), Vec::new())];
    }
    let starts: Vec<Option<StationId>> = parts
        .iter()
        .map(|p| p.first().map(|s| s.id.clone()))
        .collect();
    parts
        .into_iter()
        .enumerate()
        .map(|(i, stations)| {
            let range = StationRange {
                from: if i == 0 { None } else { starts[i].clone() },
                until: starts.get(i + 1).cloned().flatten(),
            };
            (range, stations)
        })
        .collect()
}

/// For each station, the earliest start of a rule state for each metric.
type StateStarts = HashMap<StationId, Vec<(Metric, DateTime<Utc>)>>;

/// If the rule is disabled at the station (`rule_disabled`), there is no state and nothing to
/// search for.
fn state_starts(transitions: &[Event]) -> StateStarts {
    let mut starts = StateStarts::new();
    for event in transitions.iter().filter(|e| e.cause.trigger().is_some()) {
        let pairs = starts.entry(event.station.clone()).or_default();
        match pairs.iter_mut().find(|(m, _)| *m == event.metric) {
            Some((_, at)) => *at = (*at).min(event.observed_at),
            None => pairs.push((event.metric, event.observed_at)),
        }
    }
    starts
}

/// What was read for one part of the stations.
#[derive(Debug, Default)]
struct Part {
    transitions: Vec<Event>,
    /// Stations that have a latest observation, and the observations themselves.
    stations: Vec<StationInfo>,
    latest: Vec<Observation>,
    windows: Windows,
    recent: Vec<Measurement>,
    rows: u64,
    deep_pairs: usize,
}

async fn read_range(
    storage: &Storage,
    bounds: Bounds,
    range: StationRange,
    stations: Vec<StationInfo>,
) -> Result<Part, StorageError> {
    let started = Instant::now();
    let transitions = storage.last_transitions_in(&range).await?;
    let states = state_starts(&transitions);
    let transitions_ms = started.elapsed().as_millis() as u64;
    let mut scan = Scan::new(bounds, &states);
    let rows = storage
        .scan_observations(&range, bounds.start(), |obs| scan.push(obs))
        .await?;
    let scan_ms = started.elapsed().as_millis() as u64 - transitions_ms;

    let wanted = scan.wanted(&stations);
    let mut deeper: HashMap<StationId, Vec<Measurement>> = HashMap::new();
    if !wanted.is_empty() {
        for m in storage.measurements_between(&wanted).await? {
            deeper.entry(m.station.clone()).or_default().push(m);
        }
    }
    let mut part = scan.into_part(stations, deeper);
    part.transitions = transitions;
    part.rows = rows;
    part.deep_pairs = wanted.len();
    tracing::debug!(
        from = range.from.as_ref().map(tracing::field::display),
        rule_states = part.transitions.len(),
        rows,
        deep_pairs = part.deep_pairs,
        transitions_ms,
        scan_ms,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "stations read"
    );
    Ok(part)
}

/// Time of a row for comparisons: there are millions of rows, and comparing `DateTime` takes three
/// comparisons instead of one. Time in the database is accurate to a microsecond, so the key is
/// exact.
fn key(t: DateTime<Utc>) -> i64 {
    t.timestamp_micros()
}

/// Key of a boundary that may have nanoseconds (`Utc::now()`): a row is not earlier than the
/// boundary only if its key is not less than this one.
fn bound_key(t: DateTime<Utc>) -> i64 {
    key(t) + i64::from(!t.timestamp_subsec_nanos().is_multiple_of(1000))
}

/// Value of a (station, metric) pair without the station and the metric.
#[derive(Debug, Clone, Copy)]
struct Value {
    /// [`key`] of `observed_at`.
    key: i64,
    observed_at: DateTime<Utc>,
    fetched_at: DateTime<Utc>,
    source: Source,
    value: f32,
}

/// The latest [`RECENT_MEASUREMENTS`] values. They come in any order, but usually by ascending
/// time: this is how rows lie in the table.
#[derive(Debug, Clone, Copy, Default)]
struct Last {
    /// A ring: from `next` around it, first the empty slots, then the values, oldest first.
    items: [Option<Value>; RECENT_MEASUREMENTS],
    /// Where the next one goes: in place of the oldest.
    next: usize,
}

impl Last {
    fn push(&mut self, value: Value) {
        const N: usize = RECENT_MEASUREMENTS;
        let next = self.next;
        // Slot of the value number `i`, counted from the oldest.
        let slot = |i: usize| (next + i) % N;
        if self.items[slot(N - 1)].is_none_or(|newest| newest.key < value.key) {
            self.items[next] = Some(value);
            self.next = slot(1);
            return;
        }
        // A late one. If it is not newer than the oldest of a full set, it is not needed: a whole
        // chunk comes this way if Postgres read it after a newer one.
        if self.items[slot(0)].is_some_and(|oldest| value.key <= oldest.key) {
            return;
        }
        // Into its place by time (before equal ones): the ones before it move one slot back, over
        // the oldest or an empty slot. The newest one is not older than `value`, so the loop ends.
        let mut place = 0;
        while self.items[slot(place + 1)].is_none_or(|v| v.key < value.key) {
            self.items[slot(place)] = self.items[slot(place + 1)];
            place += 1;
        }
        self.items[slot(place)] = Some(value);
    }

    fn len(&self) -> usize {
        self.items.iter().flatten().count()
    }

    /// Oldest first.
    fn iter(&self) -> impl Iterator<Item = Value> + '_ {
        (0..RECENT_MEASUREMENTS).filter_map(|i| self.items[(self.next + i) % RECENT_MEASUREMENTS])
    }
}

/// What the pass has learned about a station.
#[derive(Debug)]
struct Seen {
    /// Since when ([`bound_key`]) to take the latest measurements for each metric.
    from: [i64; Metric::COUNT],
    last: [Last; Metric::COUNT],
    latest: Option<Observation>,
}

impl Seen {
    /// `key` is the [`key`] of `obs.observed_at`, `hot_from` is the [`bound_key`] of the boundary.
    fn record(&mut self, obs: Observation, key: i64, hot_from: i64) {
        for metric in Metric::ALL {
            if let Some(value) = metric.get(&obs.metrics)
                && key >= self.from[metric.index()]
            {
                self.last[metric.index()].push(Value {
                    key,
                    observed_at: obs.observed_at,
                    fetched_at: obs.fetched_at,
                    source: obs.source,
                    value,
                });
            }
        }
        if key >= hot_from
            && self
                .latest
                .as_ref()
                .is_none_or(|l| l.observed_at < obs.observed_at)
        {
            self.latest = Some(obs);
        }
    }
}

/// Parses the rows of one part as they come, in any order.
struct Scan<'a> {
    bounds: Bounds,
    /// [`bound_key`] of `windows_from`, `recent_from`, `hot_from`.
    windows_from: i64,
    recent_from: i64,
    hot_from: i64,
    states: &'a StateStarts,
    windows: Windows,
    seen: HashMap<StationId, Box<Seen>>,
}

impl<'a> Scan<'a> {
    fn new(bounds: Bounds, states: &'a StateStarts) -> Self {
        Self {
            bounds,
            windows_from: bound_key(bounds.windows_from),
            recent_from: bound_key(bounds.recent_from),
            hot_from: bound_key(bounds.hot_from),
            states,
            windows: Windows::default(),
            seen: HashMap::new(),
        }
    }

    fn push(&mut self, obs: Observation) {
        let key = key(obs.observed_at);
        if key >= self.windows_from {
            self.windows
                .insert(&obs.station, obs.observed_at, &obs.metrics);
        }
        // A single lookup if the station has been met before, which is almost always.
        if let Some(seen) = self.seen.get_mut(&obs.station) {
            seen.record(obs, key, self.hot_from);
            return;
        }
        let mut from = [self.recent_from; Metric::COUNT];
        for (metric, since) in self.states.get(&obs.station).into_iter().flatten() {
            let at = &mut from[metric.index()];
            *at = (*at).min(bound_key(*since));
        }
        let mut seen = Box::new(Seen {
            from,
            last: Default::default(),
            latest: None,
        });
        let station = obs.station.clone();
        seen.record(obs, key, self.hot_from);
        self.seen.insert(station, seen);
    }

    /// Pairs with a rule state for which the pass is not enough: the transition is before its
    /// start, and the pass has fewer measurements than needed.
    fn wanted(&self, stations: &[StationInfo]) -> Vec<Wanted> {
        let start = self.bounds.start();
        let mut wanted = Vec::new();
        for station in stations {
            let Some(states) = self.states.get(&station.id) else {
                continue;
            };
            let seen = self.seen.get(&station.id);
            for &(metric, since) in states.iter().filter(|(_, since)| *since < start) {
                let found = seen.map_or(0, |s| s.last[metric.index()].len());
                if found < RECENT_MEASUREMENTS {
                    wanted.push(Wanted {
                        station: station.id.clone(),
                        metric,
                        from: since,
                        before: start,
                        limit: (RECENT_MEASUREMENTS - found) as i64,
                    });
                }
            }
        }
        wanted
    }

    /// Result of a part: stations in the order of `stations`, metrics by name (as the previous
    /// query returned them), and for a pair first what was read from before the pass, then what was
    /// found in it.
    fn into_part(
        mut self,
        stations: Vec<StationInfo>,
        mut deeper: HashMap<StationId, Vec<Measurement>>,
    ) -> Part {
        let mut by_name = Metric::ALL;
        by_name.sort_by_key(|m| m.name());
        let mut part = Part {
            windows: std::mem::take(&mut self.windows),
            ..Part::default()
        };
        for station in stations {
            let seen = self.seen.remove(&station.id);
            let older = deeper.remove(&station.id).unwrap_or_default();
            for metric in by_name {
                // By time: this is how the query returns them.
                part.recent
                    .extend(older.iter().filter(|m| m.metric == metric).cloned());
                let Some(seen) = seen.as_ref() else {
                    continue;
                };
                part.recent
                    .extend(seen.last[metric.index()].iter().map(|v| Measurement {
                        station: station.id.clone(),
                        metric,
                        observed_at: v.observed_at,
                        fetched_at: v.fetched_at,
                        source: v.source,
                        value: v.value,
                    }));
            }
            if let Some(latest) = seen.and_then(|s| s.latest) {
                part.latest.push(latest);
                part.stations.push(station);
            }
        }
        part
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;
    use ventus_core::StationAliases;

    use super::*;

    fn info(id: &str) -> StationInfo {
        StationInfo {
            id: StationId::from(id.to_owned()),
            source: Source::Synthetic,
            name: id.into(),
            lat: 0.0,
            lon: 0.0,
            elevation: None,
            aliases: StationAliases::default(),
        }
    }

    #[test]
    fn split_keeps_order_and_sizes_close() {
        let stations: Vec<_> = (0..10).map(|i| info(&format!("s{i}"))).collect();
        let parts = split(stations, 4);
        let sizes: Vec<_> = parts.iter().map(Vec::len).collect();
        assert_eq!(sizes.len(), 4);
        let (min, max) = (sizes.iter().min(), sizes.iter().max());
        assert!(
            max.zip(min).is_some_and(|(max, min)| max - min <= 1),
            "{sizes:?}"
        );
        let ids: Vec<_> = parts.iter().flatten().map(|s| s.id.as_str()).collect();
        let expected: Vec<_> = (0..10).map(|i| format!("s{i}")).collect();
        assert_eq!(ids, expected);
    }

    #[test]
    fn split_into_more_parts_than_stations() {
        let parts = split(vec![info("a"), info("b")], 8);
        assert_eq!(parts.len(), 2);
        assert!(split(Vec::new(), 8).is_empty());
    }

    fn value(t0: DateTime<Utc>, minute: i64) -> Value {
        let observed_at = t0 + TimeDelta::minutes(minute);
        Value {
            key: key(observed_at),
            observed_at,
            fetched_at: t0,
            source: Source::Synthetic,
            value: minute as f32,
        }
    }

    #[test]
    fn last_keeps_the_newest_whatever_the_order() {
        let t0 = DateTime::<Utc>::UNIX_EPOCH;
        let mut last = Last::default();
        for minute in [5, 1, 9, 3, 12, 7, 2, 11, 4, 10, 0, 8, 6] {
            last.push(value(t0, minute));
        }
        let values: Vec<_> = last.iter().map(|v| v.value).collect();
        assert_eq!(values, [5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0]);

        let mut short = Last::default();
        for minute in [4, 2, 3] {
            short.push(value(t0, minute));
        }
        let values: Vec<_> = short.iter().map(|v| v.value).collect();
        assert_eq!(values, [2.0, 3.0, 4.0]);
        short.push(value(t0, 5));
        assert_eq!(short.iter().last().map(|v| v.value), Some(5.0));
    }

    #[test]
    fn bound_with_nanoseconds_does_not_take_the_microsecond_before_it() {
        let row = DateTime::<Utc>::UNIX_EPOCH + TimeDelta::microseconds(1_000_005);
        let exact = row;
        let inside = row + TimeDelta::nanoseconds(300);
        assert!(key(row) >= bound_key(exact), "a row at the bound is taken");
        assert!(
            key(row) < bound_key(inside),
            "a row before the bound is not"
        );
        assert!(key(row + TimeDelta::microseconds(1)) >= bound_key(inside));
    }

    #[test]
    fn last_keeps_the_newest_in_order() {
        let t0 = DateTime::<Utc>::UNIX_EPOCH;
        let mut last = Last::default();
        for i in 0..11 {
            last.push(value(t0, i));
        }
        let values: Vec<_> = last.iter().map(|v| v.value).collect();
        assert_eq!(values, [3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]);
        assert_eq!(last.len(), RECENT_MEASUREMENTS);
    }
}
