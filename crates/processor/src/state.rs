//! Hot state: the latest observation of every station. A plain struct without async: all the update
//! logic is tested without channels or a runtime.

use std::collections::{BTreeSet, HashMap};
use std::ops::Bound;

use chrono::{DateTime, Utc};
use ventus_core::{Batch, Metrics, Observation, Origin, Source, SourceSet, StationId, StationInfo};

/// A station and its latest observation.
#[derive(Debug, Clone, PartialEq)]
pub struct Current {
    pub station: StationInfo,
    pub observation: Observation,
}

#[derive(Debug)]
struct Entry {
    station: StationInfo,
    latest: Option<Latest>,
}

/// The latest observation without the station id (it is already the key in `entries`). `Copy`, no
/// `String` inside: an update on the hot path copies ~70 bytes and does not allocate.
#[derive(Debug, Clone, Copy)]
struct Latest {
    source: Source,
    observed_at: DateTime<Utc>,
    fetched_at: DateTime<Utc>,
    metrics: Metrics,
}

impl Latest {
    fn of(obs: &Observation) -> Self {
        Self {
            source: obs.source,
            observed_at: obs.observed_at,
            fetched_at: obs.fetched_at,
            metrics: obs.metrics,
        }
    }
}

impl Entry {
    /// For an API response: allocations are fine here (a request, not the data stream).
    fn current(&self) -> Option<Current> {
        let latest = self.latest?;
        Some(Current {
            station: self.station.clone(),
            observation: Observation {
                station: self.station.id.clone(),
                source: latest.source,
                observed_at: latest.observed_at,
                fetched_at: latest.fetched_at,
                metrics: latest.metrics,
            },
        })
    }
}

/// What `apply` did with a batch, for logs and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ApplyStats {
    /// The observation is newer than the current one and replaced it.
    pub replaced: usize,
    /// The same observation time (another report or a correction): the values were merged.
    pub merged: usize,
    /// Older than the current one: ignored.
    pub stale: usize,
    /// An observation of a station without metadata: ignored.
    pub unknown_station: usize,
}

/// A page of current observations ([`HotState::page`]).
#[derive(Debug, Clone, PartialEq)]
pub struct CurrentPage {
    /// By ascending station id.
    pub data: Vec<Current>,
    /// There are more stations with observations after the last one on the page.
    pub has_more: bool,
}

#[derive(Debug, Default)]
pub struct HotState {
    entries: HashMap<StationId, Entry>,
    /// The same ids in order, for pages. Separate from `entries`: looking up a station for every
    /// measurement is cheaper in a `HashMap` than in an ordered tree of strings, while only a new
    /// station is written here. Stations are never removed, so the two sets are equal.
    order: BTreeSet<StationId>,
    last_applied_at: Option<DateTime<Utc>>,
    /// Whose missed data is still being caught up: known from the last batch of the source.
    catching_up: SourceSet,
    /// Whose data is expected ([`HotState::expect`]).
    expected: SourceSet,
}

impl HotState {
    /// Applies a batch from the collector. The batch is taken by reference and goes on to storage
    /// as a whole. Allocations happen only for a new station or changed metadata; updating the
    /// latest observation needs none.
    pub fn apply(&mut self, batch: &Batch, now: DateTime<Utc>) -> ApplyStats {
        let stats = self.merge(&batch.stations, &batch.observations);
        self.last_applied_at = Some(now);
        match batch.origin {
            Origin::Live => self.catching_up.remove(batch.source),
            Origin::CatchUp | Origin::Preview => self.catching_up.insert(batch.source),
            Origin::History => {}
        }
        stats
    }

    /// The source is connected: it is visible in the summary even if it has sent nothing yet.
    pub fn expect(&mut self, source: Source) {
        self.expected.insert(source);
    }

    /// Latest values from the database at startup: like [`HotState::apply`], but this is not a
    /// batch from the collector, so the time of the last batch and the catching-up flag in
    /// `/healthz` do not change.
    pub fn restore(
        &mut self,
        stations: &[StationInfo],
        observations: &[Observation],
    ) -> ApplyStats {
        self.merge(stations, observations)
    }

    fn merge(&mut self, stations: &[StationInfo], observations: &[Observation]) -> ApplyStats {
        for station in stations {
            match self.entries.get_mut(&station.id) {
                Some(entry) => {
                    if entry.station != *station {
                        entry.station = station.clone();
                    }
                }
                None => {
                    self.order.insert(station.id.clone());
                    self.entries.insert(
                        station.id.clone(),
                        Entry {
                            station: station.clone(),
                            latest: None,
                        },
                    );
                }
            }
        }

        // Pages (`page`) follow `order`: a station that is not in it would be missing from them.
        debug_assert_eq!(self.order.len(), self.entries.len());

        let mut stats = ApplyStats::default();
        for obs in observations {
            let Some(entry) = self.entries.get_mut(&obs.station) else {
                stats.unknown_station += 1;
                continue;
            };
            match &mut entry.latest {
                None => {
                    entry.latest = Some(Latest::of(obs));
                    stats.replaced += 1;
                }
                Some(cur) if obs.observed_at > cur.observed_at => {
                    *cur = Latest::of(obs);
                    stats.replaced += 1;
                }
                Some(cur) if obs.observed_at == cur.observed_at => {
                    // A one-minute and an hourly report for the same time, or a correction: new
                    // values complement or override the old ones.
                    cur.metrics.merge_from(&obs.metrics);
                    cur.fetched_at = cur.fetched_at.max(obs.fetched_at);
                    stats.merged += 1;
                }
                Some(_) => stats.stale += 1,
            }
        }
        stats
    }

    /// Current state of a station if it already has an observation.
    pub fn current(&self, id: &StationId) -> Option<Current> {
        self.entries.get(id)?.current()
    }

    /// Up to `limit` stations with observations by ascending id, starting with the one after
    /// `after` (`None`: from the first). `after` does not have to be a known station: it is a
    /// cursor. The cost is `limit` steps over the index, not a sort of the whole network.
    pub fn page(&self, after: Option<&StationId>, limit: usize) -> CurrentPage {
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut observed = self
            .order
            .range::<StationId, _>((start, Bound::Unbounded))
            .filter_map(|id| self.entries.get(id)?.current());
        let data: Vec<Current> = observed.by_ref().take(limit).collect();
        let has_more = observed.next().is_some();
        CurrentPage { data, has_more }
    }

    pub fn summary(&self) -> Summary {
        let mut sources = Source::ALL.map(|source| SourceSummary {
            source,
            stations: 0,
            newest_observed_at: None,
            catching_up: self.catching_up.contains(source),
        });
        for latest in self.entries.values().filter_map(|e| e.latest) {
            if let Some(summary) = sources.iter_mut().find(|s| s.source == latest.source) {
                summary.stations += 1;
                summary.newest_observed_at =
                    summary.newest_observed_at.max(Some(latest.observed_at));
            }
        }
        Summary {
            stations: sources.iter().map(|s| s.stations).sum(),
            last_applied_at: self.last_applied_at,
            newest_observed_at: sources.iter().filter_map(|s| s.newest_observed_at).max(),
            catching_up: !self.catching_up.is_empty(),
            sources: sources
                .into_iter()
                .filter(|s| s.stations > 0 || self.expected.contains(s.source))
                .collect(),
        }
    }
}

/// Summary for `/healthz`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    /// Number of stations with observations.
    pub stations: usize,
    /// When the processor last received a batch from the collector.
    pub last_applied_at: Option<DateTime<Utc>>,
    /// The latest observation time among all stations.
    pub newest_observed_at: Option<DateTime<Utc>>,
    /// Missed data is still being caught up (for at least one source): rules and history lag behind
    /// the current values.
    pub catching_up: bool,
    /// The same by source: otherwise a silent one would not be visible behind the others.
    pub sources: Vec<SourceSummary>,
}

/// State of the data of one source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSummary {
    pub source: Source,
    /// Number of stations with observations.
    pub stations: usize,
    pub newest_observed_at: Option<DateTime<Utc>>,
    pub catching_up: bool,
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use ventus_core::StationAliases;

    use super::*;

    fn at(min: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 6, 18, min, 0)
            .single()
            .expect("valid time")
    }

    fn station(id: &str) -> StationInfo {
        StationInfo {
            id: StationId::new("msc", id),
            source: Source::MscSwob,
            name: id.to_owned(),
            lat: 45.0,
            lon: -75.0,
            elevation: None,
            aliases: StationAliases::default(),
        }
    }

    fn obs(id: &str, min: u32, metrics: Metrics) -> Observation {
        Observation {
            station: StationId::new("msc", id),
            source: Source::MscSwob,
            observed_at: at(min),
            fetched_at: at(min),
            metrics,
        }
    }

    fn temp(t: f32) -> Metrics {
        Metrics {
            temperature: Some(t),
            ..Metrics::default()
        }
    }

    fn batch(stations: &[&str], observations: Vec<Observation>) -> Batch {
        Batch {
            stations: stations.iter().map(|s| station(s)).collect(),
            observations,
            ..Batch::new(Source::MscSwob)
        }
    }

    fn temperature_of(s: &HotState, id: &str) -> Option<f32> {
        s.current(&StationId::new("msc", id))
            .and_then(|c| c.observation.metrics.temperature)
    }

    #[test]
    fn newer_observation_replaces_older() {
        let mut s = HotState::default();
        s.apply(&batch(&["a"], vec![obs("a", 1, temp(1.0))]), at(1));
        let stats = s.apply(&batch(&[], vec![obs("a", 2, temp(2.0))]), at(2));
        assert_eq!(stats.replaced, 1);
        assert_eq!(temperature_of(&s, "a"), Some(2.0));
    }

    #[test]
    fn older_observation_does_not_overwrite_newer() {
        let mut s = HotState::default();
        s.apply(&batch(&["a"], vec![obs("a", 5, temp(5.0))]), at(5));
        // A late record for 18:03 came after the record for 18:05.
        let stats = s.apply(&batch(&[], vec![obs("a", 3, temp(3.0))]), at(6));
        assert_eq!(stats.stale, 1);
        assert_eq!(temperature_of(&s, "a"), Some(5.0));
    }

    #[test]
    fn order_inside_one_batch_does_not_matter() {
        let mut s = HotState::default();
        s.apply(
            &batch(
                &["a"],
                vec![
                    obs("a", 4, temp(4.0)),
                    obs("a", 2, temp(2.0)),
                    obs("a", 3, temp(3.0)),
                ],
            ),
            at(5),
        );
        assert_eq!(temperature_of(&s, "a"), Some(4.0));
    }

    #[test]
    fn same_time_merges_metrics() {
        let mut s = HotState::default();
        let minute = obs("a", 0, temp(1.0));
        let mut hourly = obs(
            "a",
            0,
            Metrics {
                pressure_msl: Some(1013.0),
                ..Metrics::default()
            },
        );
        hourly.fetched_at = at(1);
        s.apply(&batch(&["a"], vec![minute, hourly]), at(1));

        let cur = s
            .current(&StationId::new("msc", "a"))
            .expect("station present");
        assert_eq!(cur.observation.metrics.temperature, Some(1.0));
        assert_eq!(cur.observation.metrics.pressure_msl, Some(1013.0));
        assert_eq!(cur.observation.fetched_at, at(1));
    }

    #[test]
    fn observation_without_station_metadata_is_ignored() {
        let mut s = HotState::default();
        let stats = s.apply(&batch(&[], vec![obs("ghost", 1, temp(1.0))]), at(1));
        assert_eq!(stats.unknown_station, 1);
        assert!(s.page(None, 10).data.is_empty());
    }

    #[test]
    fn station_metadata_is_updated() {
        let mut s = HotState::default();
        s.apply(&batch(&["a"], vec![obs("a", 1, temp(1.0))]), at(1));
        let mut renamed = station("a");
        renamed.name = "Renamed".to_owned();
        s.apply(
            &Batch {
                stations: vec![renamed],
                ..Batch::new(Source::MscSwob)
            },
            at(2),
        );
        let cur = s
            .current(&StationId::new("msc", "a"))
            .expect("station present");
        assert_eq!(cur.station.name, "Renamed");
    }

    fn ids(page: &CurrentPage) -> Vec<String> {
        page.data.iter().map(|c| c.station.id.to_string()).collect()
    }

    #[test]
    fn pages_are_sorted_and_summary_counts_only_observed() {
        let mut s = HotState::default();
        s.apply(
            &batch(
                &["b", "a", "no-obs"],
                vec![obs("b", 2, temp(2.0)), obs("a", 1, temp(1.0))],
            ),
            at(3),
        );
        let page = s.page(None, 10);
        assert_eq!(ids(&page), ["msc-a", "msc-b"]);
        assert!(!page.has_more);

        let sum = s.summary();
        assert_eq!(sum.stations, 2);
        assert_eq!(sum.newest_observed_at, Some(at(2)));
        assert_eq!(sum.last_applied_at, Some(at(3)));
    }

    /// A page starts after the cursor and ends at `limit`; stations without observations get
    /// neither into the page nor into `has_more`.
    #[test]
    fn page_starts_after_the_cursor() {
        let mut s = HotState::default();
        let names = ["a", "b", "c", "d"];
        let observed: Vec<_> = ["a", "b", "d"]
            .iter()
            .map(|id| obs(id, 1, temp(1.0)))
            .collect();
        s.apply(&batch(&names, observed), at(2));
        // A station without observations comes after all the others: `has_more` does not report it.
        s.apply(&batch(&["e"], vec![]), at(2));
        let id = |s: &str| StationId::new("msc", s);

        let first = s.page(None, 2);
        assert_eq!(ids(&first), ["msc-a", "msc-b"]);
        assert!(first.has_more);
        // `c` has no observations and is skipped, `e` too, and the page is the last one.
        let second = s.page(Some(&id("b")), 2);
        assert_eq!(ids(&second), ["msc-d"]);
        assert!(!second.has_more);
        // The cursor is not necessarily a station: between `a` and `b`, after all of them.
        assert_eq!(
            ids(&s.page(Some(&StationId::from("msc-a0".to_owned())), 1)),
            ["msc-b"]
        );
        let last = s.page(Some(&id("z")), 2);
        assert!(last.data.is_empty() && !last.has_more);
    }

    /// Values from the database at startup are not a batch from the collector: `/healthz` must not
    /// show that a batch has just arrived while the collector has sent nothing yet.
    #[test]
    fn restored_values_are_not_a_batch() {
        let mut s = HotState::default();
        let stats = s.restore(&[station("a")], &[obs("a", 1, temp(1.0))]);
        assert_eq!(stats.replaced, 1);
        assert_eq!(temperature_of(&s, "a"), Some(1.0));
        let sum = s.summary();
        assert_eq!(sum.last_applied_at, None);
        assert_eq!(sum.newest_observed_at, Some(at(1)));

        let catch_up = Batch {
            origin: Origin::CatchUp,
            ..batch(&["a"], vec![obs("a", 2, temp(2.0))])
        };
        s.apply(&catch_up, at(3));
        s.restore(&[station("a")], &[]);
        assert!(s.summary().catching_up);
        assert_eq!(s.summary().last_applied_at, Some(at(3)));
    }

    #[test]
    fn sources_are_reported_apart() {
        let mut s = HotState::default();
        s.expect(Source::MscSwob);
        s.expect(Source::Shmu);
        let mut slovak = obs("x", 5, temp(1.0));
        slovak.station = StationId::new("shmu", "11816");
        slovak.source = Source::Shmu;
        let shmu = Batch {
            origin: Origin::CatchUp,
            stations: vec![StationInfo {
                id: slovak.station.clone(),
                source: Source::Shmu,
                ..station("x")
            }],
            observations: vec![slovak],
            ..Batch::new(Source::Shmu)
        };
        s.apply(&shmu, at(6));
        // A live batch of one source does not end catching up for another.
        s.apply(&Batch::new(Source::MscSwob), at(7));
        let summary = s.summary();
        assert!(summary.catching_up);
        let of = |source| {
            let mut sources = summary.sources.iter();
            sources.find(|s| s.source == source).copied()
        };
        let msc = of(Source::MscSwob).expect("expected, though silent");
        assert_eq!((msc.stations, msc.newest_observed_at), (0, None));
        assert!(!msc.catching_up);
        let shmu = of(Source::Shmu).expect("has data");
        assert_eq!((shmu.stations, shmu.newest_observed_at), (1, Some(at(5))));
        assert!(shmu.catching_up);
        assert_eq!(of(Source::ESoh), None, "not connected");

        s.apply(&Batch::new(Source::Shmu), at(8));
        assert!(!s.summary().catching_up);
    }
}
