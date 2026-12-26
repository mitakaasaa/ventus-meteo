//! Overview for the API: what the monitor knows about stations and sources now. Read-only.

use std::ops::Bound;

use super::*;
use ventus_core::{FaultKind, StationStatus};

/// An ongoing outage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOutage {
    /// Of a station or a source; weatherd has no ongoing ones.
    pub scope: OutageScope,
    pub started_at: DateTime<Utc>,
}

/// One metric of a station.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricHealth {
    pub metric: Metric,
    pub last_observed_at: DateTime<Utc>,
    pub interval: Option<TimeDelta>,
}

/// A station: its description and state.
#[derive(Debug, Clone, PartialEq)]
pub struct StationHealth {
    pub info: StationInfo,
    pub status: StationStatus,
    pub last_observed_at: Option<DateTime<Utc>>,
    /// Usual interval between measurements; `None`: too few measurements yet.
    pub interval: Option<TimeDelta>,
    pub steady: bool,
    /// Delay of the last measurement; `None`: not measured since startup.
    pub last_delay: Option<TimeDelta>,
    /// Delays over the current hour: they are not in the database yet.
    pub delays: Delays,
    pub outage: Option<OpenOutage>,
    /// Metrics that the station has sent.
    pub metrics: Vec<MetricHealth>,
    /// Ongoing sensor faults, by start time.
    pub faults: Vec<OpenFault>,
}

/// Which stations are needed; `None`: any.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StationFilter {
    pub source: Option<Source>,
    pub status: Option<StationStatus>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct StationPage {
    /// By ascending id.
    pub data: Vec<StationHealth>,
    pub has_more: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceStatus {
    Ok,
    /// Outage: almost no station has fresh data.
    Down,
    /// There is no fresh data, but it does not count as an outage yet.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceHealth {
    pub source: Source,
    pub status: SourceStatus,
    /// Number of stations in each state, in the order of [`StationStatus::ALL`].
    pub stations: [usize; StationStatus::ALL.len()],
    pub newest_observed_at: Option<DateTime<Utc>>,
    /// When the source last sent data.
    pub received_at: Option<DateTime<Utc>>,
    pub catching_up: bool,
    /// Delays of all stations over the current and the past hour.
    pub delays: Delays,
    pub outage_since: Option<DateTime<Utc>>,
}

impl Monitor {
    /// `None`: the station is unknown.
    pub fn station(&self, id: &StationId, now: DateTime<Utc>) -> Option<StationHealth> {
        let source = Source::of_station(id)?;
        let state = self.sources.get(&source)?;
        state.health(source, state.stations.get(id)?, now)
    }

    /// Up to `limit` stations matching `filter`, by ascending id after `after`.
    pub fn page(
        &self,
        filter: StationFilter,
        after: Option<&StationId>,
        limit: usize,
        now: DateTime<Utc>,
    ) -> StationPage {
        let mut sources: Vec<_> = self
            .sources
            .iter()
            .filter(|(source, _)| filter.source.is_none_or(|wanted| wanted == **source))
            .collect();
        // Ids begin with the source prefix, so the order of prefixes is the order of stations.
        sources.sort_unstable_by_key(|(source, _)| source.station_prefix());
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut found = sources.into_iter().flat_map(|(&source, state)| {
            state
                .stations
                .range::<StationId, _>((start, Bound::Unbounded))
                .filter(move |(_, station)| {
                    let status = || state.status(source, station, now);
                    station.info.is_some() && filter.status.is_none_or(|s| s == status())
                })
                .filter_map(move |(_, station)| state.health(source, station, now))
        });
        let data: Vec<_> = found.by_ref().take(limit).collect();
        StationPage {
            has_more: found.next().is_some(),
            data,
        }
    }

    /// Sources in the order of [`Source::ALL`].
    pub fn sources(&self, now: DateTime<Utc>) -> Vec<SourceHealth> {
        let known = |source| self.sources.get(&source).map(|state| (source, state));
        Source::ALL
            .into_iter()
            .filter_map(known)
            .map(|(source, state)| state.overview(source, now))
            .collect()
    }
}

impl SourceState {
    fn status(&self, source: Source, station: &Station, now: DateTime<Utc>) -> StationStatus {
        let Some(last) = station.cadence.last() else {
            return StationStatus::Unknown;
        };
        // First: after a restart the rate of such a station is unknown, and its limit is longer.
        if station.outage.is_some() {
            return StationStatus::Silent;
        }
        // When a source is down, some of its stations may still respond: they are judged as usual.
        if station.cadence.is_stale(last, now, source.max_delay()) {
            return if self.outage.is_some() {
                StationStatus::SourceDown
            } else {
                StationStatus::Unknown
            };
        }
        // A wrong value is worse than a missing one.
        if station.faults.iter().any(|f| f.kind != FaultKind::Silent) {
            StationStatus::Suspect
        } else if !station.faults.is_empty() {
            StationStatus::Partial
        } else {
            StationStatus::Ok
        }
    }

    fn health(
        &self,
        source: Source,
        station: &Station,
        now: DateTime<Utc>,
    ) -> Option<StationHealth> {
        let info = station.info.clone()?;
        let status = self.status(source, station, now);
        let outage = match (station.outage, self.outage) {
            (Some(open), _) => Some((OutageScope::Station(info.id.clone()), open)),
            (None, Some(open)) if status == StationStatus::SourceDown => {
                Some((OutageScope::Source(source), open))
            }
            _ => None,
        };
        let mut faults = station.faults.clone();
        faults.sort_unstable_by_key(|f| (f.started_at, f.id));
        Some(StationHealth {
            status,
            last_observed_at: station.cadence.last(),
            interval: station.cadence.interval(),
            steady: station.cadence.is_steady(),
            last_delay: station.last_delay,
            delays: station.delays,
            outage: outage.map(|(scope, open)| OpenOutage {
                scope,
                started_at: open.started_at,
            }),
            metrics: Metric::ALL
                .into_iter()
                .filter_map(|metric| {
                    let cadence = &station.metrics[metric.index()];
                    Some(MetricHealth {
                        metric,
                        last_observed_at: cadence.last()?,
                        interval: cadence.interval(),
                    })
                })
                .collect(),
            faults,
            info,
        })
    }

    fn overview(&self, source: Source, now: DateTime<Utc>) -> SourceHealth {
        let mut stations = [0; StationStatus::ALL.len()];
        let mut delays = self.last_hour;
        for station in self.stations.values().filter(|s| s.info.is_some()) {
            let status = self.status(source, station, now);
            if let Some(i) = StationStatus::ALL.iter().position(|&s| s == status) {
                stations[i] += 1;
            }
            delays.merge(&station.delays);
        }
        let fresh = || {
            self.fresh_until(now)
                .is_some_and(|at| now - at <= source.stale_after())
        };
        SourceHealth {
            source,
            status: if self.outage.is_some() {
                SourceStatus::Down
            } else if fresh() {
                SourceStatus::Ok
            } else {
                SourceStatus::Unknown
            },
            stations,
            newest_observed_at: self
                .stations
                .values()
                .filter_map(|s| s.cadence.last())
                .max(),
            received_at: self.heard_at,
            catching_up: self.feed == Feed::CatchingUp,
            delays,
            outage_since: self.outage.map(|open| open.started_at),
        }
    }
}

#[cfg(test)]
mod tests {
    use ventus_core::{Metrics, StationAliases};

    use super::*;
    use crate::state::tests::{at, measurement, observation};

    fn info(source: Source, name: &str) -> StationInfo {
        StationInfo {
            id: StationId::new(source.station_prefix(), name),
            source,
            name: name.to_owned(),
            lat: 45.0,
            lon: -75.0,
            elevation: None,
            aliases: StationAliases::default(),
        }
    }

    fn values(metrics: &[Metric]) -> Metrics {
        let mut m = Metrics::default();
        for metric in metrics {
            *metric.slot(&mut m) = Some(10.0);
        }
        m
    }

    /// A batch received at minute `got`: stations, minutes of the measurements and what is in them.
    fn batch(source: Source, got: i64, rows: &[(&str, i64, &[Metric])]) -> Batch {
        Batch {
            stations: rows.iter().map(|(name, ..)| info(source, name)).collect(),
            observations: rows
                .iter()
                .map(|&(name, minute, metrics)| {
                    observation(source, name, minute, got, values(metrics))
                })
                .collect(),
            ..Batch::new(source)
        }
    }

    fn monitor(sources: &[Source]) -> Monitor {
        Monitor::new(sources.iter().copied(), &[], SavedHealth::default(), at(0))
    }

    fn station(m: &Monitor, name: &str, now: i64) -> StationHealth {
        m.station(&StationId::new("msc", name), at(now))
            .expect("known station")
    }

    fn silent(s: &StationHealth) -> Vec<Metric> {
        let silent = s.faults.iter().filter(|f| f.kind == FaultKind::Silent);
        silent.map(|f| f.metric).collect()
    }

    const T: &[Metric] = &[Metric::Temperature];
    const TW: &[Metric] = &[Metric::Temperature, Metric::WindSpeed];

    #[test]
    fn broken_sensor_makes_the_station_partial() {
        let mut m = monitor(&[Source::MscSwob]);
        for now in 1..=60 {
            let metrics = if now <= 30 { TW } else { T };
            m.apply(
                &batch(Source::MscSwob, now, &[("a", now - 1, metrics)]),
                at(now),
            );
            m.check(at(now));
            // The threshold is that of `stale`: 10 minutes of silence and 10 for delivery.
            let expected = if now <= 50 {
                (StationStatus::Ok, vec![])
            } else {
                (StationStatus::Partial, vec![Metric::WindSpeed])
            };
            let s = station(&m, "a", now);
            assert_eq!((s.status, silent(&s)), expected, "minute {now}");
        }
        // The sensor was repaired.
        m.apply(&batch(Source::MscSwob, 61, &[("a", 60, TW)]), at(61));
        assert_eq!(station(&m, "a", 61).status, StationStatus::Ok);
    }

    /// The values cannot be trusted, which matters more than the absence of another metric.
    #[test]
    fn station_with_impossible_values_is_suspect() {
        let mut m = monitor(&[Source::MscSwob]);
        for now in 1..=60 {
            let mut live = batch(Source::MscSwob, now, &[("a", now - 1, TW)]);
            if now > 30 {
                live.observations[0].metrics.temperature = None;
                live.observations[0].metrics.wind_speed = Some(50.0);
            }
            m.apply(&live, at(now));
            m.check(at(now));
        }
        let s = station(&m, "a", 60);
        assert_eq!(s.status, StationStatus::Suspect);
        let faults: Vec<_> = s.faults.iter().map(|f| (f.metric, f.kind)).collect();
        let expected = [
            (Metric::Temperature, FaultKind::Silent),
            (Metric::WindSpeed, FaultKind::Implausible),
        ];
        assert_eq!(faults, expected);
        assert_eq!(m.sources(at(60))[0].stations, [0, 0, 1, 0, 0, 0]);
    }

    /// The metric is silent but the sensor may be fine: direction in light wind, visibility
    /// observed by a person, and whatever used to come only now and then.
    #[test]
    fn metric_that_may_be_absent_is_not_a_broken_sensor() {
        const ALL: &[Metric] = &[
            Metric::Temperature,
            Metric::WindSpeed,
            Metric::WindDirection,
            Metric::Visibility,
        ];
        const RARE: &[Metric] = &[Metric::Temperature, Metric::Precipitation1h];
        let mut m = monitor(&[Source::Metar, Source::MscSwob]);
        for now in 1..=600 {
            let calm: &[Metric] = if now <= 100 { ALL } else { TW };
            let rare: &[Metric] = if [5, 9, 70].contains(&now) { RARE } else { T };
            let rows = [("a", now - 1, calm), ("b", now - 1, rare)];
            for source in [Source::Metar, Source::MscSwob] {
                m.apply(&batch(source, now, &rows), at(now));
            }
            m.check(at(now));
        }
        let status = |id: &str| {
            let s = m.station(&StationId::from(id.to_owned()), at(600));
            s.map(|s| (s.status, silent(&s))).expect("known station")
        };
        assert_eq!(status("metar-a"), (StationStatus::Ok, vec![]));
        assert_eq!(status("msc-b"), (StationStatus::Ok, vec![]));
        // At automatic stations visibility is measured by a sensor.
        assert_eq!(
            status("msc-a"),
            (StationStatus::Partial, vec![Metric::Visibility])
        );
    }

    /// Sea-level pressure is only in the hourly report, which comes 40 minutes later than the
    /// one-minute ones.
    #[test]
    fn hourly_metric_of_a_minute_station_is_not_silent() {
        let mut m = monitor(&[Source::MscSwob]);
        for now in 1..=600 {
            let mut rows: Vec<(&str, i64, &[Metric])> = vec![("a", now - 1, T)];
            if now % 60 == 40 {
                rows.push(("a", now - 40, &[Metric::PressureMsl]));
            }
            m.apply(&batch(Source::MscSwob, now, &rows), at(now));
            m.check(at(now));
            assert_eq!(
                station(&m, "a", now).status,
                StationStatus::Ok,
                "minute {now}"
            );
        }
        let s = station(&m, "a", 600);
        let pressure = s.metrics.iter().find(|m| m.metric == Metric::PressureMsl);
        let pressure = pressure.expect("pressure is known");
        assert_eq!(pressure.last_observed_at, at(540));
        assert_eq!(pressure.interval, Some(TimeDelta::hours(1)));
    }

    #[test]
    fn silence_of_the_whole_station_is_not_a_broken_sensor() {
        let mut m = monitor(&[Source::MscSwob]);
        // Its neighbour always responds, the station is silent from minute 200 to minute 499.
        // Pressure comes once an hour.
        for now in 1..=560 {
            let mut rows: Vec<(&str, i64, &[Metric])> = vec![("b", now - 1, T)];
            if !(200..500).contains(&now) {
                rows.push(("a", now - 1, T));
                if (now - 1) % 60 == 0 {
                    rows.push(("a", now - 1, &[Metric::PressureMsl]));
                }
            }
            m.apply(&batch(Source::MscSwob, now, &rows), at(now));
            m.check(at(now));
            if now >= 500 {
                // The last pressure is 5 hours old, but the sensor is not to blame.
                let s = station(&m, "a", now);
                assert_eq!(
                    (s.status, s.outage),
                    (StationStatus::Ok, None),
                    "minute {now}"
                );
            }
        }
    }

    #[test]
    fn page_is_ordered_and_filtered_across_sources() {
        // The order of sources is not the order of ids: `cydom` is before `msc`, `msc` is before
        // `shmu`.
        let mut m = monitor(&[Source::Shmu, Source::MscSwob, Source::CyDom]);
        m.describe([
            info(Source::MscSwob, "9"),
            info(Source::MscSwob, "10"),
            info(Source::Shmu, "1"),
            info(Source::CyDom, "A"),
            // No one is polling this source.
            info(Source::Metar, "LZIB"),
        ]);
        m.apply(&batch(Source::MscSwob, 1, &[("9", 0, T)]), at(1));
        let page = |filter, after: Option<&str>, limit| {
            let after = after.map(|s| StationId::from(s.to_owned()));
            let page = m.page(filter, after.as_ref(), limit, at(1));
            let ids: Vec<_> = page.data.iter().map(|s| s.info.id.to_string()).collect();
            (ids, page.has_more)
        };
        let ids = |ids: &[&str]| ids.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let any = StationFilter::default();
        assert_eq!(page(any, None, 2), (ids(&["cydom-A", "msc-10"]), true));
        assert_eq!(
            page(any, Some("msc-10"), 2),
            (ids(&["msc-9", "shmu-1"]), false)
        );
        // The cursor is any string.
        assert_eq!(page(any, Some("n"), 9), (ids(&["shmu-1"]), false));
        assert_eq!(page(any, Some("z"), 9), (ids(&[]), false));
        let source = StationFilter {
            source: Some(Source::MscSwob),
            ..any
        };
        assert_eq!(page(source, None, 9), (ids(&["msc-10", "msc-9"]), false));
        let ok = StationFilter {
            status: Some(StationStatus::Ok),
            ..any
        };
        assert_eq!(page(ok, None, 1), (ids(&["msc-9"]), false));
        let unknown = StationFilter {
            status: Some(StationStatus::Unknown),
            ..any
        };
        assert_eq!(page(unknown, None, 2), (ids(&["cydom-A", "msc-10"]), true));
        assert!(m.station(&StationId::new("metar", "LZIB"), at(1)).is_none());
        assert!(m.station(&StationId::from("x".to_owned()), at(1)).is_none());
    }

    #[test]
    fn status_tells_whose_fault_the_silence_is() {
        let mut m = monitor(&[Source::MscSwob, Source::Shmu]);
        m.describe([info(Source::MscSwob, "never")]);
        // Both stations respond until minute 30, one until minute 60, then the source is silent.
        for now in 1..=90 {
            let mut rows = Vec::new();
            if now <= 60 {
                rows.push(("b", now - 1, T));
            }
            if now <= 30 {
                rows.push(("a", now - 1, T));
            }
            m.apply(&batch(Source::MscSwob, now, &rows), at(now));
            m.apply(&batch(Source::Shmu, now, &[("1", now - 1, T)]), at(now));
            m.check(at(now));
        }
        assert_eq!(station(&m, "never", 90).status, StationStatus::Unknown);
        let a = station(&m, "a", 90);
        assert_eq!(a.status, StationStatus::Silent);
        let outage = a.outage.expect("station outage");
        assert_eq!(outage.started_at, at(29));
        assert!(matches!(outage.scope, OutageScope::Station(_)));
        let b = station(&m, "b", 90);
        assert_eq!(b.status, StationStatus::SourceDown);
        let outage = b.outage.expect("source outage");
        assert_eq!(outage.scope, OutageScope::Source(Source::MscSwob));
        assert_eq!(outage.started_at, at(59));

        let sources = m.sources(at(90));
        let find = |source| sources.iter().find(|s| s.source == source).expect("known");
        let msc = find(Source::MscSwob);
        assert_eq!(msc.status, SourceStatus::Down);
        assert_eq!(msc.outage_since, Some(at(59)));
        assert_eq!(msc.stations, [0, 0, 0, 1, 1, 1]);
        assert_eq!(msc.received_at, Some(at(60)));
        let shmu = find(Source::Shmu);
        assert_eq!(shmu.status, SourceStatus::Ok);
        assert_eq!(shmu.stations, [1, 0, 0, 0, 0, 0]);
        // The first poll after startup does not count towards the delay; the past hour is already
        // over.
        assert_eq!(shmu.delays.counts.total(), 89);

        // Our clock has moved on and there are no batches from anyone: whose fault it is, is
        // unknown.
        assert_eq!(
            m.station(&StationId::new("shmu", "1"), at(150))
                .map(|s| s.status),
            Some(StationStatus::Unknown)
        );
    }

    /// A quick restart: the monitor was working until minute `now - 1`.
    fn restarted(recent: &[Measurement], outages: Vec<Outage>, now: i64) -> StationHealth {
        let saved = SavedHealth {
            outages,
            alive_at: Some(at(now - 1)),
            ..SavedHealth::default()
        };
        let mut m = Monitor::new([Source::MscSwob], recent, saved, at(now));
        m.describe([info(Source::MscSwob, "a")]);
        // Metrics are judged only once live data has started to arrive.
        m.apply(&batch(Source::MscSwob, now, &[("a", now - 1, T)]), at(now));
        m.check(at(now));
        station(&m, "a", now)
    }

    /// A sensor that disappeared less than a day ago is visible at once.
    #[test]
    fn metrics_are_restored_from_the_last_measurements() {
        let recent: Vec<_> = (0..8)
            .rev()
            .flat_map(|i| {
                [
                    measurement("a", Metric::Temperature, 300 - i),
                    measurement("a", Metric::WindSpeed, 100 - i),
                ]
            })
            .collect();
        let s = restarted(&recent, Vec::new(), 302);
        assert_eq!(s.status, StationStatus::Partial);
        assert_eq!(silent(&s), [Metric::WindSpeed]);
        assert_eq!(s.interval, Some(TimeDelta::minutes(1)));
        assert!(s.steady);
    }

    /// A station with hourly pressure was silent from minute 480 to minute 690. The sensor is not
    /// to blame, after a restart too, whoever's outage it was.
    #[test]
    fn recent_silence_is_remembered_after_a_restart() {
        let hourly = (0..=8).map(|i| measurement("a", Metric::PressureMsl, 60 * i));
        let minutes = (690..=700).map(|i| measurement("a", Metric::Temperature, i));
        let recent: Vec<_> = hourly.chain(minutes).collect();
        let ended = |scope| Outage {
            id: Uuid::now_v7(),
            scope,
            started_at: at(480),
            end: Some(OutageEnd {
                at: at(691),
                late: Some(false),
            }),
        };
        for scope in [
            OutageScope::Station(StationId::new("msc", "a")),
            OutageScope::Source(Source::MscSwob),
            OutageScope::Weatherd,
        ] {
            let s = restarted(&recent, vec![ended(scope.clone())], 702);
            assert_eq!((s.status, s.outage), (StationStatus::Ok, None), "{scope:?}");
        }
        // The source is still down, but the station already responds.
        let open = Outage {
            end: None,
            ..ended(OutageScope::Source(Source::MscSwob))
        };
        let s = restarted(&recent, vec![open], 702);
        assert_eq!((s.status, s.outage), (StationStatus::Ok, None));
        // Someone else's outage explains nothing.
        let other = ended(OutageScope::Source(Source::Shmu));
        let s = restarted(&recent, vec![other], 702);
        assert_eq!(silent(&s), [Metric::PressureMsl]);
    }
}
