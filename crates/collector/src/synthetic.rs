//! A synthetic network of stations, **for load tests only** (stage 5).
//!
//! Behaves like MSC SWOB, but without network and with any number of stations:
//! - a value is a pure function of (seed, station, minute), so [`Provider::fetch`] for any period
//!   returns the same as [`Provider::poll`] returned before, and catching up works as with a real
//!   archive;
//! - there are three kinds of stations ([`Mix`]): one-minute, 10-minute (each with its own offset)
//!   and hourly (at HH:00). One-minute ones have no `pressure_msl`, as in SWOB, the others have all
//!   metrics;
//! - a record is published with a delay of 10–90 s, 0.5 % of the records after 2–8 min: this tests
//!   the polling window. A poll returns the records that have become visible since the previous
//!   poll (there are no repeats, as with SWOB after deduplication), the archive everything already
//!   visible for the period;
//! - the weather is latitude, daily cycle and smooth noise. About 20 % of the stations stay near 0
//!   °C, some have wind above 15 m/s, fog and rain: system rules and window rules give transitions
//!   at a realistic rate.
//!
//! Stations are `syn-<n>`, `n` from one. The hash is our own ([`splitmix64`]): neither
//! cryptographic strength nor the `rand` dependency is needed.

use std::f64::consts::TAU;
use std::str::FromStr;
use std::time::Instant;

use chrono::{DateTime, TimeDelta, Utc};
use thiserror::Error;
use ventus_core::{Batch, Metrics, Observation, Source, StationAliases, StationId, StationInfo};

use crate::{Provider, ProviderError, Span};

/// The largest network: the description of a station is ~250 bytes, a million is ~250 MB even
/// before any data.
pub const MAX_STATIONS: u32 = 1_000_000;
/// The polling window, as with SWOB.
const WINDOW: TimeDelta = TimeDelta::minutes(12);
/// A piece of the archive, as with SWOB.
const FETCH_SPAN: TimeDelta = TimeDelta::minutes(20);
/// Share of the records that are published after minutes and not seconds.
const LATE_SHARE: f64 = 0.005;
/// The usual publication delay: from, and how much more, s.
const DELAY: (f64, f64) = (10.0, 80.0);
/// A long delay: 2–8 min (the maximum of SWOB is ≈ 8 min). Less than the polling window without the
/// pause between polls, so a late record is not lost.
const LATE_DELAY: (f64, f64) = (120.0, 360.0);
/// The longest delay, s: the previous poll has already seen records older than this.
const MAX_DELAY_SECS: i64 = 480;

/// What share of the stations (in percent) sends reports every minute, every 10 minutes and every
/// hour. Given as a string `10,40,50`; the sum is 100.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mix {
    pub minute: u8,
    pub ten_minutes: u8,
    pub hourly: u8,
}

impl Default for Mix {
    fn default() -> Self {
        Self {
            minute: 10,
            ten_minutes: 40,
            hourly: 50,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid station mix {0:?}: expected three percentages adding up to 100, like 10,40,50")]
pub struct InvalidMix(String);

impl FromStr for Mix {
    type Err = InvalidMix;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = || InvalidMix(s.to_owned());
        let parts: Vec<u8> = s
            .split(',')
            .map(|part| part.trim().parse().map_err(|_| invalid()))
            .collect::<Result<_, _>>()?;
        let [minute, ten_minutes, hourly] = parts[..] else {
            return Err(invalid());
        };
        if u16::from(minute) + u16::from(ten_minutes) + u16::from(hourly) != 100 {
            return Err(invalid());
        }
        Ok(Self {
            minute,
            ten_minutes,
            hourly,
        })
    }
}

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct SyntheticConfig {
    /// How many stations: `syn-1` … `syn-<stations>`.
    pub stations: u32,
    pub mix: Mix,
    /// Another seed gives other weather at the same stations.
    pub seed: u64,
}

/// How often a station sends reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cadence {
    Minute,
    /// At the minutes whose remainder modulo 10 equals the offset.
    TenMinutes,
    /// At HH:00.
    Hourly,
}

/// Climate of a station: the constant parameters of its weather.
#[derive(Debug, Clone, Copy)]
struct Climate {
    /// Mean temperature, °C, and the amplitude of the daily cycle.
    temperature: f64,
    daily_swing: f64,
    /// Offset of local time from UTC, h (by longitude).
    utc_offset: f64,
    /// Mean difference between temperature and dew point, °C: the smaller it is, the more often
    /// there is fog.
    spread: f64,
    spread_swing: f64,
    wind: f64,
    wind_swing: f64,
    /// Where the wind usually blows from, degrees.
    wind_direction: f64,
    elevation: f64,
    /// It rains while the noise is above the threshold; how many mm/h per unit of noise above it.
    rain_threshold: f64,
    rain_scale: f64,
}

#[derive(Debug, Clone)]
struct Station {
    info: StationInfo,
    cadence: Cadence,
    climate: Climate,
}

/// The synthetic provider. Polled like a real one, through [`Provider`].
pub struct Synthetic {
    seed: u64,
    stations: Vec<Station>,
    /// Numbers (indexes into `stations`) of the stations by schedule.
    minute: Vec<u32>,
    /// By offset: `ten_minutes[k]` send at the minutes where `minute % 10 == k`.
    ten_minutes: [Vec<u32>; 10],
    hourly: Vec<u32>,
    /// Time of the previous poll: the records visible before it have already been returned.
    last_poll: Option<DateTime<Utc>>,
}

/// Noise channels: each quantity has its own, otherwise temperature and wind would change in step.
mod channel {
    pub const KIND: u64 = 1;
    pub const LATITUDE: u64 = 2;
    pub const LONGITUDE: u64 = 3;
    pub const ELEVATION: u64 = 4;
    pub const TEMPERATURE: u64 = 5;
    pub const DAILY_SWING: u64 = 6;
    pub const SPREAD: u64 = 7;
    pub const WIND: u64 = 8;
    pub const WIND_DIRECTION: u64 = 9;
    pub const RAIN: u64 = 10;
    pub const OFFSET: u64 = 11;
    pub const DELAY: u64 = 12;
    pub const TEMPERATURE_SLOW: u64 = 20;
    pub const TEMPERATURE_FAST: u64 = 21;
    pub const SPREAD_NOISE: u64 = 22;
    pub const WIND_NOISE: u64 = 23;
    pub const GUST: u64 = 24;
    pub const DIRECTION_NOISE: u64 = 25;
    pub const DIRECTION_FAST: u64 = 26;
    pub const PRESSURE_SLOW: u64 = 27;
    pub const PRESSURE_FAST: u64 = 28;
    pub const RAIN_NOISE: u64 = 29;
    /// An addition to the channel: the offset of this station's noise knots.
    pub const SHIFT: u64 = 1 << 32;
}

impl Synthetic {
    pub fn new(config: SyntheticConfig) -> Result<Self, ProviderError> {
        if !(1..=MAX_STATIONS).contains(&config.stations) {
            return Err(ProviderError::InvalidUrl(format!(
                "synthetic stations must be 1..={MAX_STATIONS}, got {}",
                config.stations
            )));
        }
        let seed = config.seed;
        let mut provider = Self {
            seed,
            stations: Vec::with_capacity(config.stations as usize),
            minute: Vec::new(),
            ten_minutes: Default::default(),
            hourly: Vec::new(),
            last_poll: None,
        };
        let Mix {
            minute,
            ten_minutes,
            ..
        } = config.mix;
        for i in 0..config.stations {
            // Around a hundred: the shares are exact if the number of stations is a multiple of a
            // hundred, and `syn-1` is a one-minute station with any mix that has them.
            let slot = (i % 100) as u8;
            let cadence = if slot < minute {
                Cadence::Minute
            } else if slot < minute + ten_minutes {
                Cadence::TenMinutes
            } else {
                Cadence::Hourly
            };
            match cadence {
                Cadence::Minute => provider.minute.push(i),
                Cadence::TenMinutes => {
                    let offset = hash(seed, i, channel::OFFSET, 0) % 10;
                    provider.ten_minutes[offset as usize].push(i);
                }
                Cadence::Hourly => provider.hourly.push(i),
            }
            let station = provider.make_station(i, cadence);
            provider.stations.push(station);
        }
        Ok(provider)
    }

    fn make_station(&self, i: u32, cadence: Cadence) -> Station {
        let param = |stream| unit(hash(self.seed, i, stream, 0));
        let latitude = 42.0 + 30.0 * param(channel::LATITUDE);
        let longitude = -140.0 + 87.0 * param(channel::LONGITUDE);
        // More low stations than high ones.
        let elevation = (1500.0 * param(channel::ELEVATION).powi(3)).round();
        // A fifth of the stations are near zero: the daily cycle takes them through 0 °C almost
        // every day. The others are by latitude but no closer than 9 °C to zero: their amplitude
        // (up to 8.9 °C) does not touch zero, otherwise almost all would have frost.
        let kind = param(channel::KIND);
        let near_zero = kind < 0.2;
        let temperature = if near_zero {
            -1.0 + 2.0 * param(channel::TEMPERATURE)
        } else {
            let by_latitude = 16.0 - (latitude - 42.0) * 1.5;
            by_latitude.signum() * by_latitude.abs().max(9.0)
        };
        let daily_swing = if near_zero {
            1.5 + 2.5 * param(channel::DAILY_SWING)
        } else {
            2.0 + 4.0 * param(channel::DAILY_SWING)
        };
        // Fog at 15 % (by another channel: not related to frost).
        let foggy = param(channel::SPREAD) < 0.15;
        let (spread, spread_swing) = if foggy {
            (1.2, 1.3)
        } else {
            (4.0 + 5.0 * param(channel::SPREAD), 2.0)
        };
        // Windy at 8 %: these stations sometimes exceed 15 m/s.
        let windy = param(channel::WIND) < 0.08;
        let (wind, wind_swing) = if windy {
            (10.0 + 3.0 * param(channel::WIND), 5.0)
        } else {
            (1.5 + 4.5 * param(channel::WIND), 2.5)
        };
        // Rainy at 20 %: there it rains a noticeable part of the time, at the others now and then.
        let wet = param(channel::RAIN) < 0.2;
        let (rain_threshold, rain_scale) = if wet { (0.2, 5.0) } else { (0.85, 4.0) };
        let n = i + 1;
        Station {
            info: StationInfo {
                id: StationId::new(Source::Synthetic.station_prefix(), &n.to_string()),
                source: Source::Synthetic,
                name: format!("Synthetic {n}"),
                lat: round_to(latitude, 1e-4),
                lon: round_to(longitude, 1e-4),
                elevation: Some(elevation as f32),
                aliases: StationAliases::default(),
            },
            cadence,
            climate: Climate {
                temperature,
                daily_swing,
                utc_offset: longitude / 15.0,
                spread,
                spread_swing,
                wind,
                wind_swing,
                wind_direction: 360.0 * param(channel::WIND_DIRECTION),
                elevation,
                rain_threshold,
                rain_scale,
            },
        }
    }

    /// Stations that send a report at the minute `minute` (minutes since the Unix epoch).
    fn reporting(&self, minute: i64) -> impl Iterator<Item = u32> + '_ {
        let ten = &self.ten_minutes[minute.rem_euclid(10) as usize];
        let hourly: &[u32] = if minute.rem_euclid(60) == 0 {
            &self.hourly
        } else {
            &[]
        };
        self.minute.iter().chain(ten).chain(hourly).copied()
    }

    /// How many seconds after the measurement the record becomes visible at the source.
    fn delay_secs(&self, i: u32, minute: i64) -> i64 {
        let h = hash(self.seed, i, channel::DELAY, minute);
        let (from, span) = if unit(h) < LATE_SHARE {
            LATE_DELAY
        } else {
            DELAY
        };
        (from + span * unit(splitmix64(h))) as i64
    }

    /// Records measured at the minutes `minutes` (since the Unix epoch) and visible by
    /// `visible(publication time since the Unix epoch)`.
    fn collect(
        &self,
        minutes: std::ops::Range<i64>,
        fetched_at: DateTime<Utc>,
        visible: impl Fn(i64) -> bool,
    ) -> Batch {
        let mut batch = Batch::new(Source::Synthetic);
        let mut seen = vec![false; self.stations.len()];
        for minute in minutes {
            let observed_secs = minute * 60;
            let Some(observed_at) = DateTime::from_timestamp(observed_secs, 0) else {
                continue;
            };
            for i in self.reporting(minute) {
                if !visible(observed_secs + self.delay_secs(i, minute)) {
                    continue;
                }
                let station = &self.stations[i as usize];
                batch.observations.push(Observation {
                    station: station.info.id.clone(),
                    source: Source::Synthetic,
                    observed_at,
                    fetched_at,
                    metrics: self.metrics(i, station, minute),
                });
                seen[i as usize] = true;
            }
        }
        let stations = self.stations.iter().zip(seen);
        batch.stations = stations
            .filter(|(_, seen)| *seen)
            .map(|(station, _)| station.info.clone())
            .collect();
        batch
    }

    /// What is new since the previous poll at the moment `now`.
    pub(crate) fn poll_at(&mut self, now: DateTime<Utc>) -> Batch {
        let now_secs = now.timestamp();
        let mut first = ceil_minutes((now - WINDOW).timestamp());
        let last_poll = self.last_poll.map(|t| t.timestamp());
        if let Some(last) = last_poll {
            // Anything measured earlier was published before the previous poll and returned by it.
            first = first.max((last - MAX_DELAY_SECS).div_euclid(60));
        }
        let minutes = first..now_secs.div_euclid(60) + 1;
        let batch = self.collect(minutes, now, |published| {
            published <= now_secs && last_poll.is_none_or(|last| published > last)
        });
        self.last_poll = Some(self.last_poll.map_or(now, |last| last.max(now)));
        batch
    }

    /// Everything already visible for the period at the moment `now`.
    pub(crate) fn fetch_at(&self, span: Span, now: DateTime<Utc>) -> Batch {
        let now_secs = now.timestamp();
        let minutes = ceil_minutes(span.from.timestamp())..ceil_minutes(span.to.timestamp());
        self.collect(minutes, now, |published| published <= now_secs)
    }

    /// Weather of the station `i` at the minute `minute`. Values are rounded like those of real
    /// stations.
    fn metrics(&self, i: u32, station: &Station, minute: i64) -> Metrics {
        let c = &station.climate;
        let noise = |stream, period| self.noise(i, stream, minute, period);
        let local_hours = (minute.rem_euclid(1440) as f64 / 60.0 + c.utc_offset).rem_euclid(24.0);
        // +1 at 15 h local time, −1 at 3 h.
        let daily = (TAU * (local_hours - 15.0) / 24.0).cos();

        let temperature = c.temperature
            + c.daily_swing * daily
            + 2.5 * noise(channel::TEMPERATURE_SLOW, 240)
            + 0.4 * noise(channel::TEMPERATURE_FAST, 20);
        // At night the air is closer to saturation.
        let spread =
            (c.spread + c.spread_swing * noise(channel::SPREAD_NOISE, 360) + 0.6 * daily).max(0.1);
        let dew_point = temperature - spread;
        let humidity = (100.0 * (magnus(dew_point) - magnus(temperature)).exp()).clamp(1.0, 100.0);
        let wind = (c.wind
            + c.wind_swing * noise(channel::WIND_NOISE, 120)
            + 1.5 * noise(channel::GUST, 10)
            + 0.8 * daily)
            .max(0.0);
        let direction = c.wind_direction
            + 120.0 * noise(channel::DIRECTION_NOISE, 480)
            + 15.0 * noise(channel::DIRECTION_FAST, 15);
        let pressure_msl = 1013.0
            + 14.0 * noise(channel::PRESSURE_SLOW, 1440)
            + 4.0 * noise(channel::PRESSURE_FAST, 180);
        let rain = ((noise(channel::RAIN_NOISE, 180) - c.rain_threshold) * c.rain_scale).max(0.0);

        let value = |v: f64, step: f64| Some(round_to(v, step) as f32);
        Metrics {
            temperature: value(temperature, 0.1),
            dew_point: value(dew_point, 0.1),
            relative_humidity: value(humidity, 1.0),
            wind_speed: value(wind, 0.1),
            wind_direction: Some(direction.round().rem_euclid(360.0) as f32),
            pressure_station: value(pressure_msl - c.elevation / 8.3, 0.1),
            // One-minute reports of SWOB have no pressure at sea level.
            pressure_msl: match station.cadence {
                Cadence::Minute => None,
                Cadence::TenMinutes | Cadence::Hourly => value(pressure_msl, 0.1),
            },
            visibility: value(visibility(spread), 10.0),
            precipitation_1h: value(rain, 0.1),
        }
    }

    /// Smooth noise in [-1, 1] with a characteristic period of `period` minutes: random values at
    /// knots every `period`, with smooth interpolation between them. The knots of each station are
    /// shifted in their own way, otherwise the whole network would change at the same minutes.
    fn noise(&self, i: u32, stream: u64, minute: i64, period: i64) -> f64 {
        let shift =
            (hash(self.seed, i, stream | channel::SHIFT, 0) % period.cast_unsigned()).cast_signed();
        let t = minute + shift;
        let knot = t.div_euclid(period);
        let f = t.rem_euclid(period) as f64 / period as f64;
        let a = signed(hash(self.seed, i, stream, knot));
        let b = signed(hash(self.seed, i, stream, knot + 1));
        a + (b - a) * f * f * (3.0 - 2.0 * f)
    }
}

impl Provider for Synthetic {
    fn name(&self) -> &'static str {
        "synthetic"
    }

    fn source(&self) -> Source {
        Source::Synthetic
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        let batch = self.poll_at(Utc::now());
        tracing::info!(
            provider = self.name(),
            new = batch.observations.len(),
            stations = batch.stations.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "poll done"
        );
        Ok(batch)
    }

    fn poll_window(&self) -> TimeDelta {
        WINDOW
    }

    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        let batch = self.fetch_at(span, Utc::now());
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            observations = batch.observations.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "archive fetched"
        );
        Ok(batch)
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// The most frequent schedule in the network. The offsets of 10-minute stations differ, but
    /// without one-minute stations gaps under 10 minutes cannot be told from the intervals between
    /// the offsets.
    fn step(&self) -> TimeDelta {
        if !self.minute.is_empty() {
            TimeDelta::minutes(1)
        } else if self.ten_minutes.iter().any(|s| !s.is_empty()) {
            TimeDelta::minutes(10)
        } else {
            TimeDelta::hours(1)
        }
    }
}

/// Visibility by the difference between temperature and dew point, m: fog (under 1000 m) is in
/// almost saturated air, with a difference under ~0.65 °C.
fn visibility(spread: f64) -> f64 {
    if spread < 0.8 {
        100.0 + spread / 0.8 * 1100.0
    } else if spread < 3.0 {
        1200.0 + (spread - 0.8) / 2.2 * 13_800.0
    } else {
        15_000.0 + (spread - 3.0).min(5.0) / 5.0 * 10_000.0
    }
}

/// The exponent in the Magnus formula: humidity = exp(m(dew point) − m(temperature)).
fn magnus(t: f64) -> f64 {
    17.625 * t / (243.04 + t)
}

/// To a multiple of `step`. For a step below one, by dividing by its inverse: `x * 0.0001` would
/// give −62.657000000000004 instead of −62.657.
fn round_to(value: f64, step: f64) -> f64 {
    if step < 1.0 {
        let inverse = (1.0 / step).round();
        (value * inverse).round() / inverse
    } else {
        (value / step).round() * step
    }
}

/// The first whole minute not earlier than `secs` (Unix seconds).
fn ceil_minutes(secs: i64) -> i64 {
    secs.div_euclid(60) + i64::from(secs.rem_euclid(60) != 0)
}

/// SplitMix64: a fast hash that mixes bits well.
fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Hash of a key: each part is mixed separately, neighbouring keys do not correlate.
fn hash(seed: u64, station: u32, channel: u64, knot: i64) -> u64 {
    let h = splitmix64(seed);
    let h = splitmix64(h ^ u64::from(station));
    let h = splitmix64(h ^ channel);
    splitmix64(h ^ knot.cast_unsigned())
}

/// Uniform in [0, 1).
fn unit(h: u64) -> f64 {
    (h >> 11) as f64 / (1u64 << 53) as f64
}

/// Uniform in [-1, 1).
fn signed(h: u64) -> f64 {
    2.0 * unit(h) - 1.0
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use chrono::TimeZone;
    use ventus_core::Metric;

    use super::*;

    fn provider(stations: u32) -> Synthetic {
        Synthetic::new(SyntheticConfig {
            stations,
            mix: Mix::default(),
            seed: 7,
        })
        .expect("valid config")
    }

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 7, 0, 0, 0)
            .single()
            .expect("valid time")
    }

    fn minutes(m: i64) -> TimeDelta {
        TimeDelta::minutes(m)
    }

    /// Key of a record without `fetched_at`: it differs between a poll and the archive.
    fn key(o: &Observation) -> (StationId, DateTime<Utc>) {
        (o.station.clone(), o.observed_at)
    }

    #[test]
    fn polls_return_what_the_archive_returns_later() {
        let mut p = provider(300);
        let mut polled: HashMap<(StationId, DateTime<Utc>), (Metrics, DateTime<Utc>)> =
            HashMap::new();
        // Polls once a minute with uneven seconds, as in the real loop (jitter).
        let polls: Vec<DateTime<Utc>> = (0..=90)
            .map(|k| t0() + minutes(k) + TimeDelta::seconds((k * 7) % 5))
            .collect();
        for &at in &polls {
            let batch = p.poll_at(at);
            let ids: HashSet<&StationId> = batch.stations.iter().map(|s| &s.id).collect();
            for o in batch.observations {
                assert!(ids.contains(&o.station), "station metadata comes along");
                assert!(o.observed_at <= at, "nothing from the future");
                let previous = polled.insert(key(&o), (o.metrics, at));
                assert!(previous.is_none(), "{:?} polled twice", key(&o));
            }
        }
        let last = polls[polls.len() - 1];
        let span = Span::new(t0() - WINDOW, last).expect("non-empty span");
        let archive = p.fetch_at(span, last);
        let archived: HashMap<_, _> = archive
            .observations
            .iter()
            .map(|o| (key(o), o.metrics))
            .collect();
        assert_eq!(archived.len(), polled.len());
        for (key, (metrics, _)) in &polled {
            assert_eq!(archived.get(key), Some(metrics), "{key:?}");
        }
        // There are late records, and the poll has not lost them.
        let late = polled
            .iter()
            .filter(|((_, observed), (_, at))| *at - *observed > minutes(2))
            .count();
        assert!(late > 0, "some records are published minutes late");
    }

    #[test]
    fn late_record_comes_with_a_later_poll() {
        let mut p = provider(300);
        let (i, minute) = (0..300)
            .flat_map(|i| (0..600).map(move |m| (i, t0().timestamp() / 60 + m)))
            .find(|&(i, m)| {
                p.stations[i as usize].cadence == Cadence::Minute && p.delay_secs(i, m) > 150
            })
            .expect("a late record");
        let observed = DateTime::from_timestamp(minute * 60, 0).expect("valid time");
        let delay = TimeDelta::seconds(p.delay_secs(i, minute));
        let id = p.stations[i as usize].info.id.clone();
        let has = |batch: &Batch| {
            batch
                .observations
                .iter()
                .any(|o| o.station == id && o.observed_at == observed)
        };
        assert!(!has(&p.poll_at(observed + TimeDelta::seconds(100))));
        assert!(!has(&p.poll_at(observed + delay - TimeDelta::seconds(1))));
        assert!(has(&p.poll_at(observed + delay + TimeDelta::seconds(30))));
        // The archive does not know it before publication either.
        let span = Span::new(observed, observed + minutes(1)).expect("span");
        assert!(!has(
            &p.fetch_at(span, observed + delay - TimeDelta::seconds(1))
        ));
        assert!(has(&p.fetch_at(span, observed + delay)));
    }

    #[test]
    fn mix_gives_exact_shares_and_cadences() {
        let p = provider(1000);
        let span = Span::new(t0(), t0() + minutes(60)).expect("span");
        let batch = p.fetch_at(span, t0() + minutes(120));
        let cadence: HashMap<&StationId, Cadence> =
            p.stations.iter().map(|s| (&s.info.id, s.cadence)).collect();
        let mut times: HashMap<StationId, Vec<DateTime<Utc>>> = HashMap::new();
        for o in &batch.observations {
            times
                .entry(o.station.clone())
                .or_default()
                .push(o.observed_at);
            assert_eq!(
                o.metrics.pressure_msl.is_none(),
                cadence[&o.station] == Cadence::Minute,
                "only minute reports lack sea-level pressure"
            );
        }
        assert_eq!(times.len(), 1000, "every station reports within an hour");
        assert_eq!(batch.stations.len(), 1000);
        let mut by_count: HashMap<usize, usize> = HashMap::new();
        for (id, at) in &mut times {
            at.sort();
            *by_count.entry(at.len()).or_default() += 1;
            let steps: HashSet<TimeDelta> = at.windows(2).map(|w| w[1] - w[0]).collect();
            let expected = match cadence[id] {
                Cadence::Minute => HashSet::from([minutes(1)]),
                Cadence::TenMinutes => HashSet::from([minutes(10)]),
                Cadence::Hourly => HashSet::new(),
            };
            assert_eq!(steps, expected, "{id}");
        }
        assert_eq!(by_count, HashMap::from([(60, 100), (6, 400), (1, 500)]));
        assert_eq!(times[&StationId::new("syn", "1")].len(), 60);
        assert!(
            batch
                .observations
                .iter()
                .all(|o| o.source == Source::Synthetic)
        );
        assert_eq!(p.step(), minutes(1));
    }

    #[test]
    fn values_are_plausible_and_complete() {
        let p = provider(200);
        let span = Span::new(t0(), t0() + minutes(24 * 60)).expect("span");
        let batch = p.fetch_at(span, t0() + minutes(25 * 60));
        assert!(!batch.observations.is_empty());
        for o in &batch.observations {
            for metric in Metric::ALL {
                match metric.get(&o.metrics) {
                    Some(v) => assert!(metric.is_plausible(v), "{metric:?} = {v}"),
                    None => assert_eq!(metric, Metric::PressureMsl),
                }
            }
        }
    }

    /// Over a day system rules fire at a noticeable share of the stations, but not at all of them.
    #[test]
    fn rules_fire_at_a_realistic_share_of_stations() {
        let p = provider(500);
        let span = Span::new(t0(), t0() + minutes(24 * 60)).expect("span");
        let batch = p.fetch_at(span, t0() + minutes(25 * 60));
        let mut series: HashMap<StationId, Vec<&Observation>> = HashMap::new();
        for o in &batch.observations {
            series.entry(o.station.clone()).or_default().push(o);
        }
        // Share of the stations where a rule "below/above a threshold, ends past the hysteresis"
        // both started and ended.
        let share = |metric: Metric, below: bool, threshold: f32, hysteresis: f32| {
            let fired = series.values().filter(|obs| {
                let (mut active, mut started, mut ended) = (false, false, false);
                let mut sorted: Vec<_> = obs.iter().collect();
                sorted.sort_by_key(|o| o.observed_at);
                for v in sorted.iter().filter_map(|o| metric.get(&o.metrics)) {
                    let (enter, exit) = if below {
                        (v < threshold, v >= threshold + hysteresis)
                    } else {
                        (v > threshold, v <= threshold - hysteresis)
                    };
                    if !active && enter {
                        (active, started) = (true, true);
                    } else if active && exit {
                        (active, ended) = (false, true);
                    }
                }
                started && ended
            });
            fired.count() as f64 / series.len() as f64
        };
        // Measured with this seed: 25 %, 13 %, 5 % and 23 % of the stations.
        let frost = share(Metric::Temperature, true, 0.0, 0.5);
        assert!((0.1..0.4).contains(&frost), "frost at {frost}");
        let fog = share(Metric::Visibility, true, 1000.0, 200.0);
        assert!((0.02..0.3).contains(&fog), "fog at {fog}");
        let wind = share(Metric::WindSpeed, false, 15.0, 2.0);
        assert!((0.01..0.2).contains(&wind), "strong wind at {wind}");
        let rain = share(Metric::Precipitation1h, false, 0.5, 0.5);
        assert!((0.05..0.5).contains(&rain), "rain at {rain}");
    }

    #[test]
    fn seed_decides_the_weather() {
        let span = Span::new(t0(), t0() + minutes(30)).expect("span");
        let now = t0() + minutes(60);
        let same = provider(50).fetch_at(span, now);
        assert_eq!(provider(50).fetch_at(span, now), same);
        let other = Synthetic::new(SyntheticConfig {
            stations: 50,
            mix: Mix::default(),
            seed: 8,
        })
        .expect("valid config")
        .fetch_at(span, now);
        assert_ne!(other.observations, same.observations);
    }

    #[test]
    fn step_follows_the_most_frequent_cadence() {
        let step = |mix: &str| {
            let config = SyntheticConfig {
                stations: 100,
                mix: mix.parse().expect("valid mix"),
                seed: 1,
            };
            Synthetic::new(config).expect("valid config").step()
        };
        assert_eq!(step("10,40,50"), minutes(1));
        assert_eq!(step("0,40,60"), minutes(10));
        assert_eq!(step("0,0,100"), minutes(60));
    }

    #[test]
    fn config_is_checked() {
        assert_eq!("10,40,50".parse(), Ok(Mix::default()));
        assert_eq!(
            " 0, 0 ,100".parse(),
            Ok(Mix {
                minute: 0,
                ten_minutes: 0,
                hourly: 100
            })
        );
        for bad in ["10,40", "10,40,60", "a,b,c", "10,40,50,0", "", "-10,60,50"] {
            assert!(bad.parse::<Mix>().is_err(), "{bad:?}");
        }
        let config = |stations| SyntheticConfig {
            stations,
            mix: Mix::default(),
            seed: 1,
        };
        assert!(Synthetic::new(config(0)).is_err());
        assert!(Synthetic::new(config(MAX_STATIONS + 1)).is_err());
    }

    #[test]
    fn rounding_gives_short_decimals() {
        assert_eq!(round_to(-62.657_04, 1e-4).to_string(), "-62.657");
        assert_eq!(round_to(4893.0, 10.0), 4890.0);
        assert_eq!(round_to(1.25, 0.1).to_string(), "1.3");
    }

    #[test]
    fn ceil_minutes_rounds_up_to_a_whole_minute() {
        assert_eq!(ceil_minutes(120), 2);
        assert_eq!(ceil_minutes(121), 3);
        assert_eq!(ceil_minutes(-1), 0);
        assert_eq!(ceil_minutes(-60), -1);
    }
}
