//! SYNOP reports in BUFR: from the stream of message elements to the values of a station.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use ventus_core::{Metric, Metrics};

use super::stations::{Key, Place, Stations};
use crate::bufr::{BufrError, Message, Tables, Value, messages};
use crate::values::convert;

/// One report: station, measurement time and values.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    pub station: Key,
    pub observed_at: DateTime<Utc>,
    pub metrics: Metrics,
    /// 10-minute precipitation: six in a row give the hourly sum.
    pub rain_10min: Option<f32>,
}

/// A file of reports. Stations that do not belong to us do not get into it.
#[derive(Debug, Default)]
pub struct File {
    pub reports: Vec<Report>,
    /// Messages (or lines of text) that could not be parsed.
    pub malformed: usize,
    pub dropped_values: usize,
    /// Reports of stations outside Europe and of those whose location is unknown.
    pub foreign: usize,
    /// The last message breaks off: the file is probably still being written.
    pub truncated: bool,
}

/// Parses a BUFR file. An invalid message is skipped, the others stay.
pub fn parse_bufr(bytes: &[u8], tables: &Tables, stations: &mut Stations) -> File {
    let mut file = File::default();
    for message in messages(bytes) {
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                file.malformed += 1;
                file.truncated = error == BufrError::Truncated;
                continue;
            }
        };
        file.truncated = false;
        // 0 is surface stations; 1 is ships and buoys.
        if message.category != 0 {
            continue;
        }
        if let Err(error) = add(&message, tables, stations, &mut file) {
            tracing::debug!(origin = ?message.origin, %error, "synop message is malformed");
            file.malformed += 1;
        }
    }
    file
}

fn add(
    message: &Message,
    tables: &Tables,
    stations: &mut Stations,
    file: &mut File,
) -> Result<(), BufrError> {
    // By its header a message has up to 65,535 subsets, so we do not reserve space in advance.
    let mut drafts: Vec<Draft> = Vec::new();
    message.decode(tables, |subset, descriptor, value| {
        if drafts.len() <= subset {
            drafts.resize_with(subset + 1, Draft::default);
        }
        drafts[subset].add(descriptor, &value);
    })?;
    for draft in drafts {
        file.dropped_values += draft.dropped;
        let (Some(station), Some(observed_at)) = (draft.key(), draft.time()) else {
            continue;
        };
        if draft.metrics.is_empty() && draft.rain_10min.is_none() {
            continue;
        }
        if !stations.learn(&station, &draft.place) {
            file.foreign += 1;
        } else {
            file.reports.push(Report {
                station,
                observed_at,
                metrics: draft.metrics,
                rain_10min: draft.rain_10min,
            });
        }
    }
    Ok(())
}

/// A report that is still being assembled. The same quantity occurs in a template several times
/// (near the ground, over another period); the first suitable one is the main one.
#[derive(Debug, Default)]
struct Draft {
    block: Option<u32>,
    number: Option<u32>,
    /// Parts of a WIGOS identifier: series, issuer, issue number, local part.
    wigos: [Option<u32>; 3],
    wigos_local: Option<String>,
    /// Year, month, day, hour, minute.
    time: [Option<u32>; 5],
    place: Place,
    /// Height of the sensor above ground, m: in effect until it changes.
    sensor_height: Option<f64>,
    /// The period that the next value refers to, min.
    period: Option<i64>,
    metrics: Metrics,
    rain_10min: Option<f32>,
    dropped: usize,
}

impl Draft {
    fn add(&mut self, descriptor: u32, value: &Value) {
        let number = value.number();
        let whole = || {
            let whole = number.filter(|n| (0.0..=f64::from(u32::MAX)).contains(n));
            whole.map(|n| n as u32)
        };
        match descriptor {
            1_001 => first(&mut self.block, whole()),
            1_002 => first(&mut self.number, whole()),
            1_125..=1_127 => first(&mut self.wigos[descriptor as usize - 1_125], whole()),
            1_128 => first(&mut self.wigos_local, value.text().map(str::to_owned)),
            1_015 | 1_018 | 1_019 => {
                first(&mut self.place.name, value.text().map(str::to_owned));
            }
            4_001..=4_005 => first(&mut self.time[descriptor as usize - 4_001], whole()),
            5_001 | 5_002 => first(&mut self.place.lat, number),
            6_001 | 6_002 => first(&mut self.place.lon, number),
            7_030 => first(&mut self.place.elevation, number.map(|n| n as f32)),
            7_032 => self.sensor_height = number,
            4_024 => self.period = number.map(|hours| (hours * 60.0) as i64),
            4_025 => self.period = number.map(|minutes| minutes as i64),
            // Time increments in local parts of a template: the previous period does not apply to
            // them.
            4_015 | 4_065 => self.period = None,

            12_101 | 12_001 if self.at_screen() => self.set(Metric::Temperature, number, "K"),
            12_103 | 12_003 if self.at_screen() => self.set(Metric::DewPoint, number, "K"),
            13_003 | 13_009 if self.at_screen() => self.set(Metric::RelativeHumidity, number, "%"),
            10_004 => self.set(Metric::PressureStation, number, "Pa"),
            10_051 => self.set(Metric::PressureMsl, number, "Pa"),
            20_001 => self.set(Metric::Visibility, number, "m"),
            11_001 if self.at_mast() => self.set(Metric::WindDirection, number, "°"),
            11_002 if self.at_mast() => self.set(Metric::WindSpeed, number, "m/s"),
            13_019 => self.set(Metric::Precipitation1h, number, "mm"),
            13_011 => match self.period {
                Some(-60) => self.set(Metric::Precipitation1h, number, "mm"),
                Some(-10) => {
                    let rain = number.and_then(|n| convert(Metric::Precipitation1h, n, "mm"));
                    first(&mut self.rain_10min, rain);
                }
                _ => {}
            },
            _ => {}
        }
    }

    /// A sensor at the height of a weather shelter: anything lower is the temperature near the
    /// ground.
    fn at_screen(&self) -> bool {
        self.sensor_height.is_none_or(|h| (1.0..=3.0).contains(&h))
    }

    /// Wind is measured at 10 m, but some masts are higher or slightly lower.
    fn at_mast(&self) -> bool {
        self.sensor_height.is_none_or(|h| h >= 5.0)
    }

    fn set(&mut self, metric: Metric, raw: Option<f64>, unit: &str) {
        let slot = metric.slot(&mut self.metrics);
        if let (None, Some(raw)) = (&slot, raw) {
            *slot = convert(metric, raw, unit);
            self.dropped += usize::from(slot.is_none());
        }
    }

    fn key(&self) -> Option<Key> {
        if let (Some(block), Some(number)) = (self.block, self.number) {
            return ((1..=99).contains(&block) && (1..=999).contains(&number))
                .then_some(Key::Wmo(block * 1_000 + number));
        }
        let [Some(series), Some(issuer), Some(issue)] = self.wigos else {
            return None;
        };
        let local = self.wigos_local.as_deref()?;
        // A WMO index written as a WIGOS identifier.
        if (series, issuer) == (0, 20_000)
            && local.len() == 5
            && let Ok(number) = local.parse()
        {
            return Some(Key::Wmo(number));
        }
        Some(Key::Wigos(format!("{series}-{issuer}-{issue}-{local}")))
    }

    fn time(&self) -> Option<DateTime<Utc>> {
        let [Some(year), Some(month), Some(day), Some(hour), minute] = self.time else {
            return None;
        };
        let midnight = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month, day)?
            .and_hms_opt(0, 0, 0)?
            .and_utc();
        // Midnight is sometimes written as 24 h.
        let minutes = i64::from(hour) * 60 + i64::from(minute.unwrap_or(0));
        (minutes <= 24 * 60).then(|| midnight + TimeDelta::minutes(minutes))
    }
}

fn first<T>(slot: &mut Option<T>, value: Option<T>) {
    if slot.is_none() {
        *slot = value;
    }
}
