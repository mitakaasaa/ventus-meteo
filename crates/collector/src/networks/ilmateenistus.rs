//! The Estonian weather service: the latest values of all stations in one XML,
//! `https://www.ilmateenistus.ee/ilma_andmed/xml/observations.php`.
//!
//! **The file has no measurement times**, `timestamp` is the moment of the request. So we work the
//! time out ourselves, for each station separately ([`Clock`]). What is known (sampled every minute
//! on 22 Dec 2026; copies of the file from a web archive were compared with the ten-minute archive
//! of the service: the file of 03:58:52 has the values of 03:50 at all 24 stations, that of
//! 06:06:08 those of 06:00, that of 10:30:07 those of 10:20):
//! - stations with wind are updated every 10 minutes, 1–3 minutes after the measurement time, the
//!   others once an hour;
//! - at the beginning of an hour the file is updated in parts for almost 9 minutes: new and
//!   previous values stand side by side.
//!
//! So the measurement time is the ten-minute period in which the values of the station **changed**.
//! If they did not change, the time is a new one too, but only when the update has certainly ended
//! and for no more than six periods in a row: after that the station counts as stuck.
//!
//! Precipitation is for the last full hour, at all stations.

use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Timelike, Utc};
use roxmltree::Node;
use ventus_core::{Metric, Source, StationId};

use super::readings::{Station, child_text, parse_xml, slug};
use super::{Http, Readings};
use crate::ProviderError;

const FILE: &str = "ilma_andmed/xml/observations.php";
/// By this minute of a ten-minute period the update has ended; at the beginning of an hour, by
/// [`HOUR_DONE`].
const TEN_MINUTES_DONE: u32 = 4;
const HOUR_DONE: u32 = 9;
/// From this minute on, the precipitation in the file is certainly for the hour that ended in its
/// hour.
const RAIN_DONE: u32 = 20;
/// With a longer break between requests it is unknown in which ten-minute period the values
/// changed.
const MAX_GAP: TimeDelta = TimeDelta::minutes(2);

const METRICS: [(&str, Metric, &str); 6] = [
    ("airtemperature", Metric::Temperature, "°C"),
    ("relativehumidity", Metric::RelativeHumidity, "%"),
    ("windspeed", Metric::WindSpeed, "m/s"),
    ("winddirection", Metric::WindDirection, "°"),
    ("airpressure", Metric::PressureMsl, "hPa"),
    ("visibility", Metric::Visibility, "km"),
];
/// Place of wind in [`METRICS`]: it shows that a station is a ten-minute one.
const WIND: usize = 2;

type Values = [Option<f64>; METRICS.len()];

/// Measurement times of the values by station: remembers the previous file.
#[derive(Debug, Default)]
pub struct Clock {
    asked: Option<DateTime<Utc>>,
    seen: HashMap<StationId, Seen>,
}

#[derive(Debug, Clone, Copy)]
struct Seen {
    values: Values,
    /// When the values changed (or were first met).
    changed: DateTime<Utc>,
    /// Their measurement time; `None`: unknown, the file may not have been updated yet.
    at: Option<DateTime<Utc>>,
}

impl Clock {
    pub(super) async fn read(&mut self, http: &Http) -> Result<Readings, ProviderError> {
        let body = http.get(http.url(FILE)?).await?;
        self.accept(&String::from_utf8_lossy(&body))
    }

    /// Values of the file with their times. Stations whose time is unknown are skipped.
    pub fn accept(&mut self, xml: &str) -> Result<Readings, ProviderError> {
        let document = parse_xml(xml)?;
        let root = document.root_element();
        let now = root
            .attribute("timestamp")
            .and_then(|t| DateTime::from_timestamp(t.parse().ok()?, 0))
            .ok_or_else(|| ProviderError::Format("no timestamp in observations".to_owned()))?;
        let followed = self
            .asked
            .is_some_and(|last| now >= last && now - last <= MAX_GAP);
        let before = std::mem::take(&mut self.seen);
        self.asked = Some(now);

        let mut readings = Readings::new(Source::Ilmateenistus);
        for record in root.children().filter(|n| n.has_tag_name("station")) {
            let number = |name: &str| child_text(record, name).and_then(|v| v.parse::<f64>().ok());
            let values: Values = METRICS.map(|(name, ..)| number(name));
            let rain = number("precipitations");
            // A third of the stations have water level and temperature: not our metrics.
            if rain.is_none() && values.iter().all(Option::is_none) {
                continue;
            }
            let Some(station) = station(&mut readings, record) else {
                continue;
            };
            // A namesake: there is no way to tell whose values are whose, so the first one stays.
            if self.seen.contains_key(&station) {
                readings.malformed += 1;
                continue;
            }
            let previous = before.get(&station).copied();
            let seen = Seen::next(previous, values, now, followed);
            if let Some(at) = seen.at {
                for ((_, metric, unit), value) in METRICS.into_iter().zip(values) {
                    if let Some(value) = value {
                        readings.set(&station, at, metric, value, unit);
                    }
                }
            } else {
                readings.pending += 1;
            }
            if let (Some(mm), true) = (rain, now.minute() >= RAIN_DONE) {
                let hour = floor(now, 60);
                readings.set(&station, hour, Metric::Precipitation1h, mm, "mm");
            }
            self.seen.insert(station, seen);
        }
        Ok(readings)
    }
}

impl Seen {
    /// `followed`: the previous file was just before, so the change happened between them.
    fn next(previous: Option<Self>, values: Values, now: DateTime<Utc>, followed: bool) -> Self {
        let period = if values[WIND].is_some() { 10 } else { 60 };
        let done = match (period, now.minute()) {
            (60, minute) | (_, minute @ 0..=9) => minute >= HOUR_DONE,
            (_, minute) => minute % 10 >= TEN_MINUTES_DONE,
        };
        let settled = done.then(|| floor(now, period));
        match previous {
            Some(last) if last.values == values => {
                let stuck = now - last.changed > TimeDelta::minutes(period * 6);
                let at = if stuck { last.at } else { last.at.max(settled) };
                Self { at, ..last }
            }
            Some(_) if followed => Self {
                values,
                changed: now,
                at: Some(floor(now, 10)),
            },
            _ => Self {
                values,
                changed: now,
                at: settled,
            },
        }
    }
}

/// Start of the interval of `minutes` minutes that `at` falls into.
fn floor(at: DateTime<Utc>, minutes: i64) -> DateTime<Utc> {
    at - TimeDelta::seconds(at.timestamp().rem_euclid(minutes * 60))
}

fn station(readings: &mut Readings, record: Node<'_, '_>) -> Option<StationId> {
    let degrees = |name: &str| child_text(record, name).and_then(|v| v.parse().ok());
    let name = child_text(record, "name").unwrap_or_default();
    readings.station(&Station {
        // Not all have a WMO index, but every station has a name.
        code: &slug(name),
        name,
        lat: degrees("latitude").unwrap_or(f64::NAN),
        lon: degrees("longitude").unwrap_or(f64::NAN),
        elevation: None,
        // Numbers outside the Estonian block are the service's own, not WMO ones.
        wmo: child_text(record, "wmocode").filter(|code| code.starts_with("26")),
    })
}
