//! DHMZ (Croatia): the latest values of the stations in one XML,
//! `https://vrijeme.hr/hrvatska_n.xml`.
//!
//! There is one time for the whole file, a local one with summer time (checked against copies of
//! the file in a web archive: in August the measurement time is 19 with Last-Modified 17:09 UTC).
//! There is no precipitation and there are no station numbers either: the id is made of the name.
//! Humidity 0 is a placeholder at stations without a sensor.

use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta, Utc};
use ventus_core::{Metric, Source};

use super::readings::{Station, child_text, compass, parse_xml, slug};
use super::time::eu_local_to_utc;
use super::{Http, Readings};
use crate::ProviderError;

/// Offset from UTC in winter, hours.
const WINTER: i64 = 1;
/// Values come no earlier than this after their measurement time: until then the file has the
/// previous ones. This matters once a year, in the hour that comes twice in autumn.
const PUBLISHED_AFTER: TimeDelta = TimeDelta::minutes(5);

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let body = http.get(http.url("hrvatska_n.xml")?).await?;
    parse(&String::from_utf8_lossy(&body), Utc::now())
}

/// `now` is needed for the hour that comes twice in autumn.
pub fn parse(xml: &str, now: DateTime<Utc>) -> Result<Readings, ProviderError> {
    let document = parse_xml(xml)?;
    let nodes = |name: &'static str| document.descendants().filter(move |n| n.has_tag_name(name));
    let at = nodes("DatumTermin")
        .next()
        .and_then(|node| {
            let date = NaiveDate::parse_from_str(child_text(node, "Datum")?, "%d.%m.%Y").ok()?;
            let hour: u8 = child_text(node, "Termin")?.parse().ok()?;
            // How midnight is written, 0 or 24, is unknown: both will do.
            let hour = TimeDelta::hours(hour.into());
            let local = date.and_time(NaiveTime::MIN) + hour;
            eu_local_to_utc(local, WINTER, now - PUBLISHED_AFTER)
        })
        .ok_or_else(|| ProviderError::Format("no observation time".to_owned()))?;

    let mut readings = Readings::new(Source::Dhmz);
    for node in nodes("Grad") {
        let values = node.children().find(|n| n.has_tag_name("Podatci"));
        let (Some(name), Some(values)) = (child_text(node, "GradIme"), values) else {
            readings.malformed += 1;
            continue;
        };
        let degrees = |name: &str| child_text(node, name).and_then(|v| v.parse().ok());
        let station = Station {
            code: &slug(name),
            name,
            lat: degrees("Lat").unwrap_or(f64::NAN),
            lon: degrees("Lon").unwrap_or(f64::NAN),
            ..Station::default()
        };
        let Some(station) = readings.station(&station) else {
            continue;
        };
        // A missing value is `-`.
        let number = |name: &str| child_text(values, name).and_then(|v| v.parse::<f64>().ok());
        if let Some(value) = number("Temp") {
            readings.set(&station, at, Metric::Temperature, value, "°C");
        }
        if let Some(value) = number("Vlaga") {
            readings.set(&station, at, Metric::RelativeHumidity, value, "%");
        }
        if let Some(value) = number("VjetarBrzina") {
            readings.set(&station, at, Metric::WindSpeed, value, "m/s");
        }
        if let Some(value) = child_text(values, "VjetarSmjer").and_then(compass) {
            readings.set(&station, at, Metric::WindDirection, value, "°");
        }
        // At high stations pressure is not reduced to sea level and is marked with an asterisk.
        if let Some(text) = child_text(values, "Tlak") {
            let (text, metric) = match text.strip_suffix('*') {
                Some(text) => (text, Metric::PressureStation),
                None => (text, Metric::PressureMsl),
            };
            if let Ok(value) = text.trim().parse() {
                readings.set(&station, at, metric, value, "hPa");
            }
        }
    }
    Ok(readings)
}
