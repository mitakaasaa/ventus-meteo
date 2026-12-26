//! Department of Meteorology (Cyprus): the latest values of the automatic stations in one XML,
//! `https://www.dom.org.cy/AWS/OpenData/CyDoM.xml`.
//!
//! Time is local, with summer time (checked against copies of the file in a web archive: in July
//! 17:20 with Last-Modified 14:25 UTC). Wind at 10 m is in knots, at 2 m in m/s: we do not take the
//! latter.

use std::collections::HashMap;

use chrono::{DateTime, NaiveDateTime, Utc};
use ventus_core::{Metric, Source, StationId};

use super::readings::{Station, child_text, parse_xml};
use super::time::eu_local_to_utc;
use super::{Http, Readings};
use crate::ProviderError;

const FILE: &str = "AWS/OpenData/CyDoM.xml";
/// Offset from UTC in winter, hours.
const WINTER: i64 = 2;
const RAIN: &str = "Accumulated Rainfall (10 min.)";

const METRICS: [(&str, Metric); 6] = [
    ("Air Temperature (1.2m)", Metric::Temperature),
    ("Relative Humidity (1.2m)", Metric::RelativeHumidity),
    ("Wind Speed (10m)", Metric::WindSpeed),
    ("Wind Direction (10m)", Metric::WindDirection),
    (
        "Atmospheric Pressure (Station Level)",
        Metric::PressureStation,
    ),
    ("Atmospheric Pressure (Mean Sea Level)", Metric::PressureMsl),
];

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let body = http.get(http.url(FILE)?).await?;
    parse(&String::from_utf8_lossy(&body), Utc::now())
}

/// `now` is needed for the hour that comes twice in autumn.
pub fn parse(xml: &str, now: DateTime<Utc>) -> Result<Readings, ProviderError> {
    let document = parse_xml(xml)?;
    let mut readings = Readings::new(Source::CyDom);
    let nodes = |name: &'static str| {
        let all = document.descendants();
        all.filter(move |n| n.has_tag_name(name))
    };
    let mut stations: HashMap<&str, StationId> = HashMap::new();
    for node in nodes("station") {
        let Some(code) = child_text(node, "station_code") else {
            readings.malformed += 1;
            continue;
        };
        let degrees = |name: &str| child_text(node, name).and_then(|v| v.parse().ok());
        let station = Station {
            code,
            name: code,
            lat: degrees("station_latitude").unwrap_or(f64::NAN),
            lon: degrees("station_longitude").unwrap_or(f64::NAN),
            ..Station::default()
        };
        if let Some(id) = readings.station(&station) {
            stations.insert(code, id);
        }
    }
    for node in nodes("observations") {
        let station = child_text(node, "station_code").and_then(|code| stations.get(code));
        let at = child_text(node, "date_time")
            .and_then(|t| t.strip_suffix("(Local Time)"))
            .and_then(|t| NaiveDateTime::parse_from_str(t.trim(), "%Y-%m-%d %H:%M").ok())
            .and_then(|local| eu_local_to_utc(local, WINTER, now));
        let (Some(station), Some(at)) = (station, at) else {
            readings.malformed += 1;
            continue;
        };
        for value in node.children().filter(|n| n.has_tag_name("observation")) {
            let text = |name: &str| child_text(value, name);
            let (Some(name), Some(unit)) = (text("observation_name"), text("observation_unit"))
            else {
                continue;
            };
            let Some(value) = text("observation_value").and_then(|v| v.parse::<f64>().ok()) else {
                continue;
            };
            if name == RAIN && unit == "mm" {
                readings.rain(station, at, value);
            } else if let Some((_, metric)) = METRICS.iter().find(|(n, _)| *n == name) {
                readings.set(station, at, *metric, value, si_unit(unit));
            }
        }
    }
    Ok(readings)
}

/// Units as `to_si` knows them; an unknown one stays as it is, and the value is dropped.
fn si_unit(unit: &str) -> &str {
    match unit {
        // The typo is in the source.
        "Celcius" | "Celsius" => "°C",
        "Knots" => "knots",
        "Degrees" => "degrees",
        unit => unit,
    }
}
