//! MeteoSwiss (Switzerland): the latest values of the automatic stations in one CSV,
//! `https://data.geo.admin.ch/ch.meteoschweiz.messwerte-aktuell/`.
//!
//! Two files: full stations and a network of rain gauges that has only precipitation. Time is UTC,
//! the end of the ten-minute period. Coordinates are in the directory. There is an archive, but
//! with a file per station and only since the beginning of the day, so there is no catching up.

use std::collections::HashMap;

use chrono::NaiveDateTime;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::Station;
use super::{Http, Readings};
use crate::ProviderError;

const FULL: &str = "ch.meteoschweiz.messwerte-aktuell/VQHA80.csv";
const RAIN_GAUGES: &str = "ch.meteoschweiz.messwerte-aktuell/VQHA98.csv";
const STATIONS: &str =
    "ch.meteoschweiz.messnetz-automatisch/ch.meteoschweiz.messnetz-automatisch_en.csv";
const RAIN: &str = "rre150z0";

/// MeteoSwiss parameter codes: `s0` is a value at the measurement time, `z0` one over 10 minutes.
const METRICS: [(&str, Metric, &str); 7] = [
    ("tre200s0", Metric::Temperature, "°C"),
    ("tde200s0", Metric::DewPoint, "°C"),
    ("ure200s0", Metric::RelativeHumidity, "%"),
    ("fu3010z0", Metric::WindSpeed, "km/h"),
    ("dkl010z0", Metric::WindDirection, "°"),
    ("prestas0", Metric::PressureStation, "hPa"),
    ("pp0qffs0", Metric::PressureMsl, "hPa"),
];

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let mut readings = file(http, FULL).await?;
    // There is no archive: the full stations must not be lost because of the rain gauges.
    match file(http, RAIN_GAUGES).await {
        Ok(rain) => readings.merge(rain),
        Err(error) => {
            tracing::warn!(provider = "meteoswiss", %error, "no data from the rain gauges");
        }
    }
    Ok(readings)
}

async fn file(http: &Http, path: &str) -> Result<Readings, ProviderError> {
    let body = http.get(http.url(path)?).await?;
    parse(&String::from_utf8_lossy(&body))
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    parse_stations(&http.get(http.url(STATIONS)?).await?)
}

pub fn parse(csv: &str) -> Result<Readings, ProviderError> {
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().unwrap_or_default().trim().split(';').collect();
    if header.len() < 3 || header.get(1) != Some(&"Date") {
        return Err(ProviderError::Format("unexpected header".to_owned()));
    }
    let mut readings = Readings::new(Source::MeteoSwiss);
    for line in lines.map(str::trim).filter(|line| !line.is_empty()) {
        let fields: Vec<&str> = line.split(';').collect();
        let time = fields
            .get(1)
            .and_then(|t| NaiveDateTime::parse_from_str(t, "%Y%m%d%H%M").ok());
        let (Some(time), true) = (time, fields.len() == header.len()) else {
            readings.malformed += 1;
            continue;
        };
        let Some(station) = readings.listed(fields[0]) else {
            continue;
        };
        let at = time.and_utc();
        for (name, value) in header.iter().zip(&fields).skip(2) {
            // No value is `-`.
            let Ok(value) = value.parse::<f64>() else {
                continue;
            };
            if *name == RAIN {
                readings.rain(&station, at, value);
            } else if let Some((_, metric, unit)) = METRICS.iter().find(|(n, ..)| n == name) {
                readings.set(&station, at, *metric, value, unit);
            }
        }
    }
    Ok(readings)
}

/// The directory: CSV in ISO 8859-1 with notes at the end.
pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, ProviderError> {
    let text: String = body.iter().copied().map(char::from).collect();
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default().split(';');
    let columns: HashMap<&str, usize> = header.enumerate().map(|(i, h)| (unquote(h), i)).collect();
    let column = |name: &str| {
        columns
            .get(name)
            .copied()
            .ok_or_else(|| ProviderError::Format(format!("no column {name} in the station list")))
    };
    let (name, code) = (column("Station")?, column("Abbr.")?);
    let (lat, lon) = (column("Latitude")?, column("Longitude")?);
    let wigos = column("WIGOS-ID")?;
    let height = column("Station height m a. sea level")?;
    let stations = lines.filter_map(|line| {
        let fields: Vec<&str> = line.split(';').map(unquote).collect();
        if fields.len() != columns.len() {
            return None;
        }
        Station {
            code: fields[code],
            name: fields[name],
            lat: fields[lat].parse().ok()?,
            lon: fields[lon].parse().ok()?,
            elevation: fields[height].parse().ok(),
            wmo: Some(fields[wigos]),
        }
        .info(Source::MeteoSwiss)
    });
    Ok(stations.collect())
}

fn unquote(field: &str) -> &str {
    field.trim().trim_matches('"')
}
