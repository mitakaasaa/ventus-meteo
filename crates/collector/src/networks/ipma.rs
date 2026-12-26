//! IPMA (Portugal): a day of hourly values of all stations in one JSON,
//! `https://api.ipma.pt/open-data/observation/meteorology/stations/`.
//!
//! Temperature, humidity and pressure are **means over the hour** that ends at the measurement
//! time: this is what the documentation says, and a comparison with METAR confirms it (the closest
//! is the airport temperature half an hour before that time). IPMA gives no values for the moment
//! itself. Time is UTC, a missing value is −99, the wind direction is one of eight compass points.
//! Coordinates are in the directory.

use std::collections::HashMap;

use chrono::NaiveDateTime;
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::{Station, number};
use super::{Http, Readings};
use crate::{ProviderError, Span};

const OBSERVATIONS: &str = "open-data/observation/meteorology/stations/observations.json";
const STATIONS: &str = "open-data/observation/meteorology/stations/stations.json";
const MISSING: f64 = -99.0;

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    Ok(parse(&http.get(http.url(OBSERVATIONS)?).await?, span)?)
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    Ok(parse_stations(&http.get(http.url(STATIONS)?).await?)?)
}

#[derive(Deserialize)]
struct Values {
    #[serde(default, deserialize_with = "number")]
    temperatura: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    humidade: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    pressao: Option<f64>,
    #[serde(rename = "intensidadeVento", default, deserialize_with = "number")]
    wind_speed: Option<f64>,
    /// 0 means no direction, 1 and 9 are north, then clockwise in steps of 45°.
    #[serde(rename = "idDireccVento", default, deserialize_with = "number")]
    wind_direction: Option<f64>,
    #[serde(rename = "precAcumulada", default, deserialize_with = "number")]
    rain: Option<f64>,
}

/// A file always covers a day: the excess is cut off before parsing.
pub fn parse(body: &[u8], span: Span) -> Result<Readings, serde_json::Error> {
    let hours: HashMap<String, &RawValue> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Ipma);
    for (time, stations) in hours {
        let time = NaiveDateTime::parse_from_str(&time, "%Y-%m-%dT%H:%M");
        let Ok(at) = time.map(|t| t.and_utc()) else {
            readings.malformed += 1;
            continue;
        };
        if at < span.from || at >= span.to {
            continue;
        }
        let Ok(stations) = serde_json::from_str::<HashMap<String, &RawValue>>(stations.get())
        else {
            readings.malformed += 1;
            continue;
        };
        for (code, values) in stations {
            // `null`: the station sent nothing for this hour.
            let Ok(values) = serde_json::from_str::<Option<Values>>(values.get()) else {
                readings.malformed += 1;
                continue;
            };
            let Some((values, station)) = values.zip(readings.listed(&code)) else {
                continue;
            };
            let direction = values.wind_direction.filter(|d| (1.0..=9.0).contains(d));
            for (metric, value, unit) in [
                (Metric::Temperature, values.temperatura, "°C"),
                (Metric::RelativeHumidity, values.humidade, "%"),
                (Metric::PressureMsl, values.pressao, "hPa"),
                (Metric::WindSpeed, values.wind_speed, "m/s"),
                (
                    Metric::WindDirection,
                    direction.map(|d| (d - 1.0) % 8.0 * 45.0),
                    "°",
                ),
                (Metric::Precipitation1h, values.rain, "mm"),
            ] {
                if let Some(value) = value.filter(|v| *v != MISSING) {
                    readings.set(&station, at, metric, value, unit);
                }
            }
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct Feature {
    geometry: Geometry,
    properties: Properties,
}

#[derive(Deserialize)]
struct Geometry {
    /// Longitude, latitude.
    coordinates: [f64; 2],
}

#[derive(Deserialize)]
struct Properties {
    #[serde(rename = "idEstacao")]
    id: u64,
    #[serde(rename = "localEstacao")]
    name: String,
}

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let features: Vec<&RawValue> = serde_json::from_slice(body)?;
    let stations = features.into_iter().filter_map(|feature| {
        let feature: Feature = serde_json::from_str(feature.get()).ok()?;
        let [lon, lat] = feature.geometry.coordinates;
        let station = Station {
            code: &feature.properties.id.to_string(),
            name: &feature.properties.name,
            lat,
            lon,
            ..Station::default()
        };
        station.info(Source::Ipma)
    });
    Ok(stations.collect())
}
