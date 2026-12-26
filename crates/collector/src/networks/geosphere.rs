//! GeoSphere (Austria): the automatic TAWES stations,
//! `https://dataset.api.hub.geosphere.at/v1/station/historical/tawes-v1-10min`.
//!
//! Time is UTC, the end of the ten-minute period; wind is the mean over it. The data is automatic,
//! unchecked, without quality flags. It answers only by a list of stations, in one request for the
//! whole network; it accepts a closed station, but a number it does not know makes it reject the
//! whole request.
//!
//! The limit is 5 requests per second and 240 per hour.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationId, StationInfo};

use super::readings::Station;
use super::{Http, Readings, station_codes};
use crate::{ProviderError, Span};

const DATASET: &str = "v1/station/historical/tawes-v1-10min";
const PARAMETERS: &str = "TL,TP,RF,FF,DD,P,PRED,RR";
/// From 900 m the "reduced" pressure is not at sea level but at the 850 or 700 hPa level (measured
/// on 24 Dec 2026), and some of these values pass for a possible pressure at sea level. A real one
/// is never below this.
const MIN_PRESSURE_MSL: f64 = 920.0;

pub(super) async fn read(
    http: &Http,
    stations: &HashMap<StationId, StationInfo>,
    span: Span,
) -> Result<Readings, ProviderError> {
    let codes = station_codes(Source::GeoSphere, stations);
    if codes.is_empty() {
        return Ok(Readings::new(Source::GeoSphere));
    }
    let time = |t: DateTime<Utc>| t.format("%Y-%m-%dT%H:%M").to_string();
    let mut url = http.url(DATASET)?;
    url.query_pairs_mut()
        .append_pair("parameters", PARAMETERS)
        .append_pair("station_ids", &codes.join(","))
        .append_pair("start", &time(span.from))
        .append_pair("end", &time(span.to));
    parse(&http.get(url).await?)
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    let url = http.url(&format!("{DATASET}/metadata"))?;
    Ok(parse_stations(&http.get(url).await?)?)
}

#[derive(Deserialize)]
struct Answer<'a> {
    timestamps: Vec<String>,
    #[serde(borrow)]
    features: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Feature {
    properties: Properties,
}

#[derive(Deserialize)]
struct Properties {
    station: String,
    parameters: HashMap<String, Series>,
}

#[derive(Deserialize)]
struct Series {
    /// One value for each time of the response.
    data: Vec<Option<f64>>,
}

pub fn parse(body: &[u8]) -> Result<Readings, ProviderError> {
    let answer: Answer = serde_json::from_slice(body)?;
    let mut times = Vec::with_capacity(answer.timestamps.len());
    for time in &answer.timestamps {
        // Without seconds: `2026-12-24T13:10+00:00`.
        let parsed = DateTime::parse_from_str(time, "%Y-%m-%dT%H:%M%:z")
            .map_err(|e| ProviderError::Format(format!("time {time:?}: {e}")))?;
        times.push(parsed.to_utc());
    }
    let mut readings = Readings::new(Source::GeoSphere);
    for feature in answer.features {
        let Ok(feature) = serde_json::from_str::<Feature>(feature.get()) else {
            readings.malformed += 1;
            continue;
        };
        let Properties {
            station,
            parameters,
        } = feature.properties;
        // If the number of values does not match, it is unknown which times they belong to.
        if parameters.values().any(|s| s.data.len() != times.len()) {
            readings.malformed += 1;
            continue;
        }
        let Some(station) = readings.listed(&station) else {
            continue;
        };
        let series = |name: &str| {
            let data = parameters.get(name).map_or(&[][..], |s| &s.data);
            data.iter()
                .zip(&times)
                .filter_map(|(value, at)| Some((*at, (*value)?)))
        };
        for (metric, name, unit) in [
            (Metric::Temperature, "TL", "°C"),
            (Metric::DewPoint, "TP", "°C"),
            (Metric::RelativeHumidity, "RF", "%"),
            (Metric::WindSpeed, "FF", "m/s"),
            (Metric::WindDirection, "DD", "°"),
            (Metric::PressureStation, "P", "hPa"),
        ] {
            for (at, value) in series(name) {
                readings.set(&station, at, metric, value, unit);
            }
        }
        for (at, value) in series("PRED").filter(|(_, value)| *value >= MIN_PRESSURE_MSL) {
            readings.set(&station, at, Metric::PressureMsl, value, "hPa");
        }
        for (at, mm) in series("RR") {
            readings.rain(&station, at, mm);
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct Metadata<'a> {
    #[serde(borrow)]
    stations: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Place {
    id: String,
    name: String,
    lat: f64,
    lon: f64,
    altitude: Option<f64>,
    is_active: bool,
}

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let answer: Metadata = serde_json::from_slice(body)?;
    let stations = answer.stations.into_iter().filter_map(|record| {
        let place: Place = serde_json::from_str(record.get()).ok()?;
        if !place.is_active {
            return None;
        }
        Station {
            code: &place.id,
            name: &place.name,
            lat: place.lat,
            lon: place.lon,
            elevation: place.altitude,
            // Five-digit numbers are WMO indexes, seven-digit ones are the service's own.
            wmo: Some(&place.id),
        }
        .info(Source::GeoSphere)
    });
    Ok(stations.collect())
}
