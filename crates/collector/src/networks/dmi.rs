//! DMI (Denmark with the Faroe Islands and Greenland): metObs, OGC API Features,
//! `https://opendataapi.dmi.dk/v2/metObs/`.
//!
//! One record is one value. Hourly precipitation comes only at HH:00, in between it is summed from
//! ten-minute values; −0.1 is a trace.

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::Station;
use super::{Http, Readings};
use crate::{ProviderError, Span};

/// No more records than this in a response: 4 hours of the network are ~32 thousand.
const LIMIT: usize = 200_000;

const METRICS: [(&str, Metric, &str); 9] = [
    ("temp_dry", Metric::Temperature, "°C"),
    ("temp_dew", Metric::DewPoint, "°C"),
    ("humidity", Metric::RelativeHumidity, "%"),
    ("wind_speed", Metric::WindSpeed, "m/s"),
    ("wind_dir", Metric::WindDirection, "°"),
    ("pressure", Metric::PressureStation, "hPa"),
    ("pressure_at_sea", Metric::PressureMsl, "hPa"),
    ("visibility", Metric::Visibility, "m"),
    ("precip_past1h", Metric::Precipitation1h, "mm"),
];
const RAIN: &str = "precip_past10min";

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    let time = |t: DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
    // Both boundaries are inclusive in the API.
    let period = format!(
        "{}/{}",
        time(span.from),
        time(span.to - TimeDelta::seconds(1))
    );
    let mut url = http.url("collections/observation/items")?;
    url.query_pairs_mut()
        .append_pair("datetime", &period)
        .append_pair("limit", &LIMIT.to_string());
    parse(&http.get(url).await?)
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    let mut url = http.url("collections/station/items")?;
    url.query_pairs_mut().append_pair("limit", "100000");
    Ok(parse_stations(&http.get(url).await?)?)
}

#[derive(Deserialize)]
struct Collection<'a> {
    #[serde(borrow)]
    features: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Feature<P> {
    properties: P,
    geometry: Option<Geometry>,
}

#[derive(Deserialize)]
struct Geometry {
    coordinates: Vec<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Value {
    parameter_id: String,
    station_id: String,
    observed: DateTime<Utc>,
    value: f64,
}

pub fn parse(body: &[u8]) -> Result<Readings, ProviderError> {
    let collection: Collection<'_> = serde_json::from_slice(body)?;
    if collection.features.len() >= LIMIT {
        return Err(ProviderError::Format("response is cut off".to_owned()));
    }
    let mut readings = Readings::new(Source::Dmi);
    for feature in collection.features {
        let Ok(feature) = serde_json::from_str::<Feature<Value>>(feature.get()) else {
            readings.malformed += 1;
            continue;
        };
        let value = feature.properties;
        let metric = METRICS
            .iter()
            .find(|(name, ..)| *name == value.parameter_id);
        if metric.is_none() && value.parameter_id != RAIN {
            continue;
        }
        let Some(station) = readings.listed(&value.station_id) else {
            continue;
        };
        match metric {
            Some((_, metric, unit)) => {
                readings.set(&station, value.observed, *metric, value.value, unit);
            }
            None => readings.rain(&station, value.observed, value.value),
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StationRecord {
    station_id: String,
    name: Option<String>,
    station_height: Option<f64>,
    /// `stationId` looks like a WMO index but is not one: the rain gauge `26080` has the index of
    /// another station.
    wmo_station_id: Option<String>,
    /// `null`: the record is in effect.
    valid_to: Option<String>,
    status: Option<String>,
}

/// Active stations. The directory has a record for each period in which a station did not change,
/// and two fifths of the stations are closed.
pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let collection: Collection<'_> = serde_json::from_slice(body)?;
    let mut stations = Vec::new();
    for feature in collection.features {
        let Ok(feature) = serde_json::from_str::<Feature<StationRecord>>(feature.get()) else {
            continue;
        };
        let record = feature.properties;
        if record.valid_to.is_some() || record.status.as_deref() != Some("Active") {
            continue;
        }
        let coordinates = feature.geometry.map(|g| g.coordinates).unwrap_or_default();
        let &[lon, lat, ..] = coordinates.as_slice() else {
            continue;
        };
        let station = Station {
            code: &record.station_id,
            name: record.name.as_deref().unwrap_or_default(),
            lat,
            lon,
            elevation: record.station_height,
            wmo: record.wmo_station_id.as_deref(),
        };
        stations.extend(station.info(Source::Dmi));
    }
    Ok(stations)
}
