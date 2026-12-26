//! RMI (Belgium): automatic stations through WFS, `https://opendata.meteo.be/geoserver/aws/ows`,
//! layer `aws:aws_10min`.
//!
//! All quantities except pressure are means over the 10 minutes that end at the measurement time;
//! pressure is at station level, there is none at sea level. Time is UTC. `qc_flags` tells whether
//! a person has checked the value: never for fresh ones, so we do not look at it.
//!
//! The condition on time is mandatory: without it the server sorts the whole table and responds
//! with 502.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::{Station, number};
use super::{Http, Readings};
use crate::{ProviderError, Span};

const SERVICE: &str = "geoserver/aws/ows";

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    let time = |at: DateTime<Utc>| at.to_rfc3339_opts(SecondsFormat::Secs, true);
    let filter = format!(
        "timestamp BETWEEN {} AND {}",
        time(span.from),
        time(span.to)
    );
    parse(&get(http, "aws:aws_10min", Some(&filter)).await?)
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    Ok(parse_stations(&get(http, "aws:aws_station", None).await?)?)
}

async fn get(http: &Http, layer: &str, filter: Option<&str>) -> Result<Vec<u8>, ProviderError> {
    let mut url = http.url(SERVICE)?;
    url.query_pairs_mut()
        .append_pair("service", "WFS")
        .append_pair("version", "2.0.0")
        .append_pair("request", "GetFeature")
        .append_pair("typenames", layer)
        .append_pair("outputformat", "json");
    if let Some(filter) = filter {
        url.query_pairs_mut().append_pair("CQL_FILTER", filter);
    }
    Ok(http.get(url).await?.to_vec())
}

#[derive(Deserialize)]
struct Collection<'a> {
    #[serde(borrow)]
    features: Vec<&'a RawValue>,
    /// How many records matched the request; the response may have fewer.
    #[serde(rename = "numberMatched")]
    matched: Option<usize>,
}

#[derive(Deserialize)]
struct Feature<P, G = serde::de::IgnoredAny> {
    properties: P,
    geometry: G,
}

#[derive(Deserialize)]
struct Values {
    code: u32,
    timestamp: DateTime<Utc>,
    #[serde(default, deserialize_with = "number")]
    precip_quantity: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    temp_dry_shelter_avg: Option<f64>,
    /// At 10 m. There is also `wind_speed_avg_30m`, at 30 m, we do not take it.
    #[serde(default, deserialize_with = "number")]
    wind_speed_10m: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    wind_direction: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    humidity_rel_shelter_avg: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    pressure: Option<f64>,
}

pub fn parse(body: &[u8]) -> Result<Readings, ProviderError> {
    let answer: Collection = serde_json::from_slice(body)?;
    if let Some(matched) = answer.matched.filter(|n| *n > answer.features.len()) {
        // A cut response: no one would look for what is missing.
        let got = answer.features.len();
        return Err(ProviderError::Format(format!("{got} records of {matched}")));
    }
    let mut readings = Readings::new(Source::Rmi);
    for record in answer.features {
        let Ok(record) = serde_json::from_str::<Feature<Values>>(record.get()) else {
            readings.malformed += 1;
            continue;
        };
        let values = record.properties;
        let Some(station) = readings.listed(&values.code.to_string()) else {
            continue;
        };
        let at = values.timestamp;
        // A direction without a speed at 10 m is from the sensor at 30 m.
        let direction = values
            .wind_direction
            .filter(|_| values.wind_speed_10m.is_some());
        for (metric, value, unit) in [
            (Metric::Temperature, values.temp_dry_shelter_avg, "°C"),
            (
                Metric::RelativeHumidity,
                values.humidity_rel_shelter_avg,
                "%",
            ),
            (Metric::WindSpeed, values.wind_speed_10m, "m/s"),
            (Metric::WindDirection, direction, "°"),
            (Metric::PressureStation, values.pressure, "hPa"),
        ] {
            if let Some(value) = value {
                // The response has six digits: this is the noise of the mean and not precision.
                let value = (value * 100.0).round() / 100.0;
                readings.set(&station, at, metric, value, unit);
            }
        }
        if let Some(mm) = values.precip_quantity {
            readings.rain(&station, at, mm);
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct Place {
    code: u32,
    name: String,
    altitude: Option<f64>,
    wigos_id: Option<String>,
}

#[derive(Deserialize)]
struct Point {
    /// Longitude, latitude.
    coordinates: [f64; 2],
}

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let answer: Collection = serde_json::from_slice(body)?;
    let stations = answer.features.into_iter().filter_map(|record| {
        let station: Feature<Place, Point> = serde_json::from_str(record.get()).ok()?;
        let [lon, lat] = station.geometry.coordinates;
        let place = station.properties;
        Station {
            code: &place.code.to_string(),
            name: &place.name,
            lat,
            lon,
            elevation: place.altitude,
            wmo: place.wigos_id.as_deref(),
        }
        .info(Source::Rmi)
    });
    Ok(stations.collect())
}
