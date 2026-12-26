//! IMO (Iceland): stations of the weather service and of the road administration,
//! `https://api.vedur.is/weather/`.
//!
//! For a period it answers only by a list of stations, and the more of them there are, the shorter
//! the period: stations are requested in parts. Time is UTC (which is also the local time in
//! Iceland).

use std::collections::HashMap;

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationId, StationInfo};

use super::readings::Station;
use super::{Http, Readings, station_codes};
use crate::{ProviderError, Span};

const OBSERVATIONS: &str = "observations/aws/10min";
/// For 150 stations the API answers for 3 hours, for 200 it refuses even for an hour (measured on
/// 22 Dec 2026).
const STATIONS_PER_REQUEST: usize = 100;
/// An automatic station: the others give no ten-minute data.
const AUTOMATIC: &str = "sj";

pub(super) async fn read(
    http: &Http,
    stations: &HashMap<StationId, StationInfo>,
    span: Span,
) -> Result<Readings, ProviderError> {
    let codes = station_codes(Source::Imo, stations);
    let time = |t: DateTime<Utc>| t.format("%Y-%m-%dT%H:%M:%S").to_string();
    let mut readings = Readings::new(Source::Imo);
    for codes in codes.chunks(STATIONS_PER_REQUEST) {
        let mut url = http.url(OBSERVATIONS)?;
        url.query_pairs_mut()
            .extend_pairs(codes.iter().map(|code| ("station_id", code)))
            .append_pair("day_from", &time(span.from))
            .append_pair("day_to", &time(span.to));
        readings.merge(parse(&http.get(url).await?)?);
    }
    Ok(readings)
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    let mut url = http.url("stations")?;
    url.query_pairs_mut().append_pair("active", "true");
    Ok(parse_stations(&http.get(url).await?)?)
}

#[derive(Deserialize)]
struct Row {
    station: u32,
    time: NaiveDateTime,
    t: Option<f64>,
    td: Option<f64>,
    rh: Option<f64>,
    f: Option<f64>,
    d: Option<f64>,
    ps: Option<f64>,
    p: Option<f64>,
    /// 10-minute precipitation, checked.
    r: Option<f64>,
}

pub fn parse(body: &[u8]) -> Result<Readings, ProviderError> {
    let rows: Vec<&RawValue> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Imo);
    for row in rows {
        let Ok(row) = serde_json::from_str::<Row>(row.get()) else {
            readings.malformed += 1;
            continue;
        };
        let Some(station) = readings.listed(&row.station.to_string()) else {
            continue;
        };
        let at = row.time.and_utc();
        for (metric, value, unit) in [
            (Metric::Temperature, row.t, "°C"),
            (Metric::DewPoint, row.td, "°C"),
            (Metric::RelativeHumidity, row.rh, "%"),
            (Metric::WindSpeed, row.f, "m/s"),
            (Metric::WindDirection, row.d, "°"),
            (Metric::PressureStation, row.ps, "hPa"),
            (Metric::PressureMsl, row.p, "hPa"),
        ] {
            if let Some(value) = value {
                readings.set(&station, at, metric, value, unit);
            }
        }
        if let Some(mm) = row.r {
            readings.rain(&station, at, mm);
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct StationRecord {
    station: u32,
    name: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    lat: f64,
    lon: f64,
    ele: Option<f64>,
    wigos: Option<String>,
}

/// Automatic stations from the directory.
pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let records: Vec<&RawValue> = serde_json::from_slice(body)?;
    let records = records
        .into_iter()
        .filter_map(|record| serde_json::from_str::<StationRecord>(record.get()).ok())
        .filter(|record| record.kind.as_deref() == Some(AUTOMATIC));
    let stations = records.filter_map(|record| {
        Station {
            code: &record.station.to_string(),
            name: record.name.as_deref().unwrap_or_default(),
            lat: record.lat,
            lon: record.lon,
            elevation: record.ele,
            wmo: record.wigos.as_deref(),
        }
        .info(Source::Imo)
    });
    Ok(stations.collect())
}
