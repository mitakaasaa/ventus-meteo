//! Buienradar (Netherlands): the latest values of the KNMI stations in one JSON,
//! `https://data.buienradar.nl/2.0/feed/json`. KNMI itself gives data only with a key.
//!
//! Time is local. Hourly precipitation is ready-made, over a moving hour.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source};

use super::readings::Station;
use super::time::eu_local_to_utc;
use super::{Http, Readings};
use crate::ProviderError;

/// Offset from UTC in winter, hours.
const WINTER: i64 = 1;

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let body = http.get(http.url("2.0/feed/json")?).await?;
    Ok(parse(&body, Utc::now())?)
}

#[derive(Deserialize)]
struct FeedBody<'a> {
    #[serde(borrow)]
    actual: Actual<'a>,
}

#[derive(Deserialize)]
struct Actual<'a> {
    #[serde(borrow)]
    stationmeasurements: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Record {
    stationid: u32,
    stationname: String,
    lat: f64,
    lon: f64,
    timestamp: NaiveDateTime,
    temperature: Option<f64>,
    humidity: Option<f64>,
    windspeed: Option<f64>,
    winddirectiondegrees: Option<f64>,
    airpressure: Option<f64>,
    visibility: Option<f64>,
    #[serde(rename = "rainFallLastHour")]
    rain: Option<f64>,
}

/// `now` is needed for the hour that comes twice in autumn.
pub fn parse(body: &[u8], now: DateTime<Utc>) -> Result<Readings, serde_json::Error> {
    let feed: FeedBody<'_> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Buienradar);
    for record in feed.actual.stationmeasurements {
        let record = serde_json::from_str::<Record>(record.get()).ok();
        let record = record.and_then(|r| Some((eu_local_to_utc(r.timestamp, WINTER, now)?, r)));
        let Some((at, record)) = record else {
            readings.malformed += 1;
            continue;
        };
        let code = record.stationid.to_string();
        // The KNMI number is the WMO index without the leading zero.
        let wmo = format!("0{code}");
        let name = record.stationname.as_str();
        let station = Station {
            code: &code,
            name: name.strip_prefix("Meetstation ").unwrap_or(name),
            lat: record.lat,
            lon: record.lon,
            elevation: None,
            wmo: Some(&wmo),
        };
        let Some(station) = readings.station(&station) else {
            continue;
        };
        for (metric, value, unit) in [
            (Metric::Temperature, record.temperature, "°C"),
            (Metric::RelativeHumidity, record.humidity, "%"),
            (Metric::WindSpeed, record.windspeed, "m/s"),
            (Metric::WindDirection, record.winddirectiondegrees, "°"),
            (Metric::PressureMsl, record.airpressure, "hPa"),
            (Metric::Visibility, record.visibility, "m"),
            (Metric::Precipitation1h, record.rain, "mm"),
        ] {
            if let Some(value) = value {
                readings.set(&station, at, metric, value, unit);
            }
        }
    }
    Ok(readings)
}
