//! SMHI (Sweden): values for the last hour, a request per quantity,
//! `https://opendata-download-metobs.smhi.se/api/version/1.0/`.
//!
//! Only the last hour is returned for the whole network at once, the archive is by station, so
//! there is no catching up. Quality `G` is checked, `Y` is roughly checked (fresh values, all
//! visibility): we take both.

use chrono::DateTime;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::task::JoinSet;
use ventus_core::{Metric, Source};

use super::readings::Station;
use super::{Http, Readings};
use crate::ProviderError;

/// Numbers of the quantities in the API.
const PARAMETERS: [(u32, Metric, &str); 8] = [
    (1, Metric::Temperature, "°C"),
    (3, Metric::WindDirection, "°"),
    (4, Metric::WindSpeed, "m/s"),
    (6, Metric::RelativeHumidity, "%"),
    (7, Metric::Precipitation1h, "mm"),
    (9, Metric::PressureMsl, "hPa"),
    (12, Metric::Visibility, "m"),
    (39, Metric::DewPoint, "°C"),
];

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let mut requests = JoinSet::new();
    for (parameter, metric, unit) in PARAMETERS {
        let url = http.url(&format!(
            "api/version/1.0/parameter/{parameter}/station-set/all/period/latest-hour/data.json"
        ))?;
        let http = http.clone();
        requests.spawn(async move {
            let body = http.get(url).await;
            let readings = body.and_then(|body| Ok(parse(&body, metric, unit)?));
            (parameter, readings)
        });
    }
    let mut readings = Readings::new(Source::Smhi);
    let mut failed = Vec::new();
    while let Some(request) = requests.join_next().await {
        match request {
            Ok((_, Ok(part))) => readings.merge(part),
            Ok((parameter, Err(error))) => failed.push((parameter, error)),
            Err(error) => return Err(ProviderError::Format(error.to_string())),
        }
    }
    // There is no archive: the others must not be lost because of one quantity.
    if failed.len() == PARAMETERS.len()
        && let Some((_, error)) = failed.pop()
    {
        return Err(error);
    }
    for (parameter, error) in failed {
        tracing::warn!(provider = "smhi", parameter, %error, "parameter skipped");
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(borrow)]
    station: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Record {
    key: String,
    name: String,
    latitude: f64,
    longitude: f64,
    height: Option<f64>,
    /// `null`: the station sent nothing for this hour.
    value: Option<Vec<Value>>,
}

#[derive(Deserialize)]
struct Value {
    /// Ms since the epoch.
    date: i64,
    value: String,
}

/// The response for one quantity.
pub fn parse(body: &[u8], metric: Metric, unit: &str) -> Result<Readings, serde_json::Error> {
    let answer: Answer<'_> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Smhi);
    for record in answer.station {
        let Ok(record) = serde_json::from_str::<Record>(record.get()) else {
            readings.malformed += 1;
            continue;
        };
        let station = Station {
            code: &record.key,
            name: &record.name,
            lat: record.latitude,
            lon: record.longitude,
            elevation: record.height,
            wmo: None,
        };
        let Some(station) = readings.station(&station) else {
            continue;
        };
        for value in record.value.unwrap_or_default() {
            let at = DateTime::from_timestamp_millis(value.date);
            let (Some(at), Ok(value)) = (at, value.value.parse()) else {
                readings.malformed += 1;
                continue;
            };
            readings.set(&station, at, metric, value, unit);
        }
    }
    Ok(readings)
}
