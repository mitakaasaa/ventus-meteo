//! LVĢMC (Latvia): hourly values of the stations on the country's open data portal,
//! `https://data.gov.lv/`. SYNOP and E-SOH have no Latvian stations.
//!
//! One row is one value. The CSV file has two days of the network, 1.6 MB; we take the same data,
//! but through the table API (CKAN), which returns only the needed hours and quantities. Time is
//! UTC, the end of the hour. Once an hour the table is loaded anew, and for half a minute it has
//! only a part of the rows: a poll picks up the rest the next time, while catching up that hits
//! this moment does not (an accepted limitation). The values are for the measurement time and not
//! hourly means (those have codes with `H`); precipitation is the hourly sum.

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::Station;
use super::{Http, Readings};
use crate::{ProviderError, Span};

const SEARCH: &str = "dati/lv/api/3/action/datastore_search";
const OBSERVATIONS: &str = "17460efb-ae99-4d1d-8144-1068f184b05f";
const STATIONS: &str = "c32c7afd-0d05-44fd-8b24-1de85b4bf11d";
/// The API returns no more per response.
const LIMIT: usize = 32_000;

const METRICS: [(&str, Metric, &str); 8] = [
    ("TDRY", Metric::Temperature, "°C"),
    ("RLH", Metric::RelativeHumidity, "%"),
    ("WNS10", Metric::WindSpeed, "m/s"),
    ("WNDD10", Metric::WindDirection, "°"),
    ("PRSS", Metric::PressureStation, "hPa"),
    ("PRSL", Metric::PressureMsl, "hPa"),
    ("HPRAB", Metric::Precipitation1h, "mm"),
    ("VSBA", Metric::Visibility, "m"),
];

/// The wind is variable: there is no direction.
const VARIABLE: f64 = 999.0;

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    let hours = hours(span, Utc::now());
    if hours.is_empty() {
        return Ok(Readings::new(Source::Lvgmc));
    }
    let codes = METRICS.map(|(code, _, _)| code);
    let filters = serde_json::json!({ "ABBREVIATION": codes, "DATETIME": hours });
    let mut url = http.url(SEARCH)?;
    url.query_pairs_mut()
        .append_pair("resource_id", OBSERVATIONS)
        .append_pair("limit", &LIMIT.to_string())
        .append_pair("filters", &filters.to_string())
        .append_pair("fields", "STATION_ID,ABBREVIATION,DATETIME,VALUE")
        .append_pair("records_format", "lists");
    parse(&http.get(url).await?)
}

/// Whole hours of the period that have already come.
fn hours(span: Span, now: DateTime<Utc>) -> Vec<String> {
    let hour = TimeDelta::hours(1);
    let since = span.from.timestamp().rem_euclid(3_600);
    let first = span.from - TimeDelta::seconds(since);
    std::iter::successors(Some(first), |t| Some(*t + hour))
        .take_while(|t| *t < span.to && *t <= now)
        .filter(|t| *t >= span.from)
        .map(|t| t.format("%Y-%m-%dT%H:%M:%S").to_string())
        .collect()
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    let mut url = http.url(SEARCH)?;
    url.query_pairs_mut()
        .append_pair("resource_id", STATIONS)
        .append_pair("limit", &LIMIT.to_string());
    parse_stations(&http.get(url).await?)
}

#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(borrow)]
    result: Records<'a>,
}

#[derive(Deserialize)]
struct Records<'a> {
    #[serde(borrow)]
    records: Vec<&'a RawValue>,
    total: usize,
}

fn records(body: &[u8]) -> Result<Vec<&RawValue>, ProviderError> {
    let Records { records, total } = serde_json::from_slice::<Answer<'_>>(body)?.result;
    // A cut response would pass for a complete one, and the rest would be lost silently.
    if records.len() < total {
        let got = records.len();
        return Err(ProviderError::Format(format!("{got} records of {total}")));
    }
    Ok(records)
}

pub fn parse(body: &[u8]) -> Result<Readings, ProviderError> {
    let mut readings = Readings::new(Source::Lvgmc);
    for record in records(body)? {
        // A missing value is `null`.
        type Record<'a> = (&'a str, &'a str, NaiveDateTime, Option<f64>);
        let Ok((code, name, time, value)) = serde_json::from_str::<Record<'_>>(record.get()) else {
            readings.malformed += 1;
            continue;
        };
        let metric = METRICS.iter().find(|(code, _, _)| *code == name);
        let (Some((_, metric, unit)), Some(value)) = (metric, value) else {
            continue;
        };
        if *metric == Metric::WindDirection && value == VARIABLE {
            continue;
        }
        if let Some(station) = readings.listed(code) {
            readings.set(&station, time.and_utc(), *metric, value, unit);
        }
    }
    Ok(readings)
}

#[derive(Deserialize)]
struct StationRecord {
    #[serde(rename = "STATION_ID")]
    id: String,
    #[serde(rename = "NAME")]
    name: String,
    #[serde(rename = "WMO_ID")]
    wmo: Option<String>,
    #[serde(rename = "GEOGR1")]
    lon: f64,
    #[serde(rename = "GEOGR2")]
    lat: f64,
    #[serde(rename = "ELEVATION")]
    elevation: Option<f64>,
}

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, ProviderError> {
    let stations = records(body)?.into_iter().filter_map(|record| {
        let record: StationRecord = serde_json::from_str(record.get()).ok()?;
        let station = Station {
            code: &record.id,
            name: &record.name,
            lat: record.lat,
            lon: record.lon,
            elevation: record.elevation,
            wmo: record.wmo.as_deref().map(str::trim),
        };
        station.info(Source::Lvgmc)
    });
    Ok(stations.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asks_for_whole_hours_that_have_come() {
        let utc = |s: &str| s.parse::<DateTime<Utc>>().expect("valid time");
        let span = Span {
            from: utc("2026-12-23T13:10:00Z"),
            to: utc("2026-12-23T17:20:00Z"),
        };
        assert_eq!(
            hours(span, utc("2026-12-23T16:20:00Z")),
            [
                "2026-12-23T14:00:00",
                "2026-12-23T15:00:00",
                "2026-12-23T16:00:00"
            ]
        );
        let whole = Span {
            from: utc("2026-12-23T13:00:00Z"),
            to: utc("2026-12-23T14:00:00Z"),
        };
        assert_eq!(hours(whole, whole.to), ["2026-12-23T13:00:00"]);
    }
}
