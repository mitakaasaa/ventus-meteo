//! IMGW (Poland): the latest values of all stations in one JSON,
//! `https://danepubliczne.imgw.pl/api/data/meteo`.
//!
//! Each value has its own time (UTC): temperature comes every 20 minutes (:10, :30, :50), and a
//! broken sensor keeps the same value for years. Numbers are strings, there is no pressure or
//! visibility.

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationId};

use super::readings::Station;
use super::{Http, Readings};
use crate::ProviderError;

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    Ok(parse(&http.get(http.url("api/data/meteo")?).await?)?)
}

#[derive(Deserialize)]
struct Record {
    kod_stacji: String,
    nazwa_stacji: String,
    lat: String,
    lon: String,
    wysokosc_npm: Option<String>,
    temperatura_powietrza: Option<String>,
    temperatura_powietrza_data: Option<String>,
    wilgotnosc_wzgledna: Option<String>,
    wilgotnosc_wzgledna_data: Option<String>,
    wiatr_srednia_predkosc: Option<String>,
    wiatr_srednia_predkosc_data: Option<String>,
    wiatr_kierunek: Option<String>,
    wiatr_kierunek_data: Option<String>,
    opad_10min: Option<String>,
    opad_10min_data: Option<String>,
}

pub fn parse(body: &[u8]) -> Result<Readings, serde_json::Error> {
    let records: Vec<&RawValue> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Imgw);
    for record in records {
        let Ok(record) = serde_json::from_str::<Record>(record.get()) else {
            readings.malformed += 1;
            continue;
        };
        let station = Station {
            code: &record.kod_stacji,
            name: &record.nazwa_stacji,
            lat: record.lat.parse().unwrap_or(f64::NAN),
            lon: record.lon.parse().unwrap_or(f64::NAN),
            elevation: record.wysokosc_npm.as_deref().and_then(|h| h.parse().ok()),
            wmo: None,
        };
        if let Some(station) = readings.station(&station) {
            add(&mut readings, &station, &record);
        }
    }
    Ok(readings)
}

fn add(readings: &mut Readings, station: &StationId, record: &Record) {
    let values = [
        (
            Metric::Temperature,
            &record.temperatura_powietrza,
            &record.temperatura_powietrza_data,
            "°C",
        ),
        (
            Metric::RelativeHumidity,
            &record.wilgotnosc_wzgledna,
            &record.wilgotnosc_wzgledna_data,
            "%",
        ),
        (
            Metric::WindSpeed,
            &record.wiatr_srednia_predkosc,
            &record.wiatr_srednia_predkosc_data,
            "m/s",
        ),
        (
            Metric::WindDirection,
            &record.wiatr_kierunek,
            &record.wiatr_kierunek_data,
            "°",
        ),
    ];
    for (metric, value, time, unit) in values {
        if let Some((value, at)) = dated(value, time) {
            readings.set(station, at, metric, value, unit);
        }
    }
    if let Some((mm, at)) = dated(&record.opad_10min, &record.opad_10min_data) {
        readings.rain(station, at, mm);
    }
}

fn dated(value: &Option<String>, time: &Option<String>) -> Option<(f64, DateTime<Utc>)> {
    let value = value.as_deref()?.parse().ok()?;
    let time = NaiveDateTime::parse_from_str(time.as_deref()?, "%Y-%m-%d %H:%M:%S").ok()?;
    Some((value, time.and_utc()))
}
