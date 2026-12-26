//! ANM (Romania): the latest values of all stations in one JSON,
//! `https://www.meteoromania.ro/wp-json/meteoapi/v2/starea-vremii`.
//!
//! Time is local, each station has its own. Coordinates are in a map projection (EPSG:3857), values
//! are text. Pressure is at station level and not at sea level (compared with SYNOP). There is no
//! precipitation and there are no station numbers either: the id is made of the name.

use std::f64::consts::{FRAC_PI_2, PI};

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source, StationId};

use super::readings::{Station, compass, slug};
use super::time::eu_local_to_utc;
use super::{Http, Readings};
use crate::ProviderError;

/// Offset from UTC in winter, hours.
const WINTER: i64 = 2;
/// Radius of the Earth in the projection, m.
const RADIUS: f64 = 6_378_137.0;

pub(super) async fn read(http: &Http) -> Result<Readings, ProviderError> {
    let body = http
        .get(http.url("wp-json/meteoapi/v2/starea-vremii")?)
        .await?;
    Ok(parse(&body, Utc::now())?)
}

#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(borrow)]
    features: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Feature<'a> {
    geometry: Geometry,
    #[serde(borrow)]
    properties: Properties<'a>,
}

#[derive(Deserialize)]
struct Geometry {
    coordinates: [String; 2],
}

/// Values are parsed one by one: a missing one is `indisponibil` instead of a number.
#[derive(Deserialize)]
struct Properties<'a> {
    nume: String,
    actualizat: String,
    #[serde(borrow)]
    tempe: Option<&'a RawValue>,
    #[serde(borrow)]
    umezeala: Option<&'a RawValue>,
    #[serde(borrow)]
    vant: Option<&'a RawValue>,
    #[serde(borrow)]
    presiunetext: Option<&'a RawValue>,
}

/// `now` is needed for the hour that comes twice in autumn.
pub fn parse(body: &[u8], now: DateTime<Utc>) -> Result<Readings, serde_json::Error> {
    let answer: Answer<'_> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::MeteoRomania);
    for feature in answer.features {
        let feature = serde_json::from_str::<Feature<'_>>(feature.get()).ok();
        let feature = feature.and_then(|f| Some((time(&f.properties.actualizat, now)?, f)));
        let Some((at, feature)) = feature else {
            readings.malformed += 1;
            continue;
        };
        let [x, y] = feature.geometry.coordinates.map(|c| c.parse::<f64>());
        let (lat, lon) = degrees(x.unwrap_or(f64::NAN), y.unwrap_or(f64::NAN));
        let station = Station {
            code: &slug(&feature.properties.nume),
            name: &feature.properties.nume,
            lat,
            lon,
            ..Station::default()
        };
        if let Some(station) = readings.station(&station) {
            add(&mut readings, &station, at, &feature.properties);
        }
    }
    Ok(readings)
}

fn add(readings: &mut Readings, station: &StationId, at: DateTime<Utc>, values: &Properties<'_>) {
    if let Some(value) = number(values.tempe) {
        readings.set(station, at, Metric::Temperature, value, "°C");
    }
    if let Some(value) = number(values.umezeala) {
        readings.set(station, at, Metric::RelativeHumidity, value, "%");
    }
    // `1007.4 mb, in crestere`
    if let Some((value, unit)) = quantity(values.presiunetext) {
        readings.set(station, at, Metric::PressureStation, value, &unit);
    }
    // `1.4 m/s, directia : VNV`, in calm weather `calm`.
    let wind = text(values.vant);
    if wind.as_deref().map(str::trim) == Some("calm") {
        readings.set(station, at, Metric::WindSpeed, 0.0, "m/s");
    } else if let Some((value, unit)) = quantity(values.vant) {
        readings.set(station, at, Metric::WindSpeed, value, &unit);
    }
    let direction = wind.and_then(|wind| {
        let (_, direction) = wind.rsplit_once(':')?;
        // West is `vest` in Romanian.
        compass(&direction.trim().replace('V', "W"))
    });
    if let Some(value) = direction {
        readings.set(station, at, Metric::WindDirection, value, "°");
    }
}

/// `23-12-2026&nbsp;ora&nbsp;17:00`
fn time(text: &str, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let text = text.replace("&nbsp;", " ");
    let local = NaiveDateTime::parse_from_str(text.trim(), "%d-%m-%Y ora %H:%M").ok()?;
    eu_local_to_utc(local, WINTER, now)
}

/// Latitude and longitude of a point in the Mercator projection.
fn degrees(x: f64, y: f64) -> (f64, f64) {
    let lat = 2.0 * (y / RADIUS).exp().atan() - FRAC_PI_2;
    let round = |radians: f64| (radians * 180.0 / PI * 1e5).round() / 1e5;
    (round(lat), round(x / RADIUS))
}

/// A number or a string, whichever it is: the response has both.
fn text(value: Option<&RawValue>) -> Option<String> {
    let value = value?.get();
    match serde_json::from_str(value) {
        Ok(text) => Some(text),
        Err(_) => Some(value.to_owned()),
    }
}

fn number(value: Option<&RawValue>) -> Option<f64> {
    text(value)?.trim().parse().ok()
}

/// A number and a unit, followed by something else after a comma.
fn quantity(value: Option<&RawValue>) -> Option<(f64, String)> {
    let text = text(value)?;
    let (value, unit) = text.split(',').next()?.trim().split_once(' ')?;
    Some((value.parse().ok()?, unit.trim().to_owned()))
}
