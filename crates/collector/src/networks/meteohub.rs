//! MeteoHub (Italy): networks of the regions, of civil protection and of MeteoNetwork in one
//! request, `https://meteohub.agenziaitaliameteo.it/api/observations`. Italy has no national
//! network with open data.
//!
//! A record is a station with all quantities for the period. The quantities are BUFR codes (table
//! B), so the units are known in advance: K, Pa, m/s, kg/m². A station has no code: it is defined
//! by its network and coordinates, and the id is made of them.
//!
//! The source does not check the sensors (some stations have 0 K, 0 % humidity or 1638 hPa instead
//! of a missing value): anything outside the physical range is dropped, the rest is accepted.
//!
//! Precipitation is over 1, 5, 10, 15, 30 minutes or an hour, each network in its own way: the
//! hourly sum is computed here.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, NaiveDateTime, TimeDelta, Timelike, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Source};

use super::readings::Station;
use super::{Http, Readings};
use crate::values::trace_as_zero;
use crate::{ProviderError, Span};

/// Instantaneous values; there are also means and extremes over a period, we do not take those.
const INSTANT: &str = "254,0,0";
/// Quantity, height of the sensor (`103,2000` is 2 m above ground, `1,0` is the surface), metric,
/// unit.
const METRICS: [(&str, &str, Metric, &str); 5] = [
    ("B12101", "103,2000,0,0", Metric::Temperature, "K"),
    ("B13003", "103,2000,0,0", Metric::RelativeHumidity, "%"),
    ("B11002", "103,10000,0,0", Metric::WindSpeed, "m/s"),
    ("B11001", "103,10000,0,0", Metric::WindDirection, "°"),
    ("B10004", "1,0,0,0", Metric::PressureStation, "Pa"),
];
const RAIN: &str = "B13011";
const SURFACE: &str = "1,0,0,0";
/// The sum over a period that ends at the measurement time; the length in seconds follows.
const ACCUMULATED: &str = "1,0,";
const NAME: &str = "B01019";

const HOUR_SECS: i64 = 3_600;
/// Of the sixty one-minute sums of an hour this many may be missing, of the others none.
const MISSING_MINUTES: usize = 6;
/// [`Network`](super::Network) asks for 50 minutes before the start of the period, while one-minute
/// sums need an hour.
const LOOKBACK: TimeDelta = TimeDelta::minutes(10);

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    let time = |t: DateTime<Utc>| t.format("%Y-%m-%d %H:%M").to_string();
    let products: Vec<_> = METRICS.iter().map(|(code, ..)| *code).collect();
    let query = format!(
        "reftime:>={},<={};license:CCBY_COMPLIANT;product:{} or {RAIN}",
        time(span.from - LOOKBACK),
        time(span.to),
        products.join(" or "),
    );
    let mut url = http.url("api/observations")?;
    url.query_pairs_mut().append_pair("q", &query);
    Ok(parse(&http.get(url).await?)?)
}

#[derive(Deserialize)]
struct Response<'a> {
    #[serde(borrow)]
    data: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Record<'a> {
    stat: Place,
    #[serde(borrow)]
    prod: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Place {
    lat: f64,
    lon: f64,
    net: String,
    #[serde(default)]
    details: Vec<Detail>,
}

#[derive(Deserialize)]
struct Detail {
    var: String,
    val: serde_json::Value,
}

#[derive(Deserialize)]
struct Product<'a> {
    var: String,
    lev: String,
    trange: String,
    /// Parsed only for the quantities we need.
    #[serde(borrow)]
    val: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Value {
    val: Option<f64>,
    #[serde(rename = "ref")]
    at: NaiveDateTime,
}

/// What a product of a station is for us.
#[derive(Clone, Copy)]
enum Quantity {
    /// A metric and its unit.
    Metric(Metric, &'static str),
    /// Precipitation over a period, a whole number of which makes an hour.
    Rain { period_secs: i64 },
}

impl Product<'_> {
    /// `None`: we do not need it.
    fn quantity(&self) -> Option<Quantity> {
        let metric = METRICS.iter().find(|(code, level, ..)| {
            self.var == *code && self.lev == *level && self.trange == INSTANT
        });
        if let Some((_, _, metric, unit)) = metric {
            return Some(Quantity::Metric(*metric, unit));
        }
        if self.var != RAIN || self.lev != SURFACE {
            return None;
        }
        let period_secs = self.trange.strip_prefix(ACCUMULATED)?.parse().ok()?;
        let fits = (1..=HOUR_SECS).contains(&period_secs) && HOUR_SECS % period_secs == 0;
        fits.then_some(Quantity::Rain { period_secs })
    }
}

pub fn parse(body: &[u8]) -> Result<Readings, serde_json::Error> {
    let response: Response<'_> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::MeteoHub);
    for record in response.data {
        match serde_json::from_str::<Record<'_>>(record.get()) {
            Ok(record) => add(&mut readings, &record),
            Err(_) => readings.malformed += 1,
        }
    }
    Ok(readings)
}

fn add(readings: &mut Readings, record: &Record<'_>) {
    let place = &record.stat;
    let name = place.details.iter().find(|detail| detail.var == NAME);
    let station = Station {
        code: &code(place),
        name: name.and_then(|name| name.val.as_str()).unwrap_or_default(),
        lat: place.lat,
        lon: place.lon,
        ..Station::default()
    };
    let mut id = None;
    let mut times = BTreeSet::new();
    let mut rain = Rain::default();
    for product in &record.prod {
        let Ok(product) = serde_json::from_str::<Product<'_>>(product.get()) else {
            readings.malformed += 1;
            continue;
        };
        let Some(quantity) = product.quantity() else {
            continue;
        };
        // A station without our quantities (a river, a radar) does not get into the directory.
        if id.is_none() {
            id = readings.station(&station);
        }
        let Some(id) = &id else {
            return;
        };
        for value in product.val {
            let Ok(value) = serde_json::from_str::<Value>(value.get()) else {
                readings.malformed += 1;
                continue;
            };
            let (Some(number), at) = (value.val, value.at.and_utc()) else {
                continue;
            };
            match quantity {
                // Zero is a placeholder: at the same stations it alternates with ordinary values.
                Quantity::Metric(Metric::RelativeHumidity, _) if number <= 0.0 => {
                    readings.dropped_values += 1;
                }
                Quantity::Metric(metric, unit) => {
                    times.insert(at);
                    readings.set(id, at, metric, number, unit);
                }
                Quantity::Rain { period_secs } => {
                    let mm = trace_as_zero(number);
                    if Metric::Precipitation1h.is_plausible(mm as f32) {
                        rain.0.entry(period_secs).or_default().insert(at, mm);
                    } else {
                        readings.dropped_values += 1;
                    }
                }
            }
        }
    }
    let Some(id) = id else {
        return;
    };
    let mut sums = rain.hours(times);
    // A rain gauge without other sensors (or with other measurement times). The others do not need
    // times of their own: a row with only precipitation would hide the temperature of ten minutes
    // ago in `/v1/current`.
    if sums.is_empty() {
        sums = rain.hours(rain.ends());
    }
    for (at, mm) in sums {
        readings.set(&id, at, Metric::Precipitation1h, mm, "mm");
    }
}

/// `dpcn-lazio-4213556-1250833`: the network and the coordinates in hundred-thousandths of a
/// degree.
fn code(place: &Place) -> String {
    let fixed = |degrees: f64| (degrees * 1e5).round() as i64;
    format!("{}-{}-{}", place.net, fixed(place.lat), fixed(place.lon))
}

/// Precipitation of a station: length of the period in seconds → end of the period → mm.
#[derive(Default)]
struct Rain(BTreeMap<i64, BTreeMap<DateTime<Utc>, f64>>);

impl Rain {
    /// Times for which the sum is worth computing even if there are no other measurements: ends of
    /// the periods, but no more often than every 10 minutes: one-minute sums would give ten times
    /// more rows with almost nothing new in them.
    fn ends(&self) -> BTreeSet<DateTime<Utc>> {
        let ends = self.0.iter().flat_map(|(secs, values)| {
            let ends = values.keys().copied();
            ends.filter(move |at| *secs >= 600 || at.minute().is_multiple_of(10))
        });
        ends.collect()
    }

    /// The hourly sums for those of `times` where they can be computed.
    fn hours(&self, times: BTreeSet<DateTime<Utc>>) -> Vec<(DateTime<Utc>, f64)> {
        let sums = times.into_iter().map(|at| (at, self.hour(at)));
        sums.filter_map(|(at, mm)| Some((at, mm?))).collect()
    }

    /// The sum for the hour that ends at `at`: from the longest periods that are enough for it.
    fn hour(&self, at: DateTime<Utc>) -> Option<f64> {
        self.0.iter().rev().find_map(|(&secs, values)| {
            // The last part is mandatory: minutes come in order, and without it the hour is not
            // complete yet.
            if !values.contains_key(&at) {
                return None;
            }
            let parts = HOUR_SECS / secs;
            let allowed = if secs == 60 { MISSING_MINUTES } else { 0 };
            let mut missing = 0;
            let mut sum = 0.0;
            for i in 0..parts {
                match values.get(&(at - TimeDelta::seconds(i * secs))) {
                    Some(mm) => sum += mm,
                    None => missing += 1,
                }
                if missing > allowed {
                    return None;
                }
            }
            Some((sum * 100.0).round() / 100.0)
        })
    }
}
