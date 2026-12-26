//! A METAR report: `METAR LZIB 222030Z 32009KT 9999 FEW020 M01/M03 Q1019 NOSIG`.

use std::collections::HashMap;
use std::io::Read;

use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::units::to_si;
use ventus_core::{Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo};

use crate::ProviderError;

/// An unpacked file is never larger than this (now 1 MB of reports and 3 MB of the directory).
const MAX_UNPACKED: u64 = 64 << 20;

/// Unpacks a `*.gz` file.
pub fn gunzip(bytes: &[u8]) -> Result<Vec<u8>, ProviderError> {
    let mut unpacked = Vec::new();
    let read = GzDecoder::new(bytes)
        .take(MAX_UNPACKED + 1)
        .read_to_end(&mut unpacked)
        .map_err(|e| ProviderError::Format(format!("cannot unpack file: {e}")))?;
    if read as u64 > MAX_UNPACKED {
        return Err(ProviderError::Format("file is too large".to_owned()));
    }
    Ok(unpacked)
}

/// A report with the location of its station, not parsed yet.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// ICAO code.
    pub station: String,
    pub observed_at: DateTime<Utc>,
    pub raw: String,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub elevation: Option<f32>,
}

/// The latest report of each station from `metars.cache.csv`. Also returns the number of invalid
/// rows.
pub fn parse_csv(text: &str) -> Result<(Vec<Report>, usize), ProviderError> {
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default();
    let expected = "raw_text,station_id,observation_time,latitude,longitude,";
    if !(header.starts_with(expected) && header.ends_with(",elevation_m")) {
        // The columns have been reordered: otherwise we would silently read the wrong ones.
        return Err(ProviderError::Format("unexpected METAR columns".to_owned()));
    }
    let mut malformed = 0;
    let reports = lines
        .filter(|l| !l.is_empty())
        .filter_map(|line| {
            let report = csv_row(line);
            malformed += usize::from(report.is_none());
            report
        })
        .collect();
    Ok((reports, malformed))
}

fn csv_row(line: &str) -> Option<Report> {
    // Only the text of the report itself is in quotes.
    let (raw, rest) = match line.strip_prefix('"') {
        Some(quoted) => quoted.split_once("\",")?,
        None => line.split_once(',')?,
    };
    let mut fields = rest.split(',');
    let (station, time) = (fields.next()?, fields.next()?);
    let (lat, lon) = (fields.next()?.parse().ok(), fields.next()?.parse().ok());
    Some(Report {
        station: station.to_owned(),
        observed_at: time.parse().ok()?,
        raw: raw.to_owned(),
        lat,
        lon,
        elevation: fields.next_back()?.parse().ok(),
    })
}

/// Records of the list one by one: an invalid one is skipped and does not cost the whole response.
/// The second value is how many of them there were.
fn records<'a, T: Deserialize<'a>>(json: &'a [u8]) -> Result<(Vec<T>, usize), serde_json::Error> {
    let records: Vec<&'a RawValue> = serde_json::from_slice(json)?;
    let total = records.len();
    let parsed = records.into_iter().filter_map(|record| {
        serde_json::from_str(record.get())
            .inspect_err(|error| tracing::debug!(%error, "METAR record is malformed"))
            .ok()
    });
    let parsed: Vec<T> = parsed.collect();
    let malformed = total - parsed.len();
    Ok((parsed, malformed))
}

/// A report in an API response.
#[derive(Debug, Deserialize)]
struct ApiReport {
    #[serde(rename = "icaoId")]
    station: String,
    /// Time of the report. `reportTime` is rounded to an hour.
    #[serde(rename = "obsTime")]
    observed_at: i64,
    #[serde(rename = "rawOb")]
    raw: String,
    lat: Option<f64>,
    lon: Option<f64>,
    elev: Option<f32>,
}

/// Reports from an API response for the period and the number of invalid records.
pub fn parse_api(body: &[u8]) -> Result<(Vec<Report>, usize), ProviderError> {
    let (records, mut malformed) = records::<ApiReport>(body)?;
    let total = records.len();
    let reports = records.into_iter().filter_map(|r| {
        Some(Report {
            observed_at: DateTime::from_timestamp(r.observed_at, 0)?,
            station: r.station,
            raw: r.raw,
            lat: r.lat,
            lon: r.lon,
            elevation: r.elev,
        })
    });
    let reports: Vec<_> = reports.collect();
    malformed += total - reports.len();
    Ok((reports, malformed))
}

/// A station in the directory `stations.cache.json`.
#[derive(Debug, Deserialize)]
struct ApiStation {
    #[serde(rename = "icaoId")]
    icao: Option<String>,
    #[serde(rename = "wmoId")]
    wmo: Option<String>,
    /// May be `null`.
    site: Option<String>,
    lat: f64,
    lon: f64,
    elev: Option<f32>,
    #[serde(rename = "siteType", default)]
    kinds: Vec<String>,
}

/// Airports of Europe.
#[derive(Debug, Default)]
pub struct Stations(HashMap<String, StationInfo>);

impl Stations {
    /// The directory: airports that send METAR are taken.
    pub fn parse(json: &[u8]) -> Result<Self, ProviderError> {
        let mut known = Self::default();
        for station in records::<ApiStation>(json)?.0 {
            let Some(icao) = station.icao else { continue };
            if station.kinds.iter().any(|k| k == "METAR") {
                let place = (Some(station.lat), Some(station.lon), station.elev);
                let name = station.site.unwrap_or_else(|| icao.clone());
                known.insert(&icao, name, place, station.wmo);
            }
        }
        if known.0.is_empty() {
            return Err(ProviderError::Format("no European stations".to_owned()));
        }
        Ok(known)
    }

    fn insert(
        &mut self,
        icao: &str,
        name: String,
        (lat, lon, elevation): (Option<f64>, Option<f64>, Option<f32>),
        wmo: Option<String>,
    ) -> bool {
        let (Some(lat), Some(lon)) = (lat, lon) else {
            return false;
        };
        if !is_european(icao, lat, lon) {
            return false;
        }
        let info = StationInfo {
            id: StationId::new(Source::Metar.station_prefix(), icao),
            source: Source::Metar,
            name,
            lat,
            lon,
            elevation,
            aliases: StationAliases {
                icao: Some(icao.to_owned()),
                wmo,
                ..StationAliases::default()
            },
        };
        self.0.insert(icao.to_owned(), info);
        true
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &StationInfo> {
        self.0.values()
    }

    /// Station codes in alphabetical order.
    pub fn codes(&self) -> Vec<String> {
        let mut codes: Vec<_> = self.0.keys().cloned().collect();
        codes.sort_unstable();
        codes
    }

    /// An observation from a report. `None`: the station is not ours, its location is unknown or
    /// there are no values. A station that is not in the directory is remembered with the location
    /// from the report itself.
    pub fn observation(
        &mut self,
        report: &Report,
        fetched_at: DateTime<Utc>,
    ) -> Option<Observation> {
        let icao = &report.station;
        if !self.0.contains_key(icao) {
            let place = (report.lat, report.lon, report.elevation);
            if !self.insert(icao, icao.clone(), place, None) {
                return None;
            }
        }
        let station = self.0.get(icao)?;
        let metrics = parse_report(&report.raw, station.elevation.or(report.elevation));
        (!metrics.is_empty()).then(|| Observation {
            station: station.id.clone(),
            source: Source::Metar,
            observed_at: report.observed_at,
            fetched_at,
            metrics,
        })
    }
}

/// Whether the airport is European: an ICAO code begins with a region and a country, but overseas
/// territories may have a European one (EGYP is the Falkland Islands), so we look at the location
/// too.
fn is_european(icao: &str, lat: f64, lon: f64) -> bool {
    let code = icao.as_bytes();
    if code.len() != 4 || !code.iter().all(u8::is_ascii_alphanumeric) {
        return false;
    }
    let region = match (code[0], code[1]) {
        // Iceland, Kosovo.
        (b'B', b'I' | b'K') => true,
        // LL is Israel, LV is Palestine.
        (b'L', country) => !matches!(country, b'L' | b'V'),
        (b'E', _) => true,
        // The European part of Russia (not UE, UH, UI, UN, US, UO), Ukraine, Belarus, Moldova, the
        // Caucasus.
        (b'U', b'B' | b'D' | b'G' | b'K' | b'L' | b'M' | b'R' | b'U' | b'W') => true,
        // The Canary Islands, Ceuta and Melilla.
        (b'G', b'C' | b'E') => true,
        _ => false,
    };
    region && lat > 27.0 && lat < 82.0 && lon > -32.0 && lon < 60.0
}

/// Values from the text of a report. `elevation` is the height of the aerodrome: a report has only
/// QNH.
pub fn parse_report(raw: &str, elevation: Option<f32>) -> Metrics {
    let mut metrics = Metrics::default();
    let mut set = |metric: Metric, value: f64, unit: &str| {
        let value = to_si(metric, value, unit).ok();
        *metric.slot(&mut metrics) = value.filter(|v| metric.is_plausible(*v));
    };
    let mut started = false;
    let mut wind_seen = false;
    let mut visibility_seen = false;
    for group in raw.trim_end_matches(['=', '$']).split_ascii_whitespace() {
        // After this comes a two-hour forecast or remarks.
        if matches!(group, "NOSIG" | "TEMPO" | "BECMG" | "RMK") {
            break;
        }
        if !started {
            // Kind of report and station. There may be no wind group, so we count from the time.
            started = is_time(group);
            continue;
        }
        if let Some(wind) = Wind::parse(group).filter(|_| !wind_seen) {
            wind_seen = true;
            if let Some(speed) = wind.speed {
                set(Metric::WindSpeed, speed, wind.unit);
            }
            if let Some(direction) = wind.direction {
                set(Metric::WindDirection, direction, "°");
            }
        } else if group == "CAVOK" {
            visibility_seen = true;
            set(Metric::Visibility, 10_000.0, "m");
        } else if let Some(metres) = visibility(group).filter(|_| !visibility_seen) {
            // The first one is the prevailing visibility; the next one (`1200NE`, `0800`) is the
            // minimum.
            visibility_seen = true;
            set(Metric::Visibility, metres, "m");
        } else if let Some((temperature, dew_point)) = temperatures(group) {
            set(Metric::Temperature, temperature, "°C");
            if let Some(dew_point) = dew_point {
                set(Metric::DewPoint, dew_point, "°C");
            }
        } else if let (Some(qnh), Some(elevation)) = (qnh(group), elevation) {
            set(
                Metric::PressureStation,
                station_pressure(qnh, f64::from(elevation)),
                "hPa",
            );
        }
    }
    metrics
}

/// `222030Z`: day of the month and time.
fn is_time(group: &str) -> bool {
    let digits = group.strip_suffix('Z').and_then(number);
    digits.is_some() && group.len() == 7
}

struct Wind {
    /// `None`: variable (VRB) or unknown.
    direction: Option<f64>,
    speed: Option<f64>,
    unit: &'static str,
}

impl Wind {
    /// `32009KT`, `VRB03MPS`, `24015G27KT`, `/////KT`.
    fn parse(group: &str) -> Option<Self> {
        let (value, unit) = [("KT", "kt"), ("MPS", "m/s"), ("KMH", "km/h")]
            .into_iter()
            .find_map(|(suffix, unit)| Some((group.strip_suffix(suffix)?, unit)))?;
        let (direction, speed) = value.split_at_checked(3)?;
        let known = direction == "VRB" || direction == "///" || number(direction).is_some();
        let speed = speed.split_once('G').map_or(speed, |(mean, _)| mean);
        known.then(|| Self {
            direction: number(direction),
            speed: number(speed),
            unit,
        })
    }
}

/// Digits only: `parse` would accept a sign too.
fn number(text: &str) -> Option<f64> {
    let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    digits.then(|| text.parse().ok()).flatten()
}

/// `0800`, `9999`, `9999NDV`. 9999 is "10 km or more".
fn visibility(group: &str) -> Option<f64> {
    let digits = group.strip_suffix("NDV").unwrap_or(group);
    let metres = number(digits).filter(|_| digits.len() == 4)?;
    Some(if metres == 9_999.0 { 10_000.0 } else { metres })
}

/// `05/M02`: temperature and dew point, whole degrees.
fn temperatures(group: &str) -> Option<(f64, Option<f64>)> {
    let (temperature, dew_point) = group.split_once('/')?;
    let degrees = |text: &str| {
        let (sign, digits) = match text.strip_prefix('M') {
            Some(digits) => (-1.0, digits),
            None => (1.0, text),
        };
        // `+ 0.0`: otherwise `M00` would give −0.
        number(digits)
            .filter(|_| digits.len() == 2)
            .map(|n| sign * n + 0.0)
    };
    Some((degrees(temperature)?, degrees(dew_point)))
}

/// `Q1019` is hPa, `A2996` is hundredths of an inch of mercury (American bases).
fn qnh(group: &str) -> Option<f64> {
    let (unit, digits) = group.split_at_checked(1)?;
    let value = number(digits).filter(|_| digits.len() == 4)?;
    match unit {
        "Q" => Some(value),
        "A" => Some(value * 0.338_638_9),
        _ => None,
    }
}

/// Pressure at the aerodrome by QNH. QNH is defined as the pressure at the aerodrome reduced to sea
/// level by the standard atmosphere, so the reverse conversion is exact, within the rounding of QNH
/// itself (down to a whole hPa). QNH must not be passed off as pressure at sea level: that one is
/// reduced by the real temperature, and the difference reaches several hPa.
fn station_pressure(qnh: f64, elevation: f64) -> f64 {
    // The exponent g·M / (R·L) and the lapse rate 0.0065 K/m of the standard atmosphere (ICAO Doc
    // 7488).
    const EXPONENT: f64 = 5.255_88;
    const LAPSE: f64 = 0.006_5;
    const T0: f64 = 288.15;
    const P0: f64 = 1_013.25;
    let qnh_altitude = T0 / LAPSE * (1.0 - (qnh / P0).powf(1.0 / EXPONENT));
    P0 * (1.0 - LAPSE * (elevation + qnh_altitude) / T0).powf(EXPONENT)
}
