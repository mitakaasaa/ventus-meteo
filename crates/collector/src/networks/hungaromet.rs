//! HungaroMet (Hungary): a file for the whole network every 10 minutes,
//! `https://odp.met.hu/weather/weather_reports/synoptic/hungary/10_minutes/csv/`.
//!
//! A file has the last ten-minute period and everything that changed in the day before it: late
//! rows and corrections. Files stay for a day, the name is the creation time in UTC. No value is
//! −999.

use std::io::Read;

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use flate2::read::DeflateDecoder;
use reqwest::Url;
use ventus_core::{Metric, Source};

use super::readings::Station;
use super::{Http, Readings};
use crate::files::{FileCache, check_listing};
use crate::{ProviderError, Span};

/// How much later than its ten-minute period a row gets into a file: usually 8 minutes, late ones
/// up to an hour. Anything later is a correction of old data, we do not look for those.
const LATENESS: TimeDelta = TimeDelta::minutes(60);
/// Files in the cache: [`Provider::fetch`](crate::Provider::fetch) takes ~30, a poll ~11.
const CACHED_FILES: usize = 60;
/// An unpacked file is never larger than this (now it is 0.1 MB).
const MAX_UNPACKED: u64 = 16 << 20;
const RAIN: &str = "r";

const METRICS: [(&str, Metric, &str); 6] = [
    ("t", Metric::Temperature, "°C"),
    ("u", Metric::RelativeHumidity, "%"),
    ("fs", Metric::WindSpeed, "m/s"),
    ("fsd", Metric::WindDirection, "°"),
    ("p", Metric::PressureStation, "hPa"),
    ("v", Metric::Visibility, "m"),
];

/// Recent files: a published one does not change.
pub(super) struct Files(FileCache<File>);

impl Default for Files {
    fn default() -> Self {
        Self(FileCache::new("hungaromet", CACHED_FILES))
    }
}

impl Files {
    pub async fn read(&mut self, http: &Http, span: Span) -> Result<Readings, ProviderError> {
        let folder = http.url("")?;
        let html = http.get(folder.clone()).await?;
        let listing = parse_listing(&String::from_utf8_lossy(&html));
        check_listing(&listing, &folder)?;
        let mut urls: Vec<Url> = Vec::new();
        for (name, published_at) in listing {
            if (span.from..=span.to + LATENESS).contains(&published_at) {
                urls.push(http.url(&name)?);
            }
        }
        self.0.begin();
        for url in &urls {
            if !self.0.contains(url) {
                let file = http.get(url.clone()).await;
                self.0
                    .accept(url, file.and_then(|body| File::parse(&body)))?;
            }
        }
        self.0.finish()?;
        let mut readings = Readings::new(Source::HungaroMet);
        // Oldest first: a corrected value comes from the last file.
        for (file, _) in urls.iter().filter_map(|url| self.0.get(url)) {
            file.add_to(&mut readings, span);
        }
        self.0.evict(urls.iter());
        Ok(readings)
    }
}

/// Files from the folder listing with their creation time, oldest first.
pub fn parse_listing(html: &str) -> Vec<(String, DateTime<Utc>)> {
    let mut files: Vec<_> = html
        .split("href=\"")
        .skip(1)
        .filter_map(|rest| {
            let name = rest.split('"').next()?;
            let stamp = name.strip_prefix("HABP_10M_SYNOP_")?;
            let stamp = stamp.strip_suffix(".csv.zip")?;
            let at = NaiveDateTime::parse_from_str(stamp, "%Y%m%d%H%M%S").ok()?;
            Some((name.to_owned(), at.and_utc()))
        })
        .collect();
    files.sort_by_key(|(_, at)| *at);
    files.dedup();
    files
}

/// The unpacked CSV: parsed on every read, it has only hundreds of rows.
#[derive(Debug)]
pub struct File(String);

impl File {
    /// A `*.csv.zip` file with a single CSV inside.
    pub fn parse(zip: &[u8]) -> Result<Self, ProviderError> {
        let csv = unzip(zip).ok_or_else(|| ProviderError::Format("bad zip file".to_owned()))?;
        let header = csv.lines().next().unwrap_or_default();
        if !header.trim_start().starts_with("Time;StationNumber;") {
            return Err(ProviderError::Format("unexpected header".to_owned()));
        }
        Ok(Self(csv))
    }

    /// Rows of the file for the period go into `readings`.
    pub fn add_to(&self, readings: &mut Readings, span: Span) {
        let mut lines = self.0.lines();
        let header = lines.next().unwrap_or_default().split(';');
        let header: Vec<&str> = header.map(str::trim).collect();
        for line in lines.filter(|line| !line.trim().is_empty()) {
            let fields: Vec<&str> = line.split(';').map(str::trim).collect();
            let time = NaiveDateTime::parse_from_str(fields[0], "%Y%m%d%H%M");
            let (Ok(time), true) = (time, fields.len() == header.len()) else {
                readings.malformed += 1;
                continue;
            };
            let at = time.and_utc();
            if at < span.from || at >= span.to {
                continue;
            }
            let number = |i: usize| fields.get(i).and_then(|f| f.parse::<f64>().ok());
            let station = Station {
                code: fields[1],
                name: fields.get(2).copied().unwrap_or_default(),
                lat: number(3).unwrap_or(f64::NAN),
                lon: number(4).unwrap_or(f64::NAN),
                elevation: number(5),
                wmo: None,
            };
            let Some(station) = readings.station(&station) else {
                continue;
            };
            for (name, value) in header.iter().zip(&fields).skip(6) {
                let Some(value) = value.parse::<f64>().ok().filter(|v| *v != -999.0) else {
                    continue;
                };
                if *name == RAIN {
                    readings.rain(&station, at, value);
                } else if let Some((_, metric, unit)) = METRICS.iter().find(|(n, ..)| n == name) {
                    readings.set(&station, at, *metric, value, unit);
                }
            }
        }
    }
}

/// The first file of a ZIP archive. We parse it ourselves because only the header has to be
/// skipped: the compression is ordinary deflate, and it shows by itself where the data ends.
fn unzip(zip: &[u8]) -> Option<String> {
    let header = zip.get(..30)?;
    let short = |at: usize| u16::from_le_bytes([header[at], header[at + 1]]);
    if !header.starts_with(b"PK\x03\x04") || short(8) != 8 {
        return None;
    }
    let data = zip.get(30 + usize::from(short(26)) + usize::from(short(28))..)?;
    let mut csv = Vec::new();
    let read = DeflateDecoder::new(data)
        .take(MAX_UNPACKED + 1)
        .read_to_end(&mut csv)
        .ok()?;
    (read as u64 <= MAX_UNPACKED).then(|| String::from_utf8_lossy(&csv).into_owned())
}
