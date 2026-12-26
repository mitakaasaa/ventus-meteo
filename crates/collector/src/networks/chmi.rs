//! ČHMÚ (Czechia): `https://opendata.chmi.cz/meteorology/climate/now/`.
//!
//! A file is a station and a day (UTC) with all ten-minute periods since midnight. Once an hour,
//! 1–3 minutes after its beginning, all ~470 files are rewritten: six new ten-minute periods
//! appear. So measurements are 10–70 minutes late, and the files are downloaded only after a new
//! issue. The current day and the two previous ones are kept.
//!
//! Precipitation is labelled with the end of its ten minutes. Each value has a quality code
//! ([`accepted`]).

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Utc};
use reqwest::Url;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::value::RawValue;
use tokio::task::JoinSet;
use ventus_core::{Metric, Source, StationInfo};

use super::readings::Station;
use super::{Http, Readings};
use crate::files::{FileCache, check_listing};
use crate::{ProviderError, Span};

/// Two days of the whole network: around midnight and when catching up both are needed. A parsed
/// file is up to 7 KB.
const CACHED_FILES: usize = 950;
/// How many files to download at a time: this way the whole network takes 15 seconds.
const PARALLEL: usize = 6;
/// An issue counts as finished when no new files appear for this many minutes.
const SETTLED: TimeDelta = TimeDelta::minutes(4);
/// Each day has a station directory of its own: right after midnight there is no new one yet, and
/// yesterday's is taken.
const LISTS_TO_TRY: u64 = 2;

const METRICS: [(&str, Metric, &str); 5] = [
    ("T", Metric::Temperature, "°C"),
    ("H", Metric::RelativeHumidity, "%"),
    // 10-minute mean (`F` and `D` are instantaneous).
    ("Fprum", Metric::WindSpeed, "m/s"),
    ("Dprum", Metric::WindDirection, "°"),
    ("P", Metric::PressureStation, "hPa"),
];
const RAIN: &str = "SRA10M";

/// Quality codes: 0 is good, 1 suspicious, 2 bad, 3 an estimate instead of a measurement, 4
/// missing, 5 not checked yet (almost all fresh ones).
fn accepted(quality: f64) -> bool {
    quality == 0.0 || quality == 5.0
}

/// A file in the folder listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub href: String,
    pub day: NaiveDate,
    pub published_at: DateTime<Utc>,
}

/// The last folder listing and the downloaded files.
pub(super) struct Files {
    listing: Vec<FileEntry>,
    listed_at: DateTime<Utc>,
    files: FileCache<File>,
}

impl Default for Files {
    fn default() -> Self {
        Self {
            listing: Vec::new(),
            listed_at: DateTime::UNIX_EPOCH,
            files: FileCache::new("chmi", CACHED_FILES),
        }
    }
}

impl Files {
    pub async fn read(&mut self, http: &Http, span: Span) -> Result<Readings, ProviderError> {
        let now = Utc::now();
        if !self.is_current(now) {
            let folder = http.url("data/")?;
            let html = http.get(folder.clone()).await?;
            let listing = parse_listing(&String::from_utf8_lossy(&html));
            check_listing(&listing, &folder)?;
            self.listing = listing;
            self.listed_at = now;
        }
        let mut urls = Vec::new();
        for entry in &self.listing {
            if span.from.date_naive() <= entry.day && entry.day <= span.to.date_naive() {
                let mut url = http.url(&format!("data/{}", entry.href))?;
                // A file is rewritten under the same name: each issue has its own key in the cache.
                // This part of the address is not sent to the server.
                url.set_fragment(Some(&entry.published_at.timestamp().to_string()));
                urls.push(url);
            }
        }
        let downloaded = self.download(http, &urls).await;
        self.files.evict(urls.iter());
        if let Err(error) = downloaded {
            // The files may have been rewritten or removed (at midnight): read the list anew.
            self.listing.clear();
            return Err(error);
        }
        let mut readings = Readings::new(Source::Chmi);
        for (file, _) in urls.iter().filter_map(|url| self.files.get(url)) {
            file.add_to(&mut readings, span);
        }
        Ok(readings)
    }

    /// There has been no new issue yet: there is no reason to reread the listing (0.4 MB).
    fn is_current(&self, now: DateTime<Utc>) -> bool {
        let hour = |at: DateTime<Utc>| at.timestamp().div_euclid(3_600);
        let last_day = self.listing.iter().map(|f| f.day).max();
        let files = self.listing.iter().filter(|f| Some(f.day) == last_day);
        let updated = files
            .clone()
            .filter(|f| hour(f.published_at) == hour(now))
            .count();
        let newest = self.listing.iter().map(|f| f.published_at).max();
        // Most and not all: the file of a closed station will never be updated.
        updated * 2 > files.count() && newest.is_some_and(|at| self.listed_at - at >= SETTLED)
    }

    async fn download(&mut self, http: &Http, urls: &[Url]) -> Result<(), ProviderError> {
        self.files.begin_many(urls.len());
        let missing: Vec<Url> = urls
            .iter()
            .filter(|url| !self.files.contains(url))
            .cloned()
            .collect();
        let mut missing = missing.into_iter();
        let mut running = JoinSet::new();
        loop {
            while running.len() < PARALLEL
                && let Some(url) = missing.next()
            {
                let http = http.clone();
                running.spawn(async move {
                    let body = http.get(url.clone()).await;
                    let file = body.and_then(|body| File::parse(&body));
                    (url, file)
                });
            }
            let Some(done) = running.join_next().await else {
                break;
            };
            let (url, file) = done.map_err(|e| ProviderError::Format(e.to_string()))?;
            self.files.accept(&url, file)?;
        }
        self.files.finish().map(drop)
    }
}

/// Files of ten-minute data from the nginx listing: `<a
/// href="10m-0-203-0-42108066001-20261223.json">…</a>   23-Dec-2026 21:03   8873`.
pub fn parse_listing(html: &str) -> Vec<FileEntry> {
    let rows = html.split("<a href=\"").skip(1);
    rows.filter_map(|row| {
        let (href, rest) = row.split_once('"')?;
        let name = href.strip_prefix("10m-")?.strip_suffix(".json")?;
        // Without `/`: a link must not lead outside the folder.
        if name.contains('/') {
            return None;
        }
        let day = NaiveDate::parse_from_str(name.rsplit_once('-')?.1, "%Y%m%d").ok()?;
        let time = rest.split_once("</a>")?.1.trim_start().get(..17)?;
        let time = NaiveDateTime::parse_from_str(time, "%d-%b-%Y %H:%M").ok()?;
        Some(FileEntry {
            href: href.to_owned(),
            day,
            published_at: time.and_utc(),
        })
    })
    .collect()
}

/// The wrapper of all files: a table inside two `data`.
#[derive(Deserialize)]
struct Document<'a> {
    #[serde(borrow)]
    data: Outer<'a>,
}

#[derive(Deserialize)]
struct Outer<'a> {
    #[serde(borrow)]
    data: Table<'a>,
}

#[derive(Deserialize)]
struct Table<'a> {
    header: String,
    #[serde(borrow)]
    values: Vec<&'a RawValue>,
}

fn table<'a>(body: &'a [u8], header: &str) -> Result<Vec<&'a RawValue>, ProviderError> {
    let table = serde_json::from_slice::<Document>(body)?.data.data;
    if table.header != header {
        let found = table.header;
        return Err(ProviderError::Format(format!("unexpected header {found}")));
    }
    Ok(table.values)
}

/// Station, quantity, time, value, flag, quality.
#[derive(Deserialize)]
struct Row<'a>(
    #[serde(borrow)] &'a str,
    &'a str,
    DateTime<Utc>,
    // A missing value is an empty string.
    serde_json::Value,
    IgnoredAny,
    f64,
);

/// Quantities of a file: an index in [`METRICS`] or precipitation.
const RAIN_COLUMN: u8 = METRICS.len() as u8;

/// Measurements of one station for a day: the cache has hundreds of thousands of them, so the time
/// is the minute of the day.
#[derive(Debug, Default)]
pub struct File {
    station: String,
    midnight: DateTime<Utc>,
    /// Minute of the day, quantity, value.
    values: Vec<(u16, u8, f32)>,
    /// Minutes of the values that did not pass quality control.
    refused: Vec<u16>,
    malformed: usize,
}

impl File {
    pub fn parse(body: &[u8]) -> Result<Self, ProviderError> {
        let mut file = Self::default();
        for row in table(body, "STATION,ELEMENT,DT,VAL,FLAG,QUALITY")? {
            let Ok(Row(station, element, at, value, _, quality)) = serde_json::from_str(row.get())
            else {
                file.malformed += 1;
                continue;
            };
            let column = match METRICS.iter().position(|(name, ..)| *name == element) {
                Some(index) => index as u8,
                None if element == RAIN => RAIN_COLUMN,
                None => continue,
            };
            let Some(value) = value.as_f64() else {
                continue;
            };
            if file.station.is_empty() {
                file.station = station.to_owned();
                file.midnight = at.date_naive().and_time(NaiveTime::MIN).and_utc();
            }
            let minute = (at - file.midnight).num_minutes();
            let Some(minute) = u16::try_from(minute).ok().filter(|m| *m <= 24 * 60) else {
                file.malformed += 1;
                continue;
            };
            if accepted(quality) {
                file.values.push((minute, column, value as f32));
            } else {
                file.refused.push(minute);
            }
        }
        file.values.shrink_to_fit();
        Ok(file)
    }

    /// Measurements for the period go into `readings`.
    pub fn add_to(&self, readings: &mut Readings, span: Span) {
        let time = |minute: u16| {
            let at = self.midnight + TimeDelta::minutes(i64::from(minute));
            (span.from..span.to).contains(&at).then_some(at)
        };
        readings.malformed += self.malformed;
        readings.dropped_values += self.refused.iter().filter_map(|m| time(*m)).count();
        if self.values.is_empty() {
            return;
        }
        let Some(station) = readings.listed(&self.station) else {
            return;
        };
        for (minute, column, value) in &self.values {
            let Some(at) = time(*minute) else {
                continue;
            };
            match METRICS.get(usize::from(*column)) {
                Some((_, metric, unit)) => {
                    readings.set(&station, at, *metric, f64::from(*value), unit);
                }
                None => readings.rain(&station, at, f64::from(*value)),
            }
        }
    }
}

/// The directory for the current day.
pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    let today = Utc::now().date_naive();
    let mut last = None;
    for back in 0..LISTS_TO_TRY {
        let day = today - chrono::Days::new(back);
        let url = http.url(&format!("metadata/meta1-{}.json", day.format("%Y%m%d")))?;
        match http.get(url).await {
            Ok(body) => return parse_stations(&body),
            Err(error @ ProviderError::Status { status: 404, .. }) => last = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last.unwrap_or(ProviderError::NoData))
}

/// WIGOS id, network code, name, longitude, latitude, height, working since when.
#[derive(Deserialize)]
struct Place(
    String,
    IgnoredAny,
    String,
    f64,
    f64,
    Option<f64>,
    IgnoredAny,
);

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, ProviderError> {
    let rows = table(
        body,
        "WSI,GH_ID,FULL_NAME,GEOGR1,GEOGR2,ELEVATION,BEGIN_DATE",
    )?;
    let stations = rows.into_iter().filter_map(|row| {
        let Place(code, _, name, lon, lat, elevation, _) = serde_json::from_str(row.get()).ok()?;
        // The list has Reykjavik too.
        if !(48.0..=51.5).contains(&lat) || !(12.0..=19.0).contains(&lon) {
            return None;
        }
        Station {
            code: &code,
            name: &name,
            lat,
            lon,
            elevation,
            wmo: Some(&code),
        }
        .info(Source::Chmi)
    });
    Ok(stations.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(time: &str) -> DateTime<Utc> {
        format!("2026-12-{time}:00Z").parse().expect("time")
    }

    /// Files for the day `day` published at these moments.
    fn edition(day: u32, published: &[&str]) -> Vec<FileEntry> {
        let entry = |at: &&str| FileEntry {
            href: "10m-x-20261223.json".to_owned(),
            day: NaiveDate::from_ymd_opt(2026, 12, day).expect("day"),
            published_at: utc(at),
        };
        published.iter().map(entry).collect()
    }

    #[track_caller]
    fn check(listing: &[Vec<FileEntry>], listed_at: &str, now: &str, current: bool) {
        let files = Files {
            listing: listing.concat(),
            listed_at: utc(listed_at),
            ..Files::default()
        };
        assert_eq!(files.is_current(utc(now)), current, "{listed_at}, {now}");
    }

    #[test]
    fn listing_is_read_until_the_edition_is_complete() {
        assert!(!Files::default().is_current(utc("23T14:30")));
        let edition = [edition(23, &["23T14:01", "23T14:02", "23T14:03"])];
        check(&edition, "23T14:03", "23T14:05", false);
        check(&edition, "23T14:06", "23T14:08", false);
        check(&edition, "23T14:07", "23T14:09", true);
        check(&edition, "23T14:07", "23T14:59", true);
        check(&edition, "23T14:07", "23T15:00", false);
        // The same hour but of the next day.
        check(&edition, "23T14:07", "24T14:30", false);
    }

    #[test]
    fn late_or_partial_edition_is_waited_for() {
        let previous = [edition(23, &["23T13:01", "23T13:02", "23T13:03"])];
        check(&previous, "23T14:20", "23T14:22", false);
        let partial = [edition(23, &["23T14:20", "23T13:02", "23T13:03"])];
        check(&partial, "23T14:26", "23T14:28", false);
        // And a closed station does not make us wait.
        let closed = [edition(23, &["23T14:01", "23T14:02", "22T09:03"])];
        check(&closed, "23T14:08", "23T14:10", true);
    }

    /// The last issue of the past day comes at 00:01–00:03, the files of the new one at 01:00.
    #[test]
    fn midnight_edition_closes_the_previous_day() {
        let old = edition(23, &["24T00:01", "24T00:02", "24T00:03"]);
        check(std::slice::from_ref(&old), "24T00:07", "24T00:30", true);
        check(std::slice::from_ref(&old), "24T00:07", "24T01:00", false);
        let new = edition(24, &["24T01:01", "24T01:02", "24T01:03"]);
        check(
            &[old.clone(), new[..1].to_vec()],
            "24T01:02",
            "24T01:03",
            false,
        );
        check(&[old, new], "24T01:08", "24T01:10", true);
    }
}
