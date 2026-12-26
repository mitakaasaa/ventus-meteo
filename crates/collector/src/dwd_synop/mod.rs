//! SYNOP reports of the weather services of Europe published by DWD:
//! `https://opendata.dwd.de/weather/weather_reports/synoptic/`.
//!
//! The weather services of the world exchange reports once an hour (some of them every 3 or 6
//! hours); DWD puts what it receives into files. Specifics (more in
//! `docs/develop/source-notes/dwd-synop.md`):
//! - a file every ~5 minutes with the reports of all countries mixed together, the archive is a
//!   day. The `international` folder has the whole world, `germany` the German stations, most of
//!   them every 10 minutes;
//! - the same data comes in two forms: BUFR ([`report`]) and text ([`fm12`]). The text has
//!   countries that BUFR lacks (Bulgaria, Moldova), but it is less accurate and has no coordinates;
//! - reports are late: almost all by up to half an hour, a few by up to an hour and a half
//!   ([`LATENESS`]);
//! - there are no quality flags.

mod fm12;
mod report;
mod stations;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use reqwest::Url;
use ventus_core::{Batch, Metrics, Observation, Source, StationInfo};

pub use fm12::parse_text;
pub use report::{File, Report, parse_bufr};
pub use stations::{Key, Place, Stations};

use crate::bufr::Tables;
use crate::emitted::Emitted;
use crate::files::{FileCache, check_listing};
use crate::rain::TenMinuteRain;
use crate::{Provider, ProviderError, Span, batch_of, config_delta, http};

/// How much of the past to take per request: ~70 files of 50–250 KB and as many more for
/// precipitation of the hour before the start and for late reports; a neighbouring request gets
/// them from the cache.
const FETCH_SPAN: TimeDelta = TimeDelta::hours(3);
/// How much later than its measurement time a report gets into a file. Only a few come after 90
/// minutes.
const LATENESS: TimeDelta = TimeDelta::minutes(90);
/// How much of the past is needed to compute hourly precipitation. This also covers files published
/// before the measurement time: stations send the 18:00 report as early as 17:50.
const LOOKBACK: TimeDelta = TimeDelta::hours(1);
/// Files stay for a day.
const ARCHIVE_DEPTH: TimeDelta = TimeDelta::hours(23);
/// Files in the cache: [`Provider::fetch`] together with the polling window.
const CACHED_FILES: usize = 300;
/// A file newer than this may not be fully written yet: if it breaks off, we try again.
const SETTLED: TimeDelta = TimeDelta::minutes(10);
const FOLDERS: [&str; 2] = ["international/", "germany/"];

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct DwdSynopConfig {
    /// The folder with the folders `international` and `germany`.
    pub base_url: String,
    /// Length of the polling window back from the current moment. Must cover the delay of the
    /// reports.
    pub window: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

pub struct DwdSynop {
    client: reqwest::Client,
    base_url: Url,
    window: TimeDelta,
    tables: Tables,
    stations: Stations,
    files: FileCache<File>,
    emitted: Emitted,
}

/// Kind of file. The order is the merge order: BUFR values are more accurate, and they are the ones
/// that stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Text,
    Bufr,
}

/// A report file in the folder listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    pub href: String,
    pub kind: Kind,
    pub published_at: DateTime<Utc>,
}

/// Files from the nginx listing: `<a href="name">…</a>   22-Dec-2026 19:17:05   size`. The name in
/// the link text is cut, so it is taken from `href`.
pub fn parse_listing(html: &str) -> Vec<FileEntry> {
    html.split("<a href=\"")
        .skip(1)
        .filter_map(|row| {
            let (href, rest) = row.split_once('"')?;
            // Without `/`: a link must not lead outside the folder. `latest` is a copy of the last
            // one.
            if href.contains('/') || href.contains("latest") {
                return None;
            }
            let kind = if href.contains("synop_bufr") && href.ends_with(".bin") {
                Kind::Bufr
            } else if href.contains("-synop-") && href.ends_with(".txt") {
                Kind::Text
            } else {
                return None;
            };
            let time = rest.split_once("</a>")?.1.trim_start().get(..20)?;
            let time = NaiveDateTime::parse_from_str(time, "%d-%b-%Y %H:%M:%S").ok()?;
            Some(FileEntry {
                href: href.to_owned(),
                kind,
                published_at: time.and_utc(),
            })
        })
        .collect()
}

/// Assembles observations for `[from, to)` from reports that go in the merge order: the same one is
/// sent several times and in parts. Where a station gave no hourly precipitation, it is the sum of
/// the ten-minute values.
pub fn assemble<'a>(
    reports: impl IntoIterator<Item = (&'a Report, DateTime<Utc>)>,
    stations: &Stations,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Vec<Observation> {
    // The values and when the last of the reports was received.
    type Merged = (Metrics, DateTime<Utc>);
    let mut merged: BTreeMap<(&Key, DateTime<Utc>), Merged> = BTreeMap::new();
    let mut rain = TenMinuteRain::default();
    for (report, fetched_at) in reports {
        let at = report.observed_at;
        if let Some(mm) = report.rain_10min {
            rain.insert(&report.station, at, mm);
        }
        if (from..to).contains(&at) {
            let (metrics, fetched) = merged.entry((&report.station, at)).or_default();
            metrics.merge_from(&report.metrics);
            *fetched = fetched_at.max(*fetched);
        }
    }
    let observations = merged
        .into_iter()
        .filter_map(|((key, at), (metrics, fetched_at))| {
            let mut metrics = metrics;
            if metrics.precipitation_1h.is_none() {
                metrics.precipitation_1h = rain.hour(key, at);
            }
            let station = stations.get(key)?;
            (!metrics.is_empty()).then(|| Observation {
                station: station.id.clone(),
                source: station.source,
                observed_at: at,
                fetched_at,
                metrics,
            })
        });
    observations.collect()
}

#[derive(Debug, Default)]
struct Stats {
    files: usize,
    downloaded: usize,
    skipped: usize,
    malformed: usize,
    dropped_values: usize,
    elapsed: Duration,
}

impl DwdSynop {
    pub fn new(config: DwdSynopConfig) -> Result<Self, ProviderError> {
        let window = config_delta("window", config.window)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            client,
            base_url: http::base_url(&config.base_url)?,
            window,
            tables: Tables::embedded().map_err(|e| ProviderError::Format(e.to_string()))?,
            stations: Stations::embedded(Source::DwdSynop).map_err(ProviderError::Format)?,
            files: FileCache::new("dwd-synop", CACHED_FILES),
            emitted: Emitted::default(),
        })
    }

    /// Files published in `[from, to]`, in the merge order.
    async fn list(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Url, FileEntry)>, ProviderError> {
        let mut files = Vec::new();
        for folder in FOLDERS {
            let folder = http::join(&self.base_url, folder)?;
            let html = http::get(&self.client, folder.clone()).await?;
            let entries = parse_listing(&String::from_utf8_lossy(&html));
            check_listing(&entries, &folder)?;
            for entry in entries {
                if (from..=to).contains(&entry.published_at) {
                    files.push((http::join(&folder, &entry.href)?, entry));
                }
            }
        }
        files.sort_by(|(_, a), (_, b)| {
            (a.kind, a.published_at, &a.href).cmp(&(b.kind, b.published_at, &b.href))
        });
        Ok(files)
    }

    async fn download(&mut self, url: &Url, entry: &FileEntry) -> Result<File, ProviderError> {
        let body = http::get(&self.client, url.clone()).await?;
        let file = match entry.kind {
            Kind::Bufr => parse_bufr(&body, &self.tables, &mut self.stations),
            Kind::Text => {
                let text = String::from_utf8_lossy(&body);
                parse_text(&text, entry.published_at, &self.stations)
            }
        };
        if file.truncated && Utc::now() - entry.published_at < SETTLED {
            return Err(ProviderError::Format(format!("{url} is truncated")));
        }
        Ok(file)
    }

    /// Observations for `[from, to)`: downloads the files that are not in the cache. For files that
    /// cannot be downloaded see [`FileCache::accept`].
    async fn collect(
        &mut self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(Vec<Observation>, Stats), ProviderError> {
        let started = Instant::now();
        let files = self.list(from - LOOKBACK, to + LATENESS).await?;
        let mut stats = Stats {
            files: files.len(),
            ..Stats::default()
        };
        self.files.begin();
        // BUFR first: it tells about stations that are not in the directory, while the text has no
        // coordinates.
        for (url, entry) in files.iter().rev() {
            if self.files.contains(url) {
                continue;
            }
            let file = self.download(url, entry).await;
            if let Ok(file) = &file {
                stats.malformed += file.malformed;
                stats.dropped_values += file.dropped_values;
            }
            self.files.accept(url, file)?;
        }
        let downloads = self.files.finish()?;
        stats.downloaded = downloads.downloaded;
        stats.skipped = downloads.skipped;
        let reports = files
            .iter()
            .filter_map(|(url, _)| self.files.get(url))
            .flat_map(|(file, fetched_at)| file.reports.iter().map(move |r| (r, fetched_at)));
        let observations = assemble(reports, &self.stations, from, to);
        self.files.evict(files.iter().map(|(url, _)| url));
        stats.elapsed = started.elapsed();
        Ok((observations, stats))
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(Source::DwdSynop, observations, self.stations.iter())
    }
}

impl Provider for DwdSynop {
    fn name(&self) -> &'static str {
        "dwd-synop"
    }

    fn source(&self) -> Source {
        Source::DwdSynop
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        Ok(self.stations.iter().cloned().collect())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let now = Utc::now();
        let from = now - self.window;
        // The time of a report may be minutes later than its publication: such a report waits until
        // it comes.
        let (mut observations, stats) = self.collect(from, now).await?;
        let rows = observations.len();
        if rows == 0 {
            return Err(ProviderError::NoData);
        }
        observations.retain(|obs| self.emitted.is_news(obs));
        self.emitted.prune(from - TimeDelta::minutes(1));
        let batch = self.batch(observations);
        tracing::info!(
            provider = self.name(),
            files = stats.files,
            downloaded = stats.downloaded,
            skipped = stats.skipped,
            rows,
            new = batch.observations.len(),
            malformed = stats.malformed,
            dropped_values = stats.dropped_values,
            stations = batch.stations.len(),
            remembered = self.emitted.len(),
            elapsed_ms = stats.elapsed.as_millis() as u64,
            "poll done"
        );
        Ok(batch)
    }

    fn poll_window(&self) -> TimeDelta {
        self.window
    }

    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        let (observations, stats) = self.collect(span.from, span.to).await?;
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            files = stats.files,
            downloaded = stats.downloaded,
            skipped = stats.skipped,
            observations = observations.len(),
            malformed = stats.malformed,
            dropped_values = stats.dropped_values,
            elapsed_ms = stats.elapsed.as_millis() as u64,
            "archive fetched"
        );
        Ok(self.batch(observations))
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// German stations send every 10 minutes, the others once an hour or less often.
    fn step(&self) -> TimeDelta {
        TimeDelta::minutes(10)
    }

    fn archive_depth(&self) -> TimeDelta {
        ARCHIVE_DEPTH
    }
}
