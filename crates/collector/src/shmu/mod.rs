//! SHMU (Slovak Hydrometeorological Institute): open one-minute data of automatic stations,
//! `https://opendata.shmu.sk/meteorology/climate/now/data/`.
//!
//! Specifics of the source (more in `docs/develop/source-notes/shmu.md`):
//! - a file for the whole network every 5 minutes with the minutes that the previous ones did not
//!   have: each station has its own ~5 (2–15 minutes late, after an outage up to over an hour). So
//!   a period also needs the files published after its end ([`LATENESS`]);
//! - names of files and folders are in local time, rows are in UTC. Files are looked up by the
//!   publication time from the folder listing;
//! - there are no coordinates: the station directory is in `stations.csv`;
//! - there is no hourly precipitation, dew point or two-minute wind: they are computed from
//!   one-minute values ([`parse::assemble`]). There are no quality flags.

mod parse;

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use reqwest::{StatusCode, Url};
use ventus_core::{Batch, Observation, Source, StationInfo};

pub use parse::{
    Assembled, File, FileEntry, Row, Stations, assemble, folders, parse_file, parse_listing,
};

use crate::emitted::Emitted;
use crate::files::{FileCache, check_listing};
use crate::{Provider, ProviderError, Span, batch_of, config_delta, http};

/// How much of the past to take per request: 24 files (0.3 MB each) and ~30 more for precipitation
/// of the hour before the start and for late rows; a neighbouring request gets them from the cache.
const FETCH_SPAN: TimeDelta = TimeDelta::hours(2);
/// How much later than its minute a row gets into a file: usually up to 15 min, but after the
/// outage of the source on 18 Dec 2026 up to ~70.
const LATENESS: TimeDelta = TimeDelta::minutes(90);
/// How much of the past is needed to compute hourly precipitation.
const LOOKBACK: TimeDelta = TimeDelta::hours(1);
/// Files in the cache: enough for [`Provider::fetch`] together with the polling window. The rows of
/// a file take ~50 KB.
const CACHED_FILES: usize = 100;
/// A file newer than this may not be fully written yet: if it cannot be parsed, we try again. An
/// old one will not change.
const SETTLED: TimeDelta = TimeDelta::minutes(10);

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct ShmuConfig {
    /// The folder with a folder per day, for example
    /// `https://opendata.shmu.sk/meteorology/climate/now/data/`.
    pub base_url: String,
    /// Length of the polling window back from the current moment. Must cover the publication delay.
    pub window: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

pub struct Shmu {
    client: reqwest::Client,
    base_url: Url,
    window: TimeDelta,
    stations: Stations,
    files: FileCache<File>,
    emitted: Emitted,
    /// Stations without coordinates that the log has already mentioned.
    reported: BTreeSet<u32>,
}

impl Shmu {
    pub fn new(config: ShmuConfig) -> Result<Self, ProviderError> {
        let window = config_delta("window", config.window)?;
        let stations = Stations::embedded().map_err(ProviderError::Format)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            client,
            base_url: http::base_url(&config.base_url)?,
            window,
            stations,
            files: FileCache::new("shmu", CACHED_FILES),
            emitted: Emitted::default(),
            reported: BTreeSet::new(),
        })
    }

    /// Files published in `[from, to]`, with links.
    async fn list(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<(Url, DateTime<Utc>)>, ProviderError> {
        let today = Utc::now().date_naive();
        let mut files = Vec::new();
        for day in folders(from, to) {
            let folder = http::join(&self.base_url, &format!("{}/", day.format("%Y%m%d")))?;
            let html = match http::get(&self.client, folder.clone()).await {
                Ok(html) => html,
                // The folder of the next day appears with its first file.
                Err(ProviderError::Status { status, .. })
                    if status == StatusCode::NOT_FOUND.as_u16() && day > today =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            let entries = parse_listing(&String::from_utf8_lossy(&html));
            check_listing(&entries, &folder)?;
            for entry in entries {
                if (from..=to).contains(&entry.published_at) {
                    files.push((http::join(&folder, &entry.href)?, entry.published_at));
                }
            }
        }
        // Oldest first: a repeated row is taken from the last file.
        files.sort_by_key(|(_, published_at)| *published_at);
        Ok(files)
    }

    /// A file from the network. An invalid one that will not change any more is empty: there is no
    /// reason to download it again.
    async fn download(
        &self,
        url: &Url,
        published_at: DateTime<Utc>,
    ) -> Result<File, ProviderError> {
        let body = http::get(&self.client, url.clone()).await?;
        let mut file = match parse_file(&body) {
            Ok(file) => file,
            Err(error) if Utc::now() - published_at >= SETTLED => {
                tracing::warn!(provider = self.name(), %url, %error, "file is malformed, skipped");
                return Ok(File::default());
            }
            Err(error) => return Err(error.into()),
        };
        if !file.time_is_utc(published_at) {
            tracing::error!(
                provider = self.name(),
                %url,
                %published_at,
                "row times are ahead of the publication time (is it still UTC?), file ignored"
            );
            return Ok(File::default());
        }
        file.drop_future(published_at);
        Ok(file)
    }

    /// Observations for `[from, to)`: downloads the files that are not in the cache. An error of
    /// any of them is an error of the whole request, but what has been downloaded stays in the
    /// cache; for files that cannot be downloaded see [`FileCache::accept`].
    async fn collect(
        &mut self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(Assembled, Stats), ProviderError> {
        let started = Instant::now();
        let files = self.list(from - LOOKBACK, to + LATENESS).await?;
        let mut stats = Stats {
            files: files.len(),
            ..Stats::default()
        };
        self.files.begin();
        for (url, published_at) in &files {
            if self.files.contains(url) {
                continue;
            }
            let file = self.download(url, *published_at).await;
            stats.malformed += file.as_ref().map_or(0, |file| file.malformed);
            self.files.accept(url, file)?;
        }
        let downloads = self.files.finish()?;
        stats.downloaded = downloads.downloaded;
        stats.skipped = downloads.skipped;
        let urls = files.iter().map(|(url, _)| url);
        let rows = urls
            .filter_map(|url| self.files.get(url))
            .flat_map(|(file, fetched_at)| file.rows.iter().map(move |row| (row, fetched_at)));
        let assembled = assemble(rows, &self.stations, from, to);
        self.files.evict(files.iter().map(|(url, _)| url));

        for &station in &assembled.unknown {
            if self.reported.insert(station) {
                tracing::warn!(
                    provider = "shmu",
                    station,
                    "station has no coordinates in stations.csv, its data is ignored"
                );
            }
        }
        stats.elapsed = started.elapsed();
        Ok((assembled, stats))
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(Source::Shmu, observations, self.stations.iter())
    }
}

#[derive(Debug, Default)]
struct Stats {
    files: usize,
    downloaded: usize,
    skipped: usize,
    malformed: usize,
    elapsed: Duration,
}

impl Provider for Shmu {
    fn name(&self) -> &'static str {
        "shmu"
    }

    fn source(&self) -> Source {
        Source::Shmu
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        Ok(self.stations.iter().cloned().collect())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let now = Utc::now();
        let from = now - self.window;
        let (assembled, stats) = self.collect(from, now).await?;
        let rows = assembled.observations.len();
        if rows == 0 {
            return Err(ProviderError::NoData);
        }
        let mut observations = assembled.observations;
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
            dropped_values = assembled.dropped_values,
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
        let (assembled, stats) = self.collect(span.from, span.to).await?;
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            files = stats.files,
            downloaded = stats.downloaded,
            skipped = stats.skipped,
            observations = assembled.observations.len(),
            malformed = stats.malformed,
            dropped_values = assembled.dropped_values,
            elapsed_ms = stats.elapsed.as_millis() as u64,
            "archive fetched"
        );
        Ok(self.batch(assembled.observations))
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// All stations are one-minute ones.
    fn step(&self) -> TimeDelta {
        TimeDelta::minutes(1)
    }
}
