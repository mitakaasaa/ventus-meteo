//! METAR reports of the airports of Europe: NOAA Aviation Weather Center,
//! `https://aviationweather.gov/data/api/`.
//!
//! Specifics of the source (more in `docs/develop/source-notes/metar.md`):
//! - a poll is one file for the whole world, updated once a minute, but it has only the **latest**
//!   report of each station. The past comes from the API: up to 400 reports per response, so
//!   [`CODES_PER_REQUEST`] stations for an hour at a time. If a station sends two reports between
//!   neighbouring polls, the first one is lost;
//! - a report comes every 30 minutes or every hour, more often in bad weather; temperature is in
//!   whole degrees, visibility above 10 km is not told apart, there is no precipitation;
//! - there is no pressure at station level or at sea level, there is QNH: the pressure at the
//!   aerodrome is computed from it.

mod parse;

use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use reqwest::{StatusCode, Url};
use ventus_core::{Batch, Observation, Source, StationInfo};

pub use parse::{Report, Stations, gunzip, parse_api, parse_csv, parse_report};

use crate::emitted::Emitted;
use crate::{Provider, ProviderError, Span, batch_of, config_delta, http};

const REPORTS_FILE: &str = "data/cache/metars.cache.csv.gz";
const STATIONS_FILE: &str = "data/cache/stations.cache.json.gz";
const API: &str = "api/data/metar";

/// We ask about the whole directory although a third of the stations are silent: the file remembers
/// reports for an hour and a half or so, and by it an airport closed for the night would drop out
/// of catching up. In an hour 160 stations give up to 370 reports, and an API response has no more
/// than [`MAX_REPORTS`].
const CODES_PER_REQUEST: usize = 130;
const MAX_REPORTS: usize = 400;
const FETCH_SPAN: TimeDelta = TimeDelta::hours(1);
/// The API limit is 100 requests a minute, exceeding it gets you blocked.
const REQUEST_PAUSE: Duration = Duration::from_millis(800);
/// The archive now and then responds with 502 or 504, and [`Provider::fetch`] makes up to a dozen
/// requests: without a retry one such response would cost all of them.
const REQUEST_ATTEMPTS: u32 = 3;
/// The API has a month, but a day of the network is over 200 requests, and we are asked to go easy
/// on them.
const ARCHIVE_DEPTH: TimeDelta = TimeDelta::days(3);
/// A report in the file older than this is from a station that went silent.
const MAX_AGE: TimeDelta = TimeDelta::hours(3);

/// After a break between polls longer than this, the latest reports are taken from the archive too:
/// several could have replaced each other in the file in the meantime.
const MAX_GAP: TimeDelta = TimeDelta::minutes(5);
/// How much later than its time a report appears at NOAA, almost always.
const LATENESS: TimeDelta = TimeDelta::minutes(10);

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct MetarConfig {
    /// For example, `https://aviationweather.gov/`.
    pub base_url: String,
    /// A break between polls up to this length is closed by the poll itself (from the archive), a
    /// longer one by catching up.
    pub window: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

pub struct Metar {
    client: reqwest::Client,
    base_url: Url,
    window: TimeDelta,
    stations: Stations,
    emitted: Emitted,
    /// Until when all reports are collected. Anything older than the polling window is up to
    /// catching up.
    complete_until: Option<DateTime<Utc>>,
    /// Since when the polls owe reports: the archive did not respond, while catching up considers
    /// this period collected.
    owed: Option<DateTime<Utc>>,
    /// When the last request to the API was made.
    requested_at: Option<tokio::time::Instant>,
}

impl Metar {
    pub fn new(config: MetarConfig) -> Result<Self, ProviderError> {
        let window = config_delta("window", config.window)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            client,
            base_url: http::base_url(&config.base_url)?,
            window,
            stations: Stations::default(),
            emitted: Emitted::default(),
            complete_until: None,
            owed: None,
            requested_at: None,
        })
    }

    /// The response body; `None`: there is no data (204).
    async fn get(&self, url: Url) -> Result<Option<Vec<u8>>, ProviderError> {
        let response = self.client.get(url.clone()).send().await?;
        let status = response.status();
        if status == StatusCode::NO_CONTENT {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(http::status_error(status, &url));
        }
        Ok(Some(response.bytes().await?.to_vec()))
    }

    async fn file(&self, path: &str) -> Result<Vec<u8>, ProviderError> {
        let body = self.get(http::join(&self.base_url, path)?).await?;
        gunzip(&body.ok_or(ProviderError::NoData)?)
    }

    /// The directory is needed before the first data: without it stations would be written without
    /// names.
    async fn load_stations(&mut self) -> Result<(), ProviderError> {
        if self.stations.is_empty() {
            self.stations = Stations::parse(&self.file(STATIONS_FILE).await?)?;
        }
        Ok(())
    }

    /// Reports of all stations for `span` from the API.
    async fn archive(&mut self, span: Span) -> Result<Archive, ProviderError> {
        self.load_stations().await?;
        let codes = self.stations.codes();
        let mut queue: Vec<&[String]> = codes.chunks(CODES_PER_REQUEST).collect();
        let mut archive = Archive::default();
        while let Some(codes) = queue.pop() {
            let (mut reports, malformed) = self.request(codes, span).await?;
            archive.requests += 1;
            if reports.len() + malformed >= MAX_REPORTS && codes.len() > 1 {
                // The response looks cut: ask for half of the stations at a time.
                let (left, right) = codes.split_at(codes.len() / 2);
                queue.extend([left, right]);
                continue;
            }
            archive.reports.append(&mut reports);
            archive.malformed += malformed;
        }
        Ok(archive)
    }

    /// One request to the API: reports of the stations `codes` and the number of invalid records.
    async fn request(
        &mut self,
        codes: &[String],
        span: Span,
    ) -> Result<(Vec<Report>, usize), ProviderError> {
        // The period in a request is whole hours before `date`.
        let hours = (span.duration() + TimeDelta::minutes(59))
            .num_hours()
            .max(1);
        let mut url = http::join(&self.base_url, API)?;
        url.query_pairs_mut()
            .append_pair("ids", &codes.join(","))
            .append_pair("format", "json")
            .append_pair("hours", &hours.to_string())
            .append_pair("date", &span.to.to_rfc3339_opts(SecondsFormat::Secs, true));
        for attempt in 1.. {
            if let Some(at) = self.requested_at {
                tokio::time::sleep_until(at + REQUEST_PAUSE).await;
            }
            self.requested_at = Some(tokio::time::Instant::now());
            match self.get(url.clone()).await {
                Ok(Some(body)) => return parse_api(&body),
                Ok(None) => break,
                Err(ProviderError::Status { status: 500.., .. }) if attempt < REQUEST_ATTEMPTS => {}
                Err(error) => return Err(error),
            }
        }
        Ok((Vec::new(), 0))
    }

    /// What could have been replaced in the file during a break between polls. If the archive did
    /// not respond, live reports do not wait for it, and the next poll goes back for the same
    /// period.
    async fn missed(&mut self, now: DateTime<Utc>) -> Vec<Observation> {
        let oldest = now - self.window;
        let from = match self.owed {
            Some(owed) => owed.max(now - MAX_AGE),
            None => self.complete_until.map_or(oldest, |t| t.max(oldest)),
        };
        let gap = Span::new(from, now).filter(|gap| gap.duration() > MAX_GAP + LATENESS);
        let Some(gap) = gap else {
            self.complete_until = Some(now - LATENESS);
            return Vec::new();
        };
        match self.archive(gap).await {
            Ok(archive) => {
                self.complete_until = Some(now - LATENESS);
                self.owed = None;
                self.observations(&archive.reports, from, now)
            }
            Err(error) => {
                self.owed = Some(from);
                tracing::warn!(
                    provider = self.name(),
                    %from,
                    %error,
                    "cannot fetch reports missed between polls, will try again"
                );
                Vec::new()
            }
        }
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(Source::Metar, observations, self.stations.iter())
    }

    fn observations(
        &mut self,
        reports: &[Report],
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Vec<Observation> {
        let fetched_at = Utc::now();
        reports
            .iter()
            .filter(|r| (from..to).contains(&r.observed_at))
            .filter_map(|r| self.stations.observation(r, fetched_at))
            .collect()
    }
}

/// The archive's response for a period.
#[derive(Debug, Default)]
struct Archive {
    reports: Vec<Report>,
    malformed: usize,
    requests: usize,
}

impl Provider for Metar {
    fn name(&self) -> &'static str {
        "metar"
    }

    fn source(&self) -> Source {
        Source::Metar
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        self.load_stations().await?;
        Ok(self.stations.iter().cloned().collect())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        self.load_stations().await?;
        let text = self.file(REPORTS_FILE).await?;
        let (reports, malformed) = parse_csv(&String::from_utf8_lossy(&text))?;
        let now = Utc::now();
        let from = now - MAX_AGE;
        let mut observations = self.observations(&reports, from, now);
        let rows = observations.len();
        if rows == 0 {
            return Err(ProviderError::NoData);
        }
        let first = self.complete_until.is_none() && self.owed.is_none();
        observations.extend(self.missed(now).await);
        observations.retain(|obs| self.emitted.is_news(obs));
        if first {
            // Before the polling window the file has one report per station, the rest is collected
            // by catching up. If we returned them now, those minutes would look collected, and
            // after a restart in the middle of catching up no one would look for what is missing.
            let oldest = now - self.window;
            observations.retain(|obs| obs.observed_at >= oldest);
        }
        self.emitted.prune(from - TimeDelta::minutes(1));
        let batch = self.batch(observations);
        tracing::info!(
            provider = self.name(),
            reports = reports.len(),
            rows,
            new = batch.observations.len(),
            malformed,
            stations = batch.stations.len(),
            remembered = self.emitted.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "poll done"
        );
        Ok(batch)
    }

    fn poll_window(&self) -> TimeDelta {
        self.window
    }

    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        let Archive {
            reports,
            malformed,
            requests,
        } = self.archive(span).await?;
        let observations = self.observations(&reports, span.from, span.to);
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            requests,
            malformed,
            observations = observations.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "archive fetched"
        );
        Ok(self.batch(observations))
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// Most airports send every half an hour.
    fn step(&self) -> TimeDelta {
        TimeDelta::minutes(30)
    }

    fn archive_depth(&self) -> TimeDelta {
        ARCHIVE_DEPTH
    }
}
