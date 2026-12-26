//! E-SOH (EUMETNET): surface observations of the weather services of Europe, OGC API EDR at
//! `https://api.meteogate.eu/eu-eumetnet-surface-observations`.
//!
//! Specifics of the source (more in `docs/develop/source-notes/e-soh.md`):
//! - the whole region in one `area` request, the response is CoverageJSON without compression and
//!   pages: half an hour is ~5–6 MB, an hour ~20 MB;
//! - the archive is the last day; a period without data is a 404 and not an empty response;
//! - the same quantity comes in several forms, some of them are placeholders: [`choose`] decides
//!   which form to take. There are no quality flags;
//! - some stations (Norway) have no hourly precipitation: it is summed from ten-minute values;
//! - station names are in the directory `/locations`, coordinates are both there and in the data.

mod parse;

use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use reqwest::{StatusCode, Url};
use ventus_core::{Batch, Observation, Source, StationInfo};

pub use parse::{
    METHODS, Meaning, PERIODS, Readings, STANDARD_NAMES, Stations, Stats, choose, parse_locations,
};

use crate::emitted::Emitted;
use crate::rain::{RAIN_LOOKBACK, TenMinuteRain};
use crate::{Provider, ProviderError, Span, batch_of, config_delta, http};

const AREA_PATH: &str = "collections/observations/area";
const LOCATIONS_PATH: &str = "collections/observations/locations";
/// Europe with its islands and the overseas stations of its weather services (Greenland,
/// Antarctica).
const AREA: &str = "POLYGON((-75 -90,-75 85,80 85,80 -90,-75 -90))";
/// Body of the 404 when nothing matched the request. Any other 404 is an error in the address.
const NOT_FOUND: &str = "Requested data not found";
/// How much of the past to take per request: the response is kept in memory as a whole.
const FETCH_SPAN: TimeDelta = TimeDelta::hours(1);
/// The archive is a day (measured on 22 Dec 2026: 22 h ago is there, 30 h ago is not).
const ARCHIVE_DEPTH: TimeDelta = TimeDelta::hours(24);
/// The directory is not reread more often than this when an unknown station is met.
const STATIONS_REFRESH: Duration = Duration::from_secs(6 * 3_600);

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct ESohConfig {
    /// For example, `https://api.meteogate.eu/eu-eumetnet-surface-observations/`.
    pub base_url: String,
    /// Length of the polling window back from the current moment. Must cover the publication delay.
    pub window: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

pub struct ESoh {
    client: reqwest::Client,
    area_url: Url,
    locations_url: Url,
    window: TimeDelta,
    stations: Stations,
    /// When the directory was read; `None`: never yet.
    stations_read: Option<Instant>,
    /// A station was met that was not in the directory.
    stations_stale: bool,
    /// Ten-minute precipitation over the last hour: the polling window is shorter.
    rain: TenMinuteRain<String>,
    /// Until when `rain` is collected without breaks.
    rain_until: Option<DateTime<Utc>>,
    emitted: Emitted,
}

impl ESoh {
    pub fn new(config: ESohConfig) -> Result<Self, ProviderError> {
        let base = http::base_url(&config.base_url)?;
        let window = config_delta("window", config.window)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            client,
            area_url: http::join(&base, AREA_PATH)?,
            locations_url: http::join(&base, LOCATIONS_PATH)?,
            window,
            stations: Stations::new(),
            stations_read: None,
            stations_stale: false,
            rain: TenMinuteRain::default(),
            rain_until: None,
            emitted: Emitted::default(),
        })
    }

    /// A request for `[from, to)` (`None`: up to the latest).
    fn area(
        &self,
        names: &str,
        periods: &str,
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
    ) -> Url {
        let time = |t: DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
        // Both boundaries are inclusive in the API.
        let to = to.map_or_else(|| "..".to_owned(), |to| time(to - TimeDelta::seconds(1)));
        let mut url = self.area_url.clone();
        url.query_pairs_mut()
            .append_pair("coords", AREA)
            .append_pair("standard_name", names)
            .append_pair("method", METHODS)
            .append_pair("duration", periods)
            .append_pair("datetime", &format!("{}/{to}", time(from)));
        url
    }

    /// The response body; `None`: there is no data for the period.
    async fn get(&self, url: Url) -> Result<Option<Vec<u8>>, ProviderError> {
        let response = self.client.get(url.clone()).send().await?;
        let status = response.status();
        let body = response.bytes().await?;
        if status == StatusCode::NOT_FOUND && String::from_utf8_lossy(&body).contains(NOT_FOUND) {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(http::status_error(status, &url));
        }
        Ok(Some(body.to_vec()))
    }

    /// Completes `rain` with ten-minute precipitation for `[from, to)`.
    async fn rain_before(
        &self,
        rain: &mut TenMinuteRain<String>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(), ProviderError> {
        let url = self.area("precipitation_amount", "PT10M", from, Some(to));
        if let Some(body) = self.get(url).await? {
            Readings::default().add(&body, rain, Utc::now())?;
        }
        Ok(())
    }

    /// The directory: mandatory before the first data, then when a new station is met. Without it
    /// stations would be written without names, over the real ones in the database.
    async fn read_stations(&mut self) -> Result<(), ProviderError> {
        let refresh = match self.stations_read {
            None => true,
            Some(at) => self.stations_stale && at.elapsed() >= STATIONS_REFRESH,
        };
        if !refresh {
            return Ok(());
        }
        match self.locations().await {
            Ok(stations) => {
                // On top: a station that disappeared from the directory keeps its name.
                self.stations.extend(stations);
                self.stations_read = Some(Instant::now());
                self.stations_stale = false;
                Ok(())
            }
            // The previous directory will do: the next attempt comes after the same interval.
            Err(error) if self.stations_read.is_some() => {
                tracing::warn!(provider = self.name(), %error, "cannot refresh the station list");
                self.stations_read = Some(Instant::now());
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn locations(&self) -> Result<Stations, ProviderError> {
        let started = Instant::now();
        let body = self.get(self.locations_url.clone()).await?;
        let body = body.ok_or_else(|| ProviderError::Format("station list is empty".to_owned()))?;
        let (stations, rejected) = parse_locations(&body)?;
        if stations.is_empty() {
            return Err(ProviderError::Format("station list is empty".to_owned()));
        }
        tracing::info!(
            provider = self.name(),
            stations = stations.len(),
            rejected,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "station list read"
        );
        Ok(stations)
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(Source::ESoh, observations, self.stations.values())
    }
}

impl Provider for ESoh {
    fn name(&self) -> &'static str {
        "e-soh"
    }

    fn source(&self) -> Source {
        Source::ESoh
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        self.read_stations().await?;
        Ok(self.stations.values().cloned().collect())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        self.read_stations().await?;
        let started = Instant::now();
        let now = Utc::now();
        let from = now - self.window;
        // The first poll or a long break: there is no hour of precipitation before the window yet.
        if self.rain_until.is_none_or(|until| until < from) {
            let mut rain = std::mem::take(&mut self.rain);
            self.rain_before(&mut rain, from - RAIN_LOOKBACK, from)
                .await?;
            self.rain = rain;
        }
        let url = self.area(STANDARD_NAMES, PERIODS, from, None);
        let mut readings = Readings::default();
        if let Some(body) = self.get(url).await? {
            readings.add(&body, &mut self.rain, now)?;
        }
        // The last minutes are not collected completely: late reports are still to come (as with
        // catching up in the runner).
        self.rain_until = Some(now - self.window * 5 / 6);
        self.rain.prune(from - RAIN_LOOKBACK);

        let (mut observations, unknown) =
            readings.observations(&self.rain, &mut self.stations, from, Utc::now());
        self.stations_stale |= unknown > 0;
        let rows = observations.len();
        if rows == 0 {
            return Err(ProviderError::NoData);
        }
        observations.retain(|obs| self.emitted.is_news(obs));
        self.emitted.prune(from - TimeDelta::minutes(1));
        let batch = self.batch(observations);
        let stats = readings.stats;
        tracing::info!(
            provider = self.name(),
            coverages = stats.coverages,
            rows,
            new = batch.observations.len(),
            rejected = stats.rejected,
            deferred = stats.deferred,
            dropped_values = stats.dropped_values,
            stations = batch.stations.len(),
            unknown_stations = unknown,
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
        self.read_stations().await?;
        let started = Instant::now();
        let mut rain = TenMinuteRain::default();
        self.rain_before(&mut rain, span.from - RAIN_LOOKBACK, span.from)
            .await?;
        let url = self.area(STANDARD_NAMES, PERIODS, span.from, Some(span.to));
        let mut readings = Readings::default();
        if let Some(body) = self.get(url).await? {
            readings.add(&body, &mut rain, Utc::now())?;
        }
        let (observations, unknown) =
            readings.observations(&rain, &mut self.stations, span.from, Utc::now());
        self.stations_stale |= unknown > 0;
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            coverages = readings.stats.coverages,
            observations = observations.len(),
            rejected = readings.stats.rejected,
            dropped_values = readings.stats.dropped_values,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "archive fetched"
        );
        Ok(self.batch(observations))
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// Most stations send every 10 minutes.
    fn step(&self) -> TimeDelta {
        TimeDelta::minutes(10)
    }

    fn archive_depth(&self) -> TimeDelta {
        ARCHIVE_DEPTH
    }
}
