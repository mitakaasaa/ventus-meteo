//! National station networks that return the whole country in one or several requests (Lithuania
//! and Czechia need a request per station): most of them every 10 minutes, six once an hour
//! ([`Feed::step`]). What they have in common is here, and each network has a module of its own:
//! which request to send and how to parse the response ([`Feed`]).
//!
//! There are two kinds of sources:
//! - **with an archive** (Denmark, Finland, Iceland, Hungary, Italy, Belgium, Czechia, Austria,
//!   Portugal, Latvia, Lithuania): a poll takes an overlapping window, catching up collects what
//!   was missed;
//! - **only the latest** (Switzerland, Poland, Slovenia, Cyprus, Netherlands, Estonia, Sweden,
//!   Romania, Croatia): the response has one measurement per station. While weatherd is down, data
//!   is lost: `archive_depth` is zero.
//!
//! Almost none has hourly precipitation: it is summed from ten-minute values. For a source without
//! an archive six ten-minute periods accumulate within an hour after startup, until then there is
//! no precipitation.

mod arso;
mod buienradar;
mod chmi;
mod cydom;
mod dhmz;
mod dmi;
mod fmi;
mod geosphere;
mod hungaromet;
mod ilmateenistus;
mod imgw;
mod imo;
mod ipma;
mod lhmt;
mod lvgmc;
mod meteohub;
mod meteoromania;
mod meteoswiss;
mod readings;
mod rmi;
mod smhi;
mod time;

use std::collections::HashMap;
use std::ops::Deref;
use std::time::{Duration, Instant};

use chrono::{TimeDelta, Utc};
use reqwest::Url;
use ventus_core::{Batch, Observation, Source, StationId, StationInfo};

pub use readings::Readings;

use crate::emitted::Emitted;
use crate::rain::{RAIN_LOOKBACK, TenMinuteRain};
use crate::{Provider, ProviderError, Span, batch_of, config_delta, http};

/// Parsing of the responses, for the tests on saved files.
pub mod parse {
    pub use super::arso::parse as arso;
    pub use super::buienradar::parse as buienradar;
    pub use super::chmi::{
        File as ChmiFile, parse_listing as chmi_listing, parse_stations as chmi_stations,
    };
    pub use super::cydom::parse as cydom;
    pub use super::dhmz::parse as dhmz;
    pub use super::dmi::{parse as dmi, parse_stations as dmi_stations};
    pub use super::fmi::parse as fmi;
    pub use super::geosphere::{parse as geosphere, parse_stations as geosphere_stations};
    pub use super::hungaromet::{File as HungaroMetFile, parse_listing as hungaromet_listing};
    pub use super::ilmateenistus::Clock as IlmateenistusClock;
    pub use super::imgw::parse as imgw;
    pub use super::imo::{parse as imo, parse_stations as imo_stations};
    pub use super::ipma::{parse as ipma, parse_stations as ipma_stations};
    pub use super::lhmt::{parse as lhmt, parse_stations as lhmt_stations};
    pub use super::lvgmc::{parse as lvgmc, parse_stations as lvgmc_stations};
    pub use super::meteohub::parse as meteohub;
    pub use super::meteoromania::parse as meteoromania;
    pub use super::meteoswiss::{parse as meteoswiss, parse_stations as meteoswiss_stations};
    pub use super::rmi::{parse as rmi, parse_stations as rmi_stations};
    pub use super::smhi::parse as smhi;
}

/// The directory is not reread more often than this when an unknown station is met.
const STATIONS_REFRESH: Duration = Duration::from_secs(6 * 3_600);
/// And it is reread this often without a reason too: Iceland answers only about the stations we
/// already know, so a new one would never be met by itself.
const STATIONS_MAX_AGE: Duration = Duration::from_secs(24 * 3_600);
const TEN_MINUTES: TimeDelta = TimeDelta::minutes(10);
const HOUR: TimeDelta = TimeDelta::hours(1);

/// What is known about a source in advance: weatherd builds the default settings from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Profile {
    pub base_url: &'static str,
    /// Polling window, s: must cover the publication delay.
    pub window_secs: u64,
    /// Pause between polls, s.
    pub interval_secs: u64,
}

/// Default settings; `None`: the source is not a national network.
pub fn profile(source: Source) -> Option<Profile> {
    const DAY: u64 = 23 * 60;
    let (base_url, window_mins, interval_secs) = match source {
        // Almost everything comes after 1.5 min, single stations after up to an hour.
        Source::Dmi => ("https://opendataapi.dmi.dk/v2/metObs/", 70, 60),
        Source::Fmi => ("https://opendata.fmi.fi/", 40, 60),
        Source::Imo => ("https://api.vedur.is/weather/", 60, 60),
        // A poll (the window and an hour for precipitation) is ~1.3 MB in gzip and takes 10–20
        // seconds.
        Source::MeteoHub => ("https://meteohub.agenziaitaliameteo.it/", 120, 180),
        Source::HungaroMet => (
            "https://odp.met.hu/weather/weather_reports/synoptic/hungary/10_minutes/csv/",
            60,
            60,
        ),
        Source::Rmi => ("https://opendata.meteo.be/", 60, 120),
        Source::GeoSphere => ("https://dataset.api.hub.geosphere.at/", 60, 60),
        // Files are issued once an hour: the window has room for a missed issue too.
        Source::Chmi => (
            "https://opendata.chmi.cz/meteorology/climate/now/",
            180,
            120,
        ),
        // From here on, sources without an archive: the window only cuts off stations that went
        // silent.
        Source::MeteoSwiss => ("https://data.geo.admin.ch/", 60, 60),
        Source::Imgw => ("https://danepubliczne.imgw.pl/", 60, 120),
        Source::Arso => ("https://meteo.arso.gov.si/", 60, 120),
        Source::CyDom => ("https://www.dom.org.cy/", 60, 120),
        Source::Buienradar => ("https://data.buienradar.nl/", 60, 60),
        // The time of the values is worked out from when they changed: polling less often than
        // every 2 minutes is not possible.
        Source::Ilmateenistus => ("https://www.ilmateenistus.ee/", 60, 60),
        // Hourly ones. The previous hour stays in the response until the next one comes, so a
        // window shorter than an hour plus the publication delay would leave a poll without rows.
        Source::Smhi => ("https://opendata-download-metobs.smhi.se/", 120, 120),
        Source::MeteoRomania => ("https://www.meteoromania.ro/", 120, 120),
        Source::Dhmz => ("https://vrijeme.hr/", 120, 120),
        // The response has a whole day anyway: we take all of it, otherwise the hours of a station
        // that came back after a break would be lost, as they do not count as a gap.
        Source::Ipma => ("https://api.ipma.pt/", DAY, 300),
        Source::Lvgmc => ("https://data.gov.lv/", 180, 120),
        Source::Lhmt => ("https://api.meteo.lt/", DAY, 120),
        Source::MscSwob
        | Source::Shmu
        | Source::ESoh
        | Source::DwdSynop
        | Source::Metar
        | Source::Wis2
        | Source::Synthetic => return None,
    };
    Some(Profile {
        base_url,
        window_secs: window_mins * 60,
        interval_secs,
    })
}

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    /// One of the networks that have a [`profile`].
    pub source: Source,
    pub base_url: String,
    /// Length of the polling window back from the current moment. Must cover the publication delay.
    pub window: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

/// How the networks differ. An `enum` and not a trait: the set is closed, and the methods are
/// `async`.
enum Feed {
    Arso,
    Buienradar,
    Chmi(Box<chmi::Files>),
    CyDom,
    Dhmz,
    Dmi,
    Fmi,
    GeoSphere,
    HungaroMet(Box<hungaromet::Files>),
    Ilmateenistus(ilmateenistus::Clock),
    Imgw,
    Imo,
    Ipma,
    Lhmt(lhmt::Turns),
    Lvgmc,
    MeteoHub,
    MeteoRomania,
    MeteoSwiss,
    Rmi,
    Smhi,
}

impl Feed {
    fn new(source: Source) -> Option<Self> {
        Some(match source {
            Source::Arso => Self::Arso,
            Source::Buienradar => Self::Buienradar,
            Source::Chmi => Self::Chmi(Box::default()),
            Source::CyDom => Self::CyDom,
            Source::Dhmz => Self::Dhmz,
            Source::Dmi => Self::Dmi,
            Source::Fmi => Self::Fmi,
            Source::GeoSphere => Self::GeoSphere,
            Source::HungaroMet => Self::HungaroMet(Box::default()),
            Source::Ilmateenistus => Self::Ilmateenistus(ilmateenistus::Clock::default()),
            Source::Imgw => Self::Imgw,
            Source::Imo => Self::Imo,
            Source::Ipma => Self::Ipma,
            Source::Lhmt => Self::Lhmt(lhmt::Turns::default()),
            Source::Lvgmc => Self::Lvgmc,
            Source::MeteoHub => Self::MeteoHub,
            Source::MeteoRomania => Self::MeteoRomania,
            Source::MeteoSwiss => Self::MeteoSwiss,
            Source::Rmi => Self::Rmi,
            Source::Smhi => Self::Smhi,
            Source::MscSwob
            | Source::Shmu
            | Source::ESoh
            | Source::DwdSynop
            | Source::Metar
            | Source::Wis2
            | Source::Synthetic => return None,
        })
    }

    /// The station directory, for those that do not send coordinates together with the data.
    async fn stations(&self, http: &Http) -> Result<Option<Vec<StationInfo>>, ProviderError> {
        match self {
            Self::Chmi(_) => chmi::stations(http).await.map(Some),
            Self::Dmi => dmi::stations(http).await.map(Some),
            Self::GeoSphere => geosphere::stations(http).await.map(Some),
            Self::Imo => imo::stations(http).await.map(Some),
            Self::Ipma => ipma::stations(http).await.map(Some),
            Self::Lhmt(_) => lhmt::stations(http).await.map(Some),
            Self::Lvgmc => lvgmc::stations(http).await.map(Some),
            Self::MeteoSwiss => meteoswiss::stations(http).await.map(Some),
            Self::Rmi => rmi::stations(http).await.map(Some),
            Self::Arso
            | Self::Buienradar
            | Self::CyDom
            | Self::Dhmz
            | Self::Fmi
            | Self::HungaroMet(_)
            | Self::Ilmateenistus(_)
            | Self::Imgw
            | Self::MeteoHub
            | Self::MeteoRomania
            | Self::Smhi => Ok(None),
        }
    }

    /// Measurements for `[from, to)`. A source without an archive responds with the latest ones,
    /// whatever the period.
    async fn read(
        &mut self,
        http: &Http,
        stations: &HashMap<StationId, StationInfo>,
        span: Span,
    ) -> Result<Readings, ProviderError> {
        match self {
            Self::Arso => arso::read(http).await,
            Self::Buienradar => buienradar::read(http).await,
            Self::Chmi(files) => files.read(http, span).await,
            Self::CyDom => cydom::read(http).await,
            Self::Dhmz => dhmz::read(http).await,
            Self::Dmi => dmi::read(http, span).await,
            Self::Fmi => fmi::read(http, span).await,
            Self::GeoSphere => geosphere::read(http, stations, span).await,
            Self::HungaroMet(files) => files.read(http, span).await,
            Self::Ilmateenistus(clock) => clock.read(http).await,
            Self::Imgw => imgw::read(http).await,
            Self::Imo => imo::read(http, stations, span).await,
            Self::Ipma => ipma::read(http, span).await,
            Self::Lhmt(turns) => turns.read(http, stations, span).await,
            Self::Lvgmc => lvgmc::read(http, span).await,
            Self::MeteoHub => meteohub::read(http, span).await,
            Self::MeteoRomania => meteoromania::read(http).await,
            Self::MeteoSwiss => meteoswiss::read(http).await,
            Self::Rmi => rmi::read(http, span).await,
            Self::Smhi => smhi::read(http).await,
        }
    }

    /// How much of the past to take per request; `None`: there is no archive.
    fn fetch_span(&self) -> Option<TimeDelta> {
        match self {
            Self::Dmi => Some(TimeDelta::hours(3)),
            Self::Fmi => Some(TimeDelta::hours(6)),
            Self::HungaroMet(_) => Some(TimeDelta::hours(3)),
            Self::Imo => Some(TimeDelta::hours(3)),
            // ~50 thousand rows: two or three pieces must fit into the writer's buffer.
            Self::MeteoHub => Some(TimeDelta::hours(2)),
            // ~20 thousand rows, 1 MB.
            Self::GeoSphere => Some(TimeDelta::hours(12)),
            // A day is 0.2 MB.
            Self::Rmi => Some(TimeDelta::hours(24)),
            // A file is a station and a day: halves of a day are taken from the same files.
            Self::Chmi(_) => Some(TimeDelta::hours(12)),
            // The whole archive is in one file.
            Self::Ipma => Some(TimeDelta::hours(24)),
            Self::Lvgmc => Some(TimeDelta::hours(24)),
            // A request per station and day: ~50 requests, 20 seconds.
            Self::Lhmt(_) => Some(TimeDelta::hours(24)),
            Self::Arso
            | Self::Buienradar
            | Self::CyDom
            | Self::Dhmz
            | Self::Ilmateenistus(_)
            | Self::Imgw
            | Self::MeteoRomania
            | Self::MeteoSwiss
            | Self::Smhi => None,
        }
    }

    fn has_archive(&self) -> bool {
        self.fetch_span().is_some()
    }

    fn archive_depth(&self) -> TimeDelta {
        match self {
            // Files stay for a day; an hour is a margin: the oldest disappear while catching up is
            // going on.
            Self::HungaroMet(_) => TimeDelta::hours(23),
            // The current day and the two previous ones are kept.
            Self::Chmi(_) => TimeDelta::hours(47),
            // The file has the last 24 hours, for Latvia 48.
            Self::Ipma => TimeDelta::hours(23),
            Self::Lvgmc => TimeDelta::hours(46),
            // Three months.
            Self::GeoSphere => TimeDelta::days(90),
            Self::Dmi | Self::Fmi | Self::Imo | Self::Lhmt(_) | Self::MeteoHub | Self::Rmi => {
                TimeDelta::MAX
            }
            Self::Arso
            | Self::Buienradar
            | Self::CyDom
            | Self::Dhmz
            | Self::Ilmateenistus(_)
            | Self::Imgw
            | Self::MeteoRomania
            | Self::MeteoSwiss
            | Self::Smhi => TimeDelta::zero(),
        }
    }

    /// Because of a single station that the source no longer has, it rejects (400) a request for
    /// all of them.
    fn is_strict(&self) -> bool {
        matches!(self, Self::GeoSphere)
    }

    /// How often the source sends something new.
    fn step(&self) -> TimeDelta {
        match self {
            Self::Dhmz
            | Self::Ipma
            | Self::Lhmt(_)
            | Self::Lvgmc
            | Self::MeteoRomania
            | Self::Smhi => HOUR,
            Self::Arso
            | Self::Buienradar
            | Self::Chmi(_)
            | Self::CyDom
            | Self::Dmi
            | Self::Fmi
            | Self::GeoSphere
            | Self::HungaroMet(_)
            | Self::Ilmateenistus(_)
            | Self::Imgw
            | Self::Imo
            | Self::MeteoHub
            | Self::MeteoSwiss
            | Self::Rmi => TEN_MINUTES,
        }
    }
}

/// Requests to the source.
#[derive(Clone)]
struct Http {
    client: reqwest::Client,
    base: Url,
}

impl Http {
    fn url(&self, path: &str) -> Result<Url, ProviderError> {
        http::join(&self.base, path)
    }

    async fn get(&self, url: Url) -> Result<impl Deref<Target = [u8]> + use<>, ProviderError> {
        let response = self.client.get(url.clone()).send().await?;
        let status = response.status();
        if !status.is_success() {
            // Without the parameters: the address for Iceland has a hundred and fifty stations.
            let mut url = url;
            url.set_query(None);
            return Err(http::status_error(status, &url));
        }
        Ok(response.bytes().await?)
    }
}

/// Codes by which the source knows its stations, in order: for the networks that answer only by a
/// list of stations.
fn station_codes(source: Source, stations: &HashMap<StationId, StationInfo>) -> Vec<&str> {
    let prefix = format!("{}-", source.station_prefix());
    let mut codes: Vec<&str> = stations
        .keys()
        .filter_map(|id| id.as_str().strip_prefix(&prefix))
        .collect();
    codes.sort_unstable();
    codes
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rejected {
    /// The directory has not been reread yet.
    Refresh,
    Refreshed,
}

pub struct Network {
    source: Source,
    feed: Feed,
    http: Http,
    window: TimeDelta,
    stations: HashMap<StationId, StationInfo>,
    /// When the directory was read; `None`: never yet.
    stations_read: Option<Instant>,
    /// A station was met that was not in the directory.
    stations_stale: bool,
    /// The source rejected a request by a list of stations ([`Feed::is_strict`]): reread the
    /// directory without waiting for its time. Once, until requests work again: the reason may be
    /// other than the list.
    list_rejected: Option<Rejected>,
    /// Ten-minute precipitation of a source without an archive: the response does not have the
    /// previous ones.
    rain: TenMinuteRain<StationId>,
    emitted: Emitted,
}

impl Network {
    pub fn new(config: NetworkConfig) -> Result<Self, ProviderError> {
        let source = config.source;
        let feed = Feed::new(source).ok_or_else(|| {
            ProviderError::InvalidUrl(format!("{source} is not a national network"))
        })?;
        let window = config_delta("window", config.window)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            source,
            feed,
            http: Http {
                client,
                base: http::base_url(&config.base_url)?,
            },
            window,
            stations: HashMap::new(),
            stations_read: None,
            stations_stale: false,
            list_rejected: None,
            rain: TenMinuteRain::default(),
            emitted: Emitted::default(),
        })
    }

    /// The directory: mandatory before the first data (without it stations have no coordinates),
    /// then once a day and when a new station is met.
    async fn read_stations(&mut self) -> Result<(), ProviderError> {
        let refresh = match self.stations_read {
            None => true,
            Some(at) => {
                let age = at.elapsed();
                self.list_rejected == Some(Rejected::Refresh)
                    || age >= STATIONS_MAX_AGE
                    || (self.stations_stale && age >= STATIONS_REFRESH)
            }
        };
        if !refresh {
            return Ok(());
        }
        match self.feed.stations(&self.http).await {
            Ok(None) => {}
            Ok(Some(list)) if list.is_empty() && self.stations.is_empty() => {
                return Err(ProviderError::Format("station list is empty".to_owned()));
            }
            Ok(Some(list)) => {
                // Usually on top: a station that disappeared from the directory stays.
                if self.feed.is_strict() && !list.is_empty() {
                    self.stations.clear();
                }
                let list = list.into_iter().map(|s| (s.id.clone(), s));
                self.stations.extend(list);
                self.list_rejected = self.list_rejected.map(|_| Rejected::Refreshed);
            }
            // The previous directory will do: the next attempt comes after the same interval.
            Err(error) if self.stations_read.is_some() => {
                tracing::warn!(provider = self.name(), %error, "cannot refresh the station list");
            }
            Err(error) => return Err(error),
        }
        self.stations_read = Some(Instant::now());
        self.stations_stale = false;
        Ok(())
    }

    /// Observations for `[span.from, span.to)` with everything that is computed from them.
    async fn collect(&mut self, span: Span) -> Result<(Vec<Observation>, Stats), ProviderError> {
        let started = Instant::now();
        self.read_stations().await?;
        let has_archive = self.feed.has_archive();
        let wide = Span {
            from: if self.feed.step() < HOUR {
                span.from - RAIN_LOOKBACK
            } else {
                // Hourly precipitation is ready-made.
                span.from
            },
            to: span.to,
        };
        let read = self.feed.read(&self.http, &self.stations, wide).await;
        match &read {
            Ok(_) => self.list_rejected = None,
            Err(ProviderError::Status { status: 400, .. }) if self.feed.is_strict() => {
                self.list_rejected.get_or_insert(Rejected::Refresh);
            }
            Err(_) => {}
        }
        let mut readings = read?;
        let fetched_at = Utc::now();
        self.stations.extend(readings.take_stations());

        let mut rain = if has_archive {
            TenMinuteRain::default()
        } else {
            std::mem::take(&mut self.rain)
        };
        let mut observations = readings.observations(&mut rain, span, fetched_at);
        let all = observations.len();
        observations.retain(|obs| self.stations.contains_key(&obs.station));
        let unknown = all - observations.len();
        self.stations_stale |= unknown > 0;
        if !has_archive {
            rain.prune(span.from - RAIN_LOOKBACK);
            self.rain = rain;
        }
        let stats = Stats {
            malformed: readings.malformed,
            dropped_values: readings.dropped_values,
            deferred: readings.deferred,
            pending: readings.pending,
            unknown,
            elapsed: started.elapsed(),
        };
        Ok((observations, stats))
    }

    fn batch(&self, observations: Vec<Observation>) -> Batch {
        batch_of(self.source, observations, self.stations.values())
    }
}

/// Counters of one request, for the logs.
#[derive(Debug, Default)]
struct Stats {
    malformed: usize,
    dropped_values: usize,
    deferred: usize,
    /// Stations from which we are still waiting for new measurements.
    pending: usize,
    /// Observations of stations whose coordinates we do not know.
    unknown: usize,
    elapsed: Duration,
}

impl Provider for Network {
    fn name(&self) -> &'static str {
        self.source.as_str()
    }

    fn source(&self) -> Source {
        self.source
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        self.read_stations().await?;
        Ok(self.stations.values().cloned().collect())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let now = Utc::now();
        let from = now - self.window;
        // The window is open on the right: what is in the future is decided by
        // `Readings::observations`.
        let to = now + TimeDelta::hours(1);
        let (mut observations, stats) = self.collect(Span { from, to }).await?;
        let rows = observations.len();
        // The file is being updated: this is not "the source is down".
        if rows == 0 && stats.pending == 0 {
            return Err(ProviderError::NoData);
        }
        observations.retain(|obs| self.emitted.is_news(obs));
        self.emitted.prune(from - TimeDelta::minutes(1));
        let batch = self.batch(observations);
        tracing::info!(
            provider = self.name(),
            rows,
            new = batch.observations.len(),
            malformed = stats.malformed,
            dropped_values = stats.dropped_values,
            deferred = stats.deferred,
            pending = stats.pending,
            unknown_stations = stats.unknown,
            stations = batch.stations.len(),
            remembered = self.emitted.len(),
            elapsed_ms = stats.elapsed.as_millis() as u64,
            "poll done"
        );
        Ok(batch)
    }

    fn poll_window(&self) -> TimeDelta {
        if self.feed.has_archive() {
            self.window
        } else {
            // Returns only the latest: a break between polls longer than this is a loss of data,
            // and the runner will warn about it. For hourly ones the value would not have changed
            // twice within an hour.
            let kept = (self.feed.step() * 2).min(HOUR);
            kept.min(self.window)
        }
    }

    /// A source without an archive returns the latest if it falls into the period: the runner does
    /// not ask it about the past (`archive_depth` is zero).
    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        let (observations, stats) = self.collect(span).await?;
        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            observations = observations.len(),
            malformed = stats.malformed,
            dropped_values = stats.dropped_values,
            unknown_stations = stats.unknown,
            elapsed_ms = stats.elapsed.as_millis() as u64,
            "archive fetched"
        );
        Ok(self.batch(observations))
    }

    fn fetch_span(&self) -> TimeDelta {
        self.feed.fetch_span().unwrap_or(self.window)
    }

    fn step(&self) -> TimeDelta {
        self.feed.step()
    }

    fn archive_depth(&self) -> TimeDelta {
        self.feed.archive_depth()
    }
}
