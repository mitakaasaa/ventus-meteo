//! Data collection: `trait Provider`, implementations of the providers and the polling loop that
//! catches up on what was missed.
//!
//! A provider converts units to SI and time to UTC before the data leaves the crate. A new provider
//! is a new implementation of [`Provider`], the rest of the code is not touched.

mod backlog;
pub mod bufr;
pub mod dwd_synop;
mod emitted;
pub mod esoh;
mod files;
mod http;
pub mod metar;
pub mod msc_swob;
pub mod networks;
pub mod rain;
mod runner;
pub mod shmu;
pub mod synthetic;
mod values;
pub mod wis2;

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use thiserror::Error;
use ventus_core::{Batch, Observation, Source, StationInfo};

pub use backlog::{Covered, Span};
pub use runner::{Outputs, RunnerConfig, run};

/// A source of observations that is polled on a schedule.
pub trait Provider: Send {
    /// Short name for logs and metrics.
    fn name(&self) -> &'static str;

    /// Whose observations it returns: at startup this tells what is already in the database.
    fn source(&self) -> Source;

    /// One poll: returns only the observations that are **new** since the previous poll.
    fn poll(&mut self) -> impl Future<Output = Result<Batch, ProviderError>> + Send;

    /// How far back from the current moment [`Provider::poll`] looks. Anything older is missed if
    /// the previous poll was earlier than that, and is collected through [`Provider::fetch`].
    fn poll_window(&self) -> TimeDelta;

    /// All observations for a period from the archive of the source, up to the last minutes,
    /// regardless of what `poll` has already returned.
    fn fetch(&mut self, span: Span) -> impl Future<Output = Result<Batch, ProviderError>> + Send;

    /// What period to request with one [`Provider::fetch`]: the response is kept in memory as a
    /// whole, and ordinary polling is put off for that time.
    fn fetch_span(&self) -> TimeDelta;

    /// How often the network has new observations: a longer interval is a gap in the data.
    fn step(&self) -> TimeDelta;

    /// How much of the past the archive of the source covers. There is no point in requesting
    /// anything older, so catching up does not go deeper.
    fn archive_depth(&self) -> TimeDelta {
        TimeDelta::MAX
    }

    /// The last data of the previous run. Called once, before the first request; not called if
    /// there is no data yet. Needed by a source whose reports are later than what catching up
    /// overlaps.
    fn resume(&mut self, _last_data: DateTime<Utc>) {}

    /// Observations for the time before a break (of the last data or of the last poll) that the
    /// source published during it: catching up begins later and will not see them. Called before
    /// it, so they come in order. If it fails, [`Provider::poll`] will bring them.
    fn fetch_late(&mut self) -> impl Future<Output = Result<Batch, ProviderError>> + Send {
        let batch = Batch::new(self.source());
        async { Ok(batch) }
    }

    /// The station directory with coordinates: `weatherd` writes it to the database before
    /// collecting starts. If it is empty, stations are known only from the observations themselves.
    fn stations(&mut self) -> impl Future<Output = Result<Vec<StationInfo>, ProviderError>> + Send {
        async { Ok(Vec::new()) }
    }
}

#[derive(Debug, Error)]
pub enum ProviderError {
    #[error("http request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected http status {status} from {url}")]
    Status { status: u16, url: String },
    #[error("cannot decode response: {0}")]
    Decode(#[from] serde_json::Error),
    #[error("invalid url or config: {0}")]
    InvalidUrl(String),
    #[error("unexpected response format: {0}")]
    Format(String),
    /// The source responds but has no data itself. This must not count as a successful poll: the
    /// gap would go unnoticed, and catching up would not close it.
    #[error("no observations in the whole poll window")]
    NoData,
    /// The source sends data itself, and there is no connection to it.
    #[error("not connected to {0}")]
    Disconnected(String),
    #[error("no answer in {0:?}")]
    TimedOut(Duration),
    #[error("pagination did not finish after {0} pages")]
    TooManyPages(usize),
}

/// The setting `name` of a provider as a [`TimeDelta`].
fn config_delta(name: &str, value: Duration) -> Result<TimeDelta, ProviderError> {
    TimeDelta::from_std(value).map_err(|e| ProviderError::InvalidUrl(format!("{name}: {e}")))
}

/// A batch of observations together with the descriptions of their stations from the directory.
fn batch_of<'a>(
    source: Source,
    observations: Vec<Observation>,
    directory: impl Iterator<Item = &'a StationInfo>,
) -> Batch {
    let ids: HashSet<_> = observations.iter().map(|o| &o.station).collect();
    let stations = directory.filter(|s| ids.contains(&s.id));
    Batch {
        stations: stations.cloned().collect(),
        observations,
        ..Batch::new(source)
    }
}

/// The id gets into a URL and an MQTT topic: no `/`, `+`, `#` or spaces.
fn is_safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}
