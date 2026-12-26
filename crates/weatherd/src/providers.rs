//! Connected providers: choosing the implementation by the config and writing the station
//! directories.

use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use ventus_collector::dwd_synop::DwdSynop;
use ventus_collector::esoh::ESoh;
use ventus_collector::metar::Metar;
use ventus_collector::msc_swob::MscSwob;
use ventus_collector::networks::Network;
use ventus_collector::shmu::Shmu;
use ventus_collector::synthetic::Synthetic;
use ventus_collector::wis2::Wis2;
use ventus_collector::{Provider, ProviderError, Span};
use ventus_core::{Batch, Source, StationInfo};
use ventus_storage::Storage;

use crate::config::ProviderConfig;

/// How long the startup waits for a station directory: the other sources must not wait because of
/// one.
const STATIONS_TIMEOUT: Duration = Duration::from_secs(20);

/// Any of the providers: a list of different types in one `Vec`. `dyn` does not fit, the methods
/// are async.
pub enum AnyProvider {
    MscSwob(Box<MscSwob>),
    Shmu(Box<Shmu>),
    ESoh(Box<ESoh>),
    DwdSynop(Box<DwdSynop>),
    Metar(Box<Metar>),
    Network(Box<Network>),
    Wis2(Box<Wis2>),
    Synthetic(Box<Synthetic>),
}

impl AnyProvider {
    pub fn new(config: ProviderConfig) -> Result<Self> {
        let source = config.source();
        let provider = match config {
            ProviderConfig::MscSwob(c) => MscSwob::new(c).map(|p| Self::MscSwob(Box::new(p))),
            ProviderConfig::Shmu(c) => Shmu::new(c).map(|p| Self::Shmu(Box::new(p))),
            ProviderConfig::ESoh(c) => ESoh::new(c).map(|p| Self::ESoh(Box::new(p))),
            ProviderConfig::DwdSynop(c) => DwdSynop::new(c).map(|p| Self::DwdSynop(Box::new(p))),
            ProviderConfig::Metar(c) => Metar::new(c).map(|p| Self::Metar(Box::new(p))),
            ProviderConfig::Network(c) => Network::new(c).map(|p| Self::Network(Box::new(p))),
            ProviderConfig::Wis2(c) => Wis2::new(c).map(|p| Self::Wis2(Box::new(p))),
            ProviderConfig::Synthetic(c) => {
                tracing::warn!(
                    stations = c.stations,
                    mix = ?c.mix,
                    seed = c.seed,
                    "synthetic provider: data for load tests only"
                );
                Synthetic::new(c).map(|p| Self::Synthetic(Box::new(p)))
            }
        };
        provider.with_context(|| format!("cannot build {} provider", source.as_str()))
    }
}

/// The same call on whichever provider is inside.
macro_rules! delegate {
    ($self:ident, $p:ident => $call:expr) => {
        match $self {
            Self::MscSwob($p) => $call,
            Self::Shmu($p) => $call,
            Self::ESoh($p) => $call,
            Self::DwdSynop($p) => $call,
            Self::Metar($p) => $call,
            Self::Network($p) => $call,
            Self::Wis2($p) => $call,
            Self::Synthetic($p) => $call,
        }
    };
}

impl Provider for AnyProvider {
    fn name(&self) -> &'static str {
        delegate!(self, p => p.name())
    }

    fn source(&self) -> Source {
        delegate!(self, p => p.source())
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        delegate!(self, p => p.poll().await)
    }

    fn poll_window(&self) -> TimeDelta {
        delegate!(self, p => p.poll_window())
    }

    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        delegate!(self, p => p.fetch(span).await)
    }

    fn fetch_span(&self) -> TimeDelta {
        delegate!(self, p => p.fetch_span())
    }

    fn step(&self) -> TimeDelta {
        delegate!(self, p => p.step())
    }

    fn archive_depth(&self) -> TimeDelta {
        delegate!(self, p => p.archive_depth())
    }

    fn resume(&mut self, last_data: DateTime<Utc>) {
        delegate!(self, p => p.resume(last_data))
    }

    async fn fetch_late(&mut self) -> Result<Batch, ProviderError> {
        delegate!(self, p => p.fetch_late().await)
    }

    async fn stations(&mut self) -> Result<Vec<StationInfo>, ProviderError> {
        delegate!(self, p => p.stations().await)
    }
}

/// Writes the station directory of a provider to the database before collecting starts, so that
/// every station has its coordinates before its first measurement. A source that did not respond or
/// sent something invalid is no reason not to start: the others work, and the stations of this one
/// will come together with observations.
pub async fn write_stations(storage: &Storage, provider: &mut impl Provider) -> Result<()> {
    let name = provider.name();
    let stations = match read_stations(provider).await {
        Ok(stations) => stations,
        Err(error) => {
            tracing::warn!(
                provider = name,
                %error,
                "cannot read the station list, stations will be written with their data"
            );
            return Ok(());
        }
    };
    if stations.is_empty() {
        return Ok(());
    }
    match storage.write(&stations, &[]).await {
        Ok(_) => tracing::info!(
            provider = name,
            stations = stations.len(),
            "station list written"
        ),
        // A single invalid record. The writer will write the stations together with observations:
        // it sets such ones apart.
        Err(error) if error.is_bad_row() => {
            tracing::warn!(
                provider = name,
                %error,
                "database refused the station list, stations will be written with their data"
            );
        }
        Err(error) => {
            return Err(error).with_context(|| format!("cannot write stations of {name}"));
        }
    }
    Ok(())
}

async fn read_stations(provider: &mut impl Provider) -> Result<Vec<StationInfo>> {
    Ok(tokio::time::timeout(STATIONS_TIMEOUT, provider.stations()).await??)
}
