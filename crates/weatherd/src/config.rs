//! Service config: the only place where environment variables are read. The crates get ready
//! structs.

use std::env::VarError;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use chrono::TimeDelta;
use ventus_api::Limits;
use ventus_collector::RunnerConfig;
use ventus_collector::dwd_synop::DwdSynopConfig;
use ventus_collector::esoh::ESohConfig;
use ventus_collector::metar::MetarConfig;
use ventus_collector::msc_swob::MscSwobConfig;
use ventus_collector::networks::{self, NetworkConfig};
use ventus_collector::shmu::ShmuConfig;
use ventus_collector::synthetic::{MAX_STATIONS, Mix, SyntheticConfig};
use ventus_collector::wis2::Wis2Config;
use ventus_core::Source;
use ventus_events::{ClientId, Credentials, PublisherConfig};
use ventus_processor::Windows;
use ventus_storage::WriterConfig;

/// The deepest catch-up, hours. Deeper data is already compressed (expensive to write) and is
/// outside the refresh window of the aggregates (migration `aggregate_policy`).
const MAX_BACKFILL_HOURS: u32 = 7 * 24;

#[derive(Clone)]
pub struct Config {
    /// Address of the REST API. Only localhost by default; in a container, `0.0.0.0:8080`.
    pub http_addr: SocketAddr,
    pub http_limits: Limits,
    /// Contains the password, which is why `Config` has no `Debug`: it will not get into a log by
    /// accident.
    pub database_url: String,
    pub db_max_connections: u32,
    /// Connections for reading the state at startup (`WEATHERD_DB_RESTORE_CONNECTIONS`): this many
    /// queries run at the same time. A separate pool, closed right after reading: in Postgres a
    /// connection is a process with memory of its own, and there is no reason to keep them for the
    /// sake of startup.
    pub db_restore_connections: u32,
    /// Apply migrations at startup. Turned off if a separate deployment step applies them.
    pub migrate: bool,
    pub writer: WriterConfig,
    /// Connected sources: at least one, all different. Each has its own schedule.
    pub providers: Vec<(ProviderConfig, RunnerConfig)>,
    /// MQTT broker. A broker that is down does not prevent startup: the publisher reconnects by
    /// itself.
    pub mqtt: PublisherConfig,
}

/// Where to take observations from (`WEATHERD_PROVIDER`).
#[derive(Debug, Clone)]
pub enum ProviderConfig {
    MscSwob(MscSwobConfig),
    Shmu(ShmuConfig),
    ESoh(ESohConfig),
    DwdSynop(DwdSynopConfig),
    Metar(MetarConfig),
    /// A national network: which one is in the settings themselves.
    Network(NetworkConfig),
    Wis2(Wis2Config),
    /// A synthetic network, for load tests only and only in a database of its own.
    Synthetic(SyntheticConfig),
}

/// Connected only when named in `WEATHERD_PROVIDER`: their terms are not settled
/// (`docs/decisions/0012-unclear-terms-are-off.md`). Cyprus and Czechia publish no licence, Hungary wants consent to changes, Buienradar
/// and Portugal forbid commercial use. SYNOP, METAR and E-SOH still cover these countries.
const OFF_BY_DEFAULT: [Source; 5] = [
    Source::HungaroMet,
    Source::CyDom,
    Source::Buienradar,
    Source::Ipma,
    Source::Chmi,
];

/// What is connected when `WEATHERD_PROVIDER` is not set.
fn default_providers() -> String {
    let names: Vec<_> = Source::ALL
        .into_iter()
        .filter(|s| *s != Source::Synthetic && !OFF_BY_DEFAULT.contains(s))
        .map(Source::as_str)
        .collect();
    names.join(",")
}

/// Variables of the synthetic provider.
const SYNTHETIC_VARS: [&str; 3] = [
    "WEATHERD_SYNTHETIC_STATIONS",
    "WEATHERD_SYNTHETIC_MIX",
    "WEATHERD_SYNTHETIC_SEED",
];

impl ProviderConfig {
    pub fn source(&self) -> Source {
        match self {
            Self::MscSwob(_) => Source::MscSwob,
            Self::Shmu(_) => Source::Shmu,
            Self::ESoh(_) => Source::ESoh,
            Self::DwdSynop(_) => Source::DwdSynop,
            Self::Metar(_) => Source::Metar,
            Self::Network(config) => config.source,
            Self::Wis2(_) => Source::Wis2,
            Self::Synthetic(_) => Source::Synthetic,
        }
    }

    /// All connected ones, each with its own schedule.
    fn all_from_env() -> Result<Vec<(Self, RunnerConfig)>> {
        let sources = sources(&env_or("WEATHERD_PROVIDER", default_providers())?)?;
        if !sources.contains(&Source::Synthetic) {
            stray_synthetic(|key| std::env::var_os(key).is_some())?;
        }
        let interval = seconds("WEATHERD_POLL_INTERVAL_SECS", 60)?;
        let runner = RunnerConfig {
            interval,
            jitter: Duration::from_secs(5),
            max_backoff: Duration::from_secs(600),
            backfill: backfill_depth(env_or("WEATHERD_BACKFILL_HOURS", MAX_BACKFILL_HOURS)?)?,
            recent: Windows::HORIZON,
        };
        // An E-SOH response is megabytes without compression, while measurements come mostly every
        // 10 minutes; DWD files come every 5 minutes, METAR every half an hour.
        let esoh = seconds("WEATHERD_ESOH_INTERVAL_SECS", 180)?;
        let dwd_synop = seconds("WEATHERD_DWD_SYNOP_INTERVAL_SECS", 120)?;
        let metar = seconds("WEATHERD_METAR_INTERVAL_SECS", 120)?;
        sources
            .into_iter()
            .map(|source| {
                let interval = match source {
                    Source::ESoh => esoh,
                    Source::DwdSynop => dwd_synop,
                    Source::Metar => metar,
                    source => match networks::profile(source) {
                        Some(profile) => {
                            seconds(&network_var(source, "INTERVAL_SECS"), profile.interval_secs)?
                        }
                        None => interval,
                    },
                };
                // WIS 2.0 restores its connection by itself and accumulates reports: rare polling
                // would only delay them.
                let max_backoff = match source {
                    Source::Wis2 => interval,
                    _ => runner.max_backoff,
                };
                let runner = RunnerConfig {
                    interval,
                    max_backoff,
                    ..runner.clone()
                };
                Ok((Self::from_env(source)?, runner))
            })
            .collect()
    }

    fn from_env(source: Source) -> Result<Self> {
        let user_agent = env_or(
            "WEATHERD_USER_AGENT",
            concat!("ventus-meteo/", env!("CARGO_PKG_VERSION")).to_owned(),
        )?;
        let request_timeout = seconds("WEATHERD_HTTP_TIMEOUT_SECS", 30)?;
        Ok(match source {
            Source::MscSwob => Self::MscSwob(MscSwobConfig {
                base_url: env_or(
                    "WEATHERD_SWOB_BASE_URL",
                    "https://api.weather.gc.ca/".to_owned(),
                )?,
                // The window covers the delay of one-minute reports (p99 ≈ 4–5 min); hourly ones
                // are later than that and are brought by a separate request.
                window: seconds("WEATHERD_SWOB_WINDOW_SECS", 720)?,
                late_interval: seconds("WEATHERD_SWOB_LATE_INTERVAL_SECS", 300)?,
                user_agent,
                request_timeout,
            }),
            Source::Shmu => Self::Shmu(ShmuConfig {
                base_url: env_or(
                    "WEATHERD_SHMU_BASE_URL",
                    "https://opendata.shmu.sk/meteorology/climate/now/data/".to_owned(),
                )?,
                // Rows are up to 15 min late, a file comes every 5 min.
                window: seconds("WEATHERD_SHMU_WINDOW_SECS", 1_800)?,
                user_agent,
                request_timeout,
            }),
            Source::ESoh => Self::ESoh(ESohConfig {
                base_url: env_or(
                    "WEATHERD_ESOH_BASE_URL",
                    "https://api.meteogate.eu/eu-eumetnet-surface-observations/".to_owned(),
                )?,
                window: seconds("WEATHERD_ESOH_WINDOW_SECS", 2_400)?,
                user_agent,
                // An hour of the network is 20 MB, ~11 s.
                request_timeout: request_timeout.max(Duration::from_secs(60)),
            }),
            Source::DwdSynop => Self::DwdSynop(DwdSynopConfig {
                base_url: env_or(
                    "WEATHERD_DWD_SYNOP_BASE_URL",
                    "https://opendata.dwd.de/weather/weather_reports/synoptic/".to_owned(),
                )?,
                // Almost all reports come within half an hour, the last ones within an hour and a
                // half.
                window: seconds("WEATHERD_DWD_SYNOP_WINDOW_SECS", 5_400)?,
                user_agent,
                request_timeout,
            }),
            Source::Metar => Self::Metar(MetarConfig {
                base_url: env_or(
                    "WEATHERD_METAR_BASE_URL",
                    "https://aviationweather.gov/".to_owned(),
                )?,
                window: seconds("WEATHERD_METAR_WINDOW_SECS", 1_800)?,
                user_agent,
                request_timeout,
            }),
            Source::Dmi
            | Source::Fmi
            | Source::Imo
            | Source::MeteoSwiss
            | Source::HungaroMet
            | Source::Imgw
            | Source::Arso
            | Source::CyDom
            | Source::Buienradar
            | Source::Ilmateenistus
            | Source::MeteoHub
            | Source::Smhi
            | Source::MeteoRomania
            | Source::Dhmz
            | Source::Ipma
            | Source::Lvgmc
            | Source::Lhmt
            | Source::Rmi
            | Source::Chmi
            | Source::GeoSphere => {
                let profile = networks::profile(source)
                    .with_context(|| format!("no default settings for {source}"))?;
                Self::Network(NetworkConfig {
                    source,
                    base_url: env_or(
                        &network_var(source, "BASE_URL"),
                        profile.base_url.to_owned(),
                    )?,
                    window: seconds(&network_var(source, "WINDOW_SECS"), profile.window_secs)?,
                    user_agent,
                    // MeteoHub takes up to 20 seconds to prepare a response, longer under load.
                    request_timeout: if source == Source::MeteoHub {
                        request_timeout.max(Duration::from_secs(60))
                    } else {
                        request_timeout
                    },
                })
            }
            Source::Wis2 => Self::Wis2(Wis2Config {
                host: env_or("WEATHERD_WIS2_HOST", "globalbroker.meteo.fr".to_owned())?,
                port: nonzero_or("WEATHERD_WIS2_PORT", 8883)?,
                tls: true,
                // The login and the password are the same for everyone: this is how WIS 2.0 brokers
                // work.
                username: env_or("WEATHERD_WIS2_USERNAME", "everyone".to_owned())?,
                password: secret_or("WEATHERD_WIS2_PASSWORD", "everyone")?,
                centres: env_or("WEATHERD_WIS2_CENTRES", "at-geosphere,rs-rhmz".to_owned())?
                    .split(',')
                    .map(|centre| centre.trim().to_owned())
                    .collect(),
                // A measurement time comes after 3–12 minutes and stays the latest until the next
                // one.
                window: seconds("WEATHERD_WIS2_WINDOW_SECS", 7_200)?,
            }),
            Source::Synthetic => Self::Synthetic(SyntheticConfig {
                stations: synthetic_stations(env_or("WEATHERD_SYNTHETIC_STATIONS", 1000)?)?,
                mix: env_or("WEATHERD_SYNTHETIC_MIX", Mix::default())?,
                seed: env_or("WEATHERD_SYNTHETIC_SEED", 1)?,
            }),
        })
    }
}

/// A variable of a national network: `WEATHERD_CY_DOM_BASE_URL` for `cy-dom`.
fn network_var(source: Source, name: &str) -> String {
    let source = source.as_str().replace('-', "_").to_uppercase();
    format!("WEATHERD_{source}_{name}")
}

/// Parses `WEATHERD_PROVIDER`: comma-separated names without repeats. The synthetic one only alone.
fn sources(list: &str) -> Result<Vec<Source>> {
    let mut sources = Vec::new();
    for name in list.split(',').map(str::trim) {
        let source: Source = name
            .parse()
            .with_context(|| format!("invalid value of WEATHERD_PROVIDER: {list:?}"))?;
        ensure!(
            !sources.contains(&source),
            "WEATHERD_PROVIDER names {name} twice"
        );
        sources.push(source);
    }
    ensure!(
        sources.len() == 1 || !sources.contains(&Source::Synthetic),
        "the synthetic provider cannot be combined with real ones (WEATHERD_PROVIDER={list:?})"
    );
    Ok(sources)
}

/// A variable of the synthetic provider is set while the provider is a real one: most likely
/// `WEATHERD_PROVIDER=synthetic` was forgotten, and real data would go to the load test database.
fn stray_synthetic(present: impl Fn(&str) -> bool) -> Result<()> {
    if let Some(key) = SYNTHETIC_VARS.into_iter().find(|key| present(key)) {
        bail!(
            "{key} is set, but WEATHERD_PROVIDER is not synthetic: set WEATHERD_PROVIDER=synthetic"
        );
    }
    Ok(())
}

fn synthetic_stations(stations: u32) -> Result<u32> {
    ensure!(
        (1..=MAX_STATIONS).contains(&stations),
        "WEATHERD_SYNTHETIC_STATIONS must be 1..={MAX_STATIONS}, got {stations}"
    );
    Ok(stations)
}

/// The synthetic provider needs a broker of its own. A connection name of its own is mandatory:
/// with the name `weatherd` (and the same login) the broker would kick out the real weatherd, and
/// `status/weatherd` would show someone else's state. The name does not choose the broker, but
/// without it whoever has not thought about the broker will not start.
fn check_mqtt(mut sources: impl Iterator<Item = Source>, client_id: &ClientId) -> Result<()> {
    if sources.any(|s| s == Source::Synthetic) && *client_id == ClientId::default() {
        bail!(
            "the synthetic provider needs its own broker: point WEATHERD_MQTT_HOST and \
             WEATHERD_MQTT_PORT at it and set WEATHERD_MQTT_CLIENT_ID to a name other than \
             {client_id}"
        );
    }
    Ok(())
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let config = Self {
            http_addr: env_or(
                "WEATHERD_HTTP_ADDR",
                SocketAddr::from(([127, 0, 0, 1], 8080)),
            )?,
            http_limits: http_limits()?,
            database_url: database_url()?,
            db_max_connections: nonzero_or("WEATHERD_DB_MAX_CONNECTIONS", 5)?,
            db_restore_connections: nonzero_or("WEATHERD_DB_RESTORE_CONNECTIONS", 8)?,
            migrate: env_or("WEATHERD_MIGRATE", true)?,
            writer: WriterConfig {
                flush_interval: seconds("WEATHERD_DB_FLUSH_SECS", 5)?,
                ..WriterConfig::default()
            },
            providers: ProviderConfig::all_from_env()?,
            mqtt: PublisherConfig {
                // The defaults match deploy/docker-compose.yml.
                host: env_or("WEATHERD_MQTT_HOST", "localhost".to_owned())?,
                port: nonzero_or("WEATHERD_MQTT_PORT", 1883)?,
                // The broker lets only this user publish (mosquitto.acl).
                credentials: Some(Credentials {
                    username: env_or("WEATHERD_MQTT_USERNAME", "weatherd".to_owned())?,
                    password: secret_or("WEATHERD_MQTT_PASSWORD", "weatherd")?,
                }),
                // Also sets the status topic: `status/{client_id}`.
                client_id: env_or("WEATHERD_MQTT_CLIENT_ID", ClientId::default())?,
                ..PublisherConfig::default()
            },
        };
        let sources = config.providers.iter().map(|(p, _)| p.source());
        check_mqtt(sources, &config.mqtt.client_id)?;
        Ok(config)
    }
}

fn http_limits() -> Result<Limits> {
    const PROXIES: &str = "WEATHERD_HTTP_TRUSTED_PROXIES";
    let default = Limits::default();
    let proxies: String = env_or(PROXIES, String::new())?;
    Ok(Limits {
        anonymous_per_minute: env_or(
            "WEATHERD_HTTP_ANONYMOUS_PER_MINUTE",
            default.anonymous_per_minute,
        )?,
        user_per_minute: env_or("WEATHERD_HTTP_USER_PER_MINUTE", default.user_per_minute)?,
        trusted_proxies: addresses(&proxies)
            .with_context(|| format!("invalid value of {PROXIES}: {proxies:?}"))?,
    })
}

/// IP addresses separated by commas; an empty text is an empty list.
fn addresses(list: &str) -> Result<Vec<IpAddr>> {
    if list.trim().is_empty() {
        return Ok(Vec::new());
    }
    list.split(',')
        .map(|address| Ok(address.trim().parse::<IpAddr>()?.to_canonical()))
        .collect()
}

/// A period in seconds. Zero is an error: a timer with a zero period panics, and polling without a
/// pause would flood the source with requests.
fn seconds(key: &str, default: u64) -> Result<Duration> {
    positive(key, env_or(key, default)?)
}

fn positive(key: &str, seconds: u64) -> Result<Duration> {
    ensure!(seconds > 0, "{key} must be greater than 0");
    Ok(Duration::from_secs(seconds))
}

/// A number for which zero makes no sense: sqlx does not create a pool without connections (a panic
/// at startup), and port 0 is not a broker port, the publisher would reconnect forever.
fn nonzero_or<T>(key: &str, default: T) -> Result<T>
where
    T: FromStr + PartialEq + Default,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    nonzero(key, env_or(key, default)?)
}

fn nonzero<T: PartialEq + Default>(key: &str, value: T) -> Result<T> {
    ensure!(value != T::default(), "{key} must be greater than 0");
    Ok(value)
}

fn backfill_depth(hours: u32) -> Result<TimeDelta> {
    ensure!(
        hours <= MAX_BACKFILL_HOURS,
        "WEATHERD_BACKFILL_HOURS must be at most {MAX_BACKFILL_HOURS}, got {hours}"
    );
    Ok(TimeDelta::hours(i64::from(hours)))
}

/// The database address is all that the administrator commands need: an error in the other
/// variables must not prevent revoking a key. The default matches deploy/docker-compose.yml.
pub fn database_url() -> Result<String> {
    secret_or(
        "DATABASE_URL",
        "postgres://weatherd:weatherd@localhost:5432/weatherd",
    )
}

/// Like [`env_or`], but for secrets: the value does not get into the error text.
fn secret_or(key: &str, default: &str) -> Result<String> {
    match std::env::var(key) {
        Ok(raw) => Ok(raw.trim().to_owned()),
        Err(VarError::NotPresent) => Ok(default.to_owned()),
        // The text of this error contains the value itself.
        Err(VarError::NotUnicode(_)) => bail!("cannot read {key}: not valid unicode"),
    }
}

/// Value of an environment variable, or `default` if it is not set. If it is set but cannot be
/// parsed, that is an error (silently substituting the default is dangerous).
fn env_or<T>(key: &str, default: T) -> Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(key) {
        Ok(raw) => raw
            .trim()
            .parse()
            .with_context(|| format!("invalid value of {key}: {raw:?}")),
        Err(VarError::NotPresent) => Ok(default),
        Err(e) => Err(e).with_context(|| format!("cannot read {key}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meaningless_values_are_errors() {
        assert_eq!(
            positive("X", 1).expect("valid").as_secs(),
            1,
            "smallest period"
        );
        assert!(positive("X", 0).is_err());
        assert_eq!(nonzero("X", 1_u32).expect("one connection"), 1);
        assert!(nonzero("X", 0_u32).is_err());
        assert!(nonzero("X", 0_u16).is_err());

        assert_eq!(backfill_depth(0).expect("off"), TimeDelta::zero());
        assert_eq!(backfill_depth(168).expect("maximum"), TimeDelta::days(7));
        assert!(backfill_depth(169).is_err());
    }

    #[test]
    fn proxies_are_a_list_of_addresses() {
        assert!(addresses(" ").expect("empty").is_empty());
        let list = addresses("127.0.0.1, ::1").expect("valid list");
        assert_eq!(list.len(), 2);
        assert!(addresses("127.0.0.1,").is_err());
        assert!(addresses("localhost").is_err());
    }

    #[test]
    fn synthetic_settings_are_checked() {
        assert_eq!(synthetic_stations(1).expect("one"), 1);
        assert!(synthetic_stations(0).is_err());
        assert!(synthetic_stations(MAX_STATIONS + 1).is_err());

        assert!(stray_synthetic(|_| false).is_ok());
        let error = stray_synthetic(|key| key == "WEATHERD_SYNTHETIC_SEED").expect_err("stray");
        assert!(
            error.to_string().contains("WEATHERD_SYNTHETIC_SEED"),
            "{error}"
        );

        let own = ClientId::new("weatherd-load").expect("valid");
        let check = |source, id: &ClientId| check_mqtt([source].into_iter(), id);
        assert!(check(Source::Synthetic, &ClientId::default()).is_err());
        assert!(check(Source::Synthetic, &own).is_ok());
        assert!(check(Source::MscSwob, &ClientId::default()).is_ok());
    }

    #[test]
    fn network_variables_are_valid_names() {
        assert_eq!(
            network_var(Source::CyDom, "BASE_URL"),
            "WEATHERD_CY_DOM_BASE_URL"
        );
    }

    #[test]
    fn providers_are_a_list_without_repeats() {
        use Source::{ESoh, Shmu, Synthetic};
        let parsed = |list: &str| sources(list).ok();
        let default = parsed(&default_providers()).expect("valid list");
        assert_eq!(default.len(), Source::ALL.len() - OFF_BY_DEFAULT.len() - 1);
        for source in OFF_BY_DEFAULT.into_iter().chain([Synthetic]) {
            assert!(!default.contains(&source), "{source}");
            // Named explicitly, it still works.
            assert_eq!(parsed(source.as_str()), Some(vec![source]));
        }
        assert_eq!(parsed("e-soh, shmu"), Some(vec![ESoh, Shmu]));
        assert_eq!(parsed("synthetic"), Some(vec![Synthetic]));
        for bad in ["", "msc-swob,", "shmu,shmu", "knmi", "synthetic,shmu"] {
            assert_eq!(parsed(bad), None, "{bad:?}");
        }
    }
}
