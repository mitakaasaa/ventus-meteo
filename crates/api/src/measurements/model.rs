//! Format of the module's responses. Separate from the domain types: internals can be changed
//! without breaking consumers. A change of these structs is a change of the public contract.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use ventus_core::{Observation, StationId};
use ventus_processor::Current;
use ventus_storage::Aggregate;

/// The latest observation of a station. A flat object; a missing value is `null`.
///
/// All values come from one (the latest) observation with one `observed_at`. A metric that is not
/// in it is `null` even if it was measured earlier: for example, one-minute reports of MSC SWOB
/// have no `pressure_msl`, it comes only with hourly ones. The last known value of each metric
/// (with its own `observed_at`) is in the retained MQTT topic `weather/{station}`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct CurrentObservation {
    /// Station identifier, for example `msc-1096453`.
    pub station: String,
    /// Station name.
    pub name: String,
    /// Latitude, degrees (WGS84).
    pub lat: f64,
    /// Longitude, degrees (WGS84).
    pub lon: f64,
    /// Height of the station above sea level, m.
    pub elevation: Option<f32>,
    /// Data source, for example `msc-swob`.
    pub source: String,
    /// Time of the measurement (UTC).
    pub observed_at: DateTime<Utc>,
    /// When the service received the measurement from the source (UTC).
    pub fetched_at: DateTime<Utc>,
    /// Air temperature, °C.
    pub temperature: Option<f32>,
    /// Dew point, °C.
    pub dew_point: Option<f32>,
    /// Relative humidity, %.
    pub relative_humidity: Option<f32>,
    /// Wind speed at 10 m, 2-minute mean (10-minute for SYNOP, European national networks and some
    /// E-SOH stations), m/s.
    pub wind_speed: Option<f32>,
    /// Wind direction (where it blows from) at 10 m, 2-minute mean (10-minute for SYNOP, European
    /// national networks and some E-SOH stations), degrees.
    pub wind_direction: Option<f32>,
    /// Pressure at station level, hPa.
    pub pressure_station: Option<f32>,
    /// Pressure reduced to sea level, hPa.
    pub pressure_msl: Option<f32>,
    /// Visibility, m.
    pub visibility: Option<f32>,
    /// Precipitation over the last hour, mm.
    pub precipitation_1h: Option<f32>,
}

impl From<Current> for CurrentObservation {
    fn from(c: Current) -> Self {
        let m = c.observation.metrics;
        Self {
            station: c.station.id.to_string(),
            name: c.station.name,
            lat: c.station.lat,
            lon: c.station.lon,
            elevation: c.station.elevation,
            source: c.observation.source.to_string(),
            observed_at: c.observation.observed_at,
            fetched_at: c.observation.fetched_at,
            temperature: m.temperature,
            dew_point: m.dew_point,
            relative_humidity: m.relative_humidity,
            wind_speed: m.wind_speed,
            wind_direction: m.wind_direction,
            pressure_station: m.pressure_station,
            pressure_msl: m.pressure_msl,
            visibility: m.visibility,
            precipitation_1h: m.precipitation_1h,
        }
    }
}

/// Response to a request for several stations: a page of the network or the list `stations`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct CurrentList {
    /// Stations with observations, sorted by `station`.
    pub data: Vec<CurrentObservation>,
    /// Stations requested in `stations` but not found (always empty for a page).
    pub missing: Vec<String>,
    /// Cursor for the next page: pass it as `after`. On an empty page the cursor equals the `after`
    /// that was passed; `null` if `after` was not given and there are no stations with
    /// observations, and also for a `stations` request.
    #[schema(example = "msc-1096453")]
    pub next_after: Option<String>,
    /// There are more stations after this page: request the next one with `after = next_after`.
    /// Always `false` for a `stations` request.
    pub has_more: bool,
}

/// Resolution of history.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum HistoryResolution {
    /// Raw observations (kept for 30 days).
    #[default]
    #[serde(rename = "raw")]
    Raw,
    /// Hourly aggregates.
    #[serde(rename = "1h")]
    Hour,
    /// Daily aggregates (UTC days).
    #[serde(rename = "1d")]
    Day,
}

/// History of a station. `data` holds raw observations (`resolution = raw`) or aggregates (`1h`,
/// `1d`).
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct History<T> {
    pub station: String,
    pub resolution: HistoryResolution,
    /// Start of the period (inclusive), UTC.
    pub from: DateTime<Utc>,
    /// End of the period (exclusive), UTC.
    pub to: DateTime<Utc>,
    /// `true`: there are more points than the limit, only the beginning of the period is returned:
    /// narrow the period.
    pub truncated: bool,
    /// Points by ascending time.
    pub data: Vec<T>,
}

impl<T> History<T> {
    pub(crate) fn new(
        station: &StationId,
        resolution: HistoryResolution,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        data: Vec<T>,
        truncated: bool,
    ) -> Self {
        Self {
            station: station.to_string(),
            resolution,
            from,
            to,
            truncated,
            data,
        }
    }
}

/// A raw observation in history. A flat object; a missing value is `null`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct RawPoint {
    /// Time of the measurement (UTC).
    pub observed_at: DateTime<Utc>,
    /// When the service received the measurement from the source (UTC).
    pub fetched_at: DateTime<Utc>,
    /// Data source, for example `msc-swob`.
    pub source: String,
    /// Air temperature, °C.
    pub temperature: Option<f32>,
    /// Dew point, °C.
    pub dew_point: Option<f32>,
    /// Relative humidity, %.
    pub relative_humidity: Option<f32>,
    /// Wind speed, m/s.
    pub wind_speed: Option<f32>,
    /// Wind direction (where it blows from), degrees.
    pub wind_direction: Option<f32>,
    /// Pressure at station level, hPa.
    pub pressure_station: Option<f32>,
    /// Pressure reduced to sea level, hPa.
    pub pressure_msl: Option<f32>,
    /// Visibility, m.
    pub visibility: Option<f32>,
    /// Precipitation over the last hour, mm.
    pub precipitation_1h: Option<f32>,
}

impl From<Observation> for RawPoint {
    fn from(o: Observation) -> Self {
        let m = o.metrics;
        Self {
            observed_at: o.observed_at,
            fetched_at: o.fetched_at,
            source: o.source.to_string(),
            temperature: m.temperature,
            dew_point: m.dew_point,
            relative_humidity: m.relative_humidity,
            wind_speed: m.wind_speed,
            wind_direction: m.wind_direction,
            pressure_station: m.pressure_station,
            pressure_msl: m.pressure_msl,
            visibility: m.visibility,
            precipitation_1h: m.precipitation_1h,
        }
    }
}

/// Aggregate over the interval `[start, start + resolution)`. For each metric, the mean, minimum
/// and maximum; `null`: the metric was not measured in the interval. Precipitation is an exception:
/// it is over `(start, start + resolution]`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
pub struct AggregatePoint {
    /// Start of the interval (UTC).
    pub start: DateTime<Utc>,
    /// How many observations fell into the interval. 0: the interval has no measurements but has
    /// precipitation, brought by the report that closes this interval.
    pub samples: i64,
    /// Air temperature, mean over the interval, °C.
    pub temperature_avg: Option<f32>,
    /// Air temperature, minimum over the interval, °C.
    pub temperature_min: Option<f32>,
    /// Air temperature, maximum over the interval, °C.
    pub temperature_max: Option<f32>,
    /// Dew point, mean over the interval, °C.
    pub dew_point_avg: Option<f32>,
    /// Dew point, minimum over the interval, °C.
    pub dew_point_min: Option<f32>,
    /// Dew point, maximum over the interval, °C.
    pub dew_point_max: Option<f32>,
    /// Relative humidity, mean over the interval, %.
    pub relative_humidity_avg: Option<f32>,
    /// Relative humidity, minimum over the interval, %.
    pub relative_humidity_min: Option<f32>,
    /// Relative humidity, maximum over the interval, %.
    pub relative_humidity_max: Option<f32>,
    /// Wind speed, mean over the interval, m/s.
    pub wind_speed_avg: Option<f32>,
    /// Wind speed, minimum over the interval, m/s.
    pub wind_speed_min: Option<f32>,
    /// Wind speed, maximum over the interval, m/s.
    pub wind_speed_max: Option<f32>,
    /// Prevailing wind direction (circular mean), degrees [0, 360). `null`: no data, or the wind
    /// blew from different sides without a prevailing direction.
    pub wind_direction: Option<f32>,
    /// Pressure at station level, mean over the interval, hPa.
    pub pressure_station_avg: Option<f32>,
    /// Pressure at station level, minimum over the interval, hPa.
    pub pressure_station_min: Option<f32>,
    /// Pressure at station level, maximum over the interval, hPa.
    pub pressure_station_max: Option<f32>,
    /// Pressure reduced to sea level, mean over the interval, hPa.
    pub pressure_msl_avg: Option<f32>,
    /// Pressure reduced to sea level, minimum over the interval, hPa.
    pub pressure_msl_min: Option<f32>,
    /// Pressure reduced to sea level, maximum over the interval, hPa.
    pub pressure_msl_max: Option<f32>,
    /// Visibility, mean over the interval, m.
    pub visibility_avg: Option<f32>,
    /// Visibility, minimum over the interval, m.
    pub visibility_min: Option<f32>,
    /// Visibility, maximum over the interval, m.
    pub visibility_max: Option<f32>,
    /// Precipitation over the interval, mm: for an hour, from the report that closes it
    /// (`precipitation_1h` at 14:00 is 13:00–14:00); for a day, the sum of the hours. If an hour
    /// has no measurements but its precipitation is known, the point comes with `samples` = 0.
    pub precipitation: Option<f32>,
    /// Only for `1d`: how many hours out of 24 have precipitation data. With fewer than 24,
    /// `precipitation` may be too low.
    pub precipitation_hours: Option<i64>,
}

impl From<Aggregate> for AggregatePoint {
    fn from(a: Aggregate) -> Self {
        Self {
            start: a.bucket,
            samples: a.samples,
            temperature_avg: a.temperature.avg,
            temperature_min: a.temperature.min,
            temperature_max: a.temperature.max,
            dew_point_avg: a.dew_point.avg,
            dew_point_min: a.dew_point.min,
            dew_point_max: a.dew_point.max,
            relative_humidity_avg: a.relative_humidity.avg,
            relative_humidity_min: a.relative_humidity.min,
            relative_humidity_max: a.relative_humidity.max,
            wind_speed_avg: a.wind_speed.avg,
            wind_speed_min: a.wind_speed.min,
            wind_speed_max: a.wind_speed.max,
            wind_direction: a.wind_direction,
            pressure_station_avg: a.pressure_station.avg,
            pressure_station_min: a.pressure_station.min,
            pressure_station_max: a.pressure_station.max,
            pressure_msl_avg: a.pressure_msl.avg,
            pressure_msl_min: a.pressure_msl.min,
            pressure_msl_max: a.pressure_msl.max,
            visibility_avg: a.visibility.avg,
            visibility_min: a.visibility.min,
            visibility_max: a.visibility.max,
            precipitation: a.precipitation,
            precipitation_hours: a.precipitation_hours,
        }
    }
}

/// Body of a `/v1/history` response: the kind of points depends on `resolution`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(untagged)]
pub enum HistoryResponse {
    Raw(History<RawPoint>),
    Aggregated(History<AggregatePoint>),
}

impl HistoryResponse {
    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::Raw(history) => history.data.is_empty(),
            Self::Aggregated(history) => history.data.is_empty(),
        }
    }
}
