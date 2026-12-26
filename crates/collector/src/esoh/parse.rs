//! Parsing of E-SOH responses (CoverageJSON and GeoJSON) and choosing the values for the metrics.
//! No I/O.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::{Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo};

use crate::is_safe_id;
use crate::rain::TenMinuteRain;
use crate::values::{convert, derived_dew_point};

/// Parameters that are requested, by their CF names.
pub const STANDARD_NAMES: &str = "air_temperature,dew_point_temperature,relative_humidity,\
wind_speed,wind_from_direction,air_pressure,surface_air_pressure,air_pressure_at_mean_sea_level,\
visibility_in_air,precipitation_amount,rainfall_amount";
/// How they were obtained: maxima, minima and the like are not needed.
pub const METHODS: &str = "point,mean,sum";
/// Over what period: at a moment of time, and the means that [`choose`] can handle.
pub const PERIODS: &str = "PT0S,PT1M,PT2M,PT10M,PT1H";

/// How far the observation time may be ahead of our clock.
const MAX_CLOCK_SKEW: TimeDelta = TimeDelta::minutes(5);

/// Stations by WIGOS id.
pub type Stations = HashMap<String, StationInfo>;

/// Preference among the forms of one quantity: first the form, if equal the height (cm). There must
/// be no equal ranks: the order of parameters in a response is random, and the value would change
/// from poll to poll as if corrected.
pub type Rank = (u8, u32);

/// What a parameter of the response means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Meaning {
    /// A metric; of several suitable forms the one with the lower rank is taken.
    Metric(Metric, Rank),
    /// 10-minute precipitation: six in a row give the hourly sum.
    TenMinuteRain,
}

/// What the parameter `name:height:method:period` can be for us. The same quantity comes in several
/// forms (instantaneous, one-minute mean), and an unusable one may have a similar name.
///
/// We do not take: hourly means (smoothed, they do not describe a moment); temperature, humidity
/// and pressure `point:PT10M`, where French stations have placeholders (−273 °C, 0 hPa, 0 %); wind
/// at 2 m.
pub fn choose(key: &str) -> Option<Meaning> {
    let mut parts = key.split(':');
    let (name, level) = (parts.next()?, parts.next()?.parse::<f64>().ok()?);
    let (method, period) = (parts.next()?, parts.next()?);
    let moment = match (method, period) {
        ("point", "PT0S") => Some(0),
        ("mean", "PT1M") => Some(1),
        ("point", "PT1M") => Some(2),
        _ => None,
    };
    let screen = moment.filter(|_| (1.0..=3.0).contains(&level));
    // The two-minute mean is as with the other sources, the ten-minute one is the WMO standard.
    // Wind that is instantaneous in form (`PT0S`) is usually a ten-minute mean too, from SYNOP
    // reports, but that cannot be seen.
    let wind = match (method, period) {
        ("mean", "PT2M") => Some(0),
        ("mean", "PT10M") => Some(1),
        ("point", "PT10M") => Some(2),
        ("point", "PT0S") => Some(3),
        ("mean", "PT1M") => Some(4),
        ("point", "PT1M") => Some(5),
        _ => None,
    }
    .filter(|_| (8.0..=12.0).contains(&level));
    let (metric, rank) = match name {
        "air_temperature" => (Metric::Temperature, screen?),
        "dew_point_temperature" => (Metric::DewPoint, screen?),
        "relative_humidity" => (Metric::RelativeHumidity, screen?),
        "wind_speed" => (Metric::WindSpeed, wind?),
        "wind_from_direction" => (Metric::WindDirection, wind?),
        "surface_air_pressure" => (Metric::PressureStation, moment?),
        // "Height" here is the height of the barometer.
        "air_pressure" => (Metric::PressureStation, 3 + moment?),
        "air_pressure_at_mean_sea_level" => (Metric::PressureMsl, moment?),
        "visibility_in_air" => (Metric::Visibility, moment?),
        "precipitation_amount" | "rainfall_amount" => match (method, period) {
            ("sum" | "point", "PT1H") => {
                // `rainfall` is without snow.
                let kind = u8::from(name == "rainfall_amount") * 2 + u8::from(method == "point");
                (Metric::Precipitation1h, kind)
            }
            ("sum" | "point", "PT10M") if name == "precipitation_amount" => {
                return Some(Meaning::TenMinuteRain);
            }
            _ => return None,
        },
        _ => return None,
    };
    let centimetres = (level * 100.0).round() as u32;
    Some(Meaning::Metric(metric, (rank, centimetres)))
}

/// A response with observations: a collection of coverages or, if there is one station, the
/// coverage itself.
#[derive(Deserialize)]
struct RawResponse<'a> {
    #[serde(default, borrow)]
    coverages: Option<Vec<&'a RawValue>>,
}

/// A part of the data of one station: series of values on a common time axis. A station may have
/// several of them, with different parameters for the same time.
#[derive(Debug, Deserialize)]
struct Coverage {
    #[serde(rename = "metocean:wigosId")]
    wigos_id: String,
    domain: Domain,
    parameters: HashMap<String, Parameter>,
    /// Alphabetically: the order in the response is random.
    ranges: BTreeMap<String, Range>,
}

#[derive(Debug, Deserialize)]
struct Domain {
    axes: Axes,
}

#[derive(Debug, Deserialize)]
struct Axes {
    x: Axis<f64>,
    y: Axis<f64>,
    t: Axis<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
struct Axis<T> {
    values: Vec<T>,
}

#[derive(Debug, Deserialize)]
struct Parameter {
    unit: Unit,
}

#[derive(Debug, Deserialize)]
struct Unit {
    symbol: Symbol,
}

#[derive(Debug, Deserialize)]
struct Symbol {
    value: String,
}

#[derive(Debug, Deserialize)]
struct Range {
    values: Vec<Option<f64>>,
}

/// Values of one station at one moment: for each metric, the best of those met.
type Slots = [Option<(Rank, f32)>; Metric::COUNT];

/// Parsing counters, for the logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub coverages: usize,
    /// Coverages that could not be parsed and invalid ids.
    pub rejected: usize,
    pub dropped_values: usize,
    /// Moments from the future: not accepted until they come.
    pub deferred: usize,
}

/// A parsed response (or several: [`Readings::add`]).
#[derive(Debug, Default)]
pub struct Readings {
    stations: HashMap<String, Station>,
    pub stats: Stats,
}

#[derive(Debug)]
struct Station {
    lat: f64,
    lon: f64,
    values: BTreeMap<DateTime<Utc>, Slots>,
}

impl Readings {
    /// Parses a response; puts 10-minute precipitation into `rain`. Coverages are parsed one by
    /// one: an invalid one does not take away the data of the other stations.
    pub fn add(
        &mut self,
        body: &[u8],
        rain: &mut TenMinuteRain<String>,
        now: DateTime<Utc>,
    ) -> Result<(), serde_json::Error> {
        let raw: RawResponse = serde_json::from_slice(body)?;
        let Some(coverages) = raw.coverages else {
            let coverage = serde_json::from_slice(body)?;
            self.add_coverage(coverage, rain, now);
            return Ok(());
        };
        for coverage in coverages {
            match serde_json::from_str(coverage.get()) {
                Ok(coverage) => self.add_coverage(coverage, rain, now),
                Err(error) => {
                    tracing::debug!(%error, "malformed coverage");
                    self.stats.coverages += 1;
                    self.stats.rejected += 1;
                }
            }
        }
        Ok(())
    }

    fn add_coverage(
        &mut self,
        coverage: Coverage,
        rain: &mut TenMinuteRain<String>,
        now: DateTime<Utc>,
    ) {
        self.stats.coverages += 1;
        let id = coverage.wigos_id;
        let axes = coverage.domain.axes;
        let position = axes.x.values.first().zip(axes.y.values.first());
        let Some((&lon, &lat)) = position.filter(|_| is_safe_id(&id)) else {
            tracing::debug!(id, "coverage without a position or with a bad id");
            self.stats.rejected += 1;
            return;
        };
        let times = axes.t.values;
        self.stats.deferred += times.iter().filter(|t| **t > now + MAX_CLOCK_SKEW).count();
        for (key, range) in &coverage.ranges {
            let Some(meaning) = choose(key) else {
                continue;
            };
            let Some(parameter) = coverage.parameters.get(key) else {
                self.stats.dropped_values += range.values.iter().flatten().count();
                continue;
            };
            let metric = match meaning {
                Meaning::Metric(metric, _) => metric,
                Meaning::TenMinuteRain => Metric::Precipitation1h,
            };
            for (&at, raw) in times.iter().zip(&range.values) {
                let Some(raw) = *raw else {
                    continue;
                };
                if at > now + MAX_CLOCK_SKEW {
                    continue;
                }
                let Some(value) = convert(metric, raw, &parameter.unit.symbol.value) else {
                    self.stats.dropped_values += 1;
                    continue;
                };
                let rank = match meaning {
                    Meaning::Metric(_, rank) => rank,
                    Meaning::TenMinuteRain => {
                        rain.insert(&id, at, value);
                        // The moment has to be remembered: it may have nothing but hourly
                        // precipitation.
                        self.slots(&id, lat, lon, at);
                        continue;
                    }
                };
                let slot = &mut self.slots(&id, lat, lon, at)[metric.index()];
                if slot.is_none_or(|(known, _)| rank < known) {
                    *slot = Some((rank, value));
                }
            }
        }
    }

    fn slots(&mut self, id: &str, lat: f64, lon: f64, at: DateTime<Utc>) -> &mut Slots {
        let station = self
            .stations
            .entry(id.to_owned())
            .or_insert_with(|| Station {
                lat,
                lon,
                values: BTreeMap::new(),
            });
        station.values.entry(at).or_default()
    }

    /// Observations since `from`. Stations that are not in `stations` are added to it (the
    /// coordinates are in the response, while the name is only in the directory) and returned as a
    /// counter.
    pub fn observations(
        &self,
        rain: &TenMinuteRain<String>,
        stations: &mut Stations,
        from: DateTime<Utc>,
        fetched_at: DateTime<Utc>,
    ) -> (Vec<Observation>, usize) {
        let mut observations = Vec::new();
        let mut unknown = 0;
        for (id, readings) in &self.stations {
            if !stations.contains_key(id) {
                unknown += 1;
                stations.insert(id.clone(), info(id, None, readings.lat, readings.lon));
            }
            let station = StationId::new(Source::ESoh.station_prefix(), id);
            for (&at, slots) in readings.values.range(from..) {
                let mut metrics = Metrics::default();
                for metric in Metric::ALL {
                    *metric.slot(&mut metrics) = slots[metric.index()].map(|(_, value)| value);
                }
                if metrics.precipitation_1h.is_none() {
                    metrics.precipitation_1h = rain.hour(id, at);
                }
                if metrics.dew_point.is_none() {
                    metrics.dew_point = derived_dew_point(&metrics);
                }
                if metrics.is_empty() {
                    continue;
                }
                observations.push(Observation {
                    station: station.clone(),
                    source: Source::ESoh,
                    observed_at: at,
                    fetched_at,
                    metrics,
                });
            }
        }
        (observations, unknown)
    }
}

/// The station directory (`/locations`).
#[derive(Deserialize)]
struct Locations<'a> {
    #[serde(borrow)]
    features: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct Location {
    id: String,
    geometry: Point,
    properties: LocationProperties,
}

#[derive(Deserialize)]
struct Point {
    /// `[lon, lat]`
    coordinates: Vec<f64>,
}

#[derive(Deserialize)]
struct LocationProperties {
    name: Option<String>,
}

/// Stations of the directory and how many records were not accepted (without coordinates, an
/// invalid id).
pub fn parse_locations(body: &[u8]) -> Result<(Stations, usize), serde_json::Error> {
    let raw: Locations = serde_json::from_slice(body)?;
    let total = raw.features.len();
    let stations: Stations = raw
        .features
        .into_iter()
        .filter_map(|feature| {
            let location: Location = serde_json::from_str(feature.get()).ok()?;
            let &[lon, lat, ..] = location.geometry.coordinates.as_slice() else {
                return None;
            };
            let (id, name) = (location.id, location.properties.name);
            is_safe_id(&id).then(|| {
                let info = info(&id, name, lat, lon);
                (id, info)
            })
        })
        .collect();
    let rejected = total - stations.len();
    Ok((stations, rejected))
}

fn info(wigos_id: &str, name: Option<String>, lat: f64, lon: f64) -> StationInfo {
    // The source issued the numbers `0-0-0-…` itself and found the name in the WMO registry by
    // someone else's index: an Estonian station is listed there as GUIGLO (Côte d'Ivoire).
    let name = name
        // The database would not accept a zero byte in a name, together with the whole directory.
        .map(|name| name.replace(char::is_control, " ").trim().to_owned())
        .filter(|name| !name.is_empty() && !wigos_id.starts_with("0-0-0-"));
    StationInfo {
        id: StationId::new(Source::ESoh.station_prefix(), wigos_id),
        source: Source::ESoh,
        name: name.unwrap_or_else(|| wigos_id.to_owned()),
        lat,
        lon,
        elevation: None,
        aliases: StationAliases {
            // `0-20000-0-<index>` is a station with a WMO index.
            wmo: wigos_id.strip_prefix("0-20000-0-").map(str::to_owned),
            ..StationAliases::default()
        },
    }
}
