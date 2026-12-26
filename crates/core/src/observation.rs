use std::fmt;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use crate::metric::Metric;
use crate::station::{StationId, StationInfo};

/// Where an observation came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Source {
    /// Environment Canada, MSC SWOB (OGC API `swob-realtime`).
    #[serde(rename = "msc-swob")]
    MscSwob,
    /// Slovak Hydrometeorological Institute (SHMÚ), open one-minute data.
    #[serde(rename = "shmu")]
    Shmu,
    /// EUMETNET E-SOH: surface observations of European weather services in one API.
    #[serde(rename = "e-soh")]
    ESoh,
    /// SYNOP reports of European weather services from the international exchange, published by DWD
    /// (the German weather service).
    #[serde(rename = "dwd-synop")]
    DwdSynop,
    /// METAR reports of European airports from the NOAA Aviation Weather Center.
    #[serde(rename = "metar")]
    Metar,
    /// Danish Meteorological Institute (DMI): Denmark, the Faroes, Greenland.
    #[serde(rename = "dmi")]
    Dmi,
    /// Finnish Meteorological Institute (FMI).
    #[serde(rename = "fmi")]
    Fmi,
    /// Icelandic Meteorological Office (Veðurstofa Íslands) and the road administration.
    #[serde(rename = "imo")]
    Imo,
    /// Weather service of Switzerland.
    #[serde(rename = "meteoswiss")]
    MeteoSwiss,
    /// Weather service of Hungary.
    #[serde(rename = "hungaromet")]
    HungaroMet,
    /// Institute of Meteorology and Water Management of Poland (IMGW-PIB).
    #[serde(rename = "imgw")]
    Imgw,
    /// Slovenian Environment Agency (ARSO).
    #[serde(rename = "arso")]
    Arso,
    /// Weather service of Cyprus (Department of Meteorology).
    #[serde(rename = "cy-dom")]
    CyDom,
    /// KNMI stations (Netherlands) in the Buienradar feed.
    #[serde(rename = "buienradar")]
    Buienradar,
    /// Weather service of Estonia (Keskkonnaagentuur).
    #[serde(rename = "ilmateenistus")]
    Ilmateenistus,
    /// Italian networks (regions, civil protection, MeteoNetwork) in MeteoHub.
    #[serde(rename = "meteohub")]
    MeteoHub,
    /// Weather service of Sweden (SMHI).
    #[serde(rename = "smhi")]
    Smhi,
    /// Weather service of Romania (ANM).
    #[serde(rename = "meteoromania")]
    MeteoRomania,
    /// Weather service of Croatia (DHMZ).
    #[serde(rename = "dhmz")]
    Dhmz,
    /// Weather service of Portugal (IPMA).
    #[serde(rename = "ipma")]
    Ipma,
    /// Weather service of Latvia (LVĢMC).
    #[serde(rename = "lvgmc")]
    Lvgmc,
    /// Weather service of Lithuania (LHMT).
    #[serde(rename = "lhmt")]
    Lhmt,
    /// Automatic stations of Belgium (RMI/KMI).
    #[serde(rename = "rmi")]
    Rmi,
    /// Weather service of Czechia (ČHMÚ).
    #[serde(rename = "chmi")]
    Chmi,
    /// Automatic stations of Austria (GeoSphere).
    #[serde(rename = "geosphere")]
    GeoSphere,
    /// Reports of weather services from WIS 2.0, the WMO exchange system (Austria, Serbia).
    #[serde(rename = "wis2")]
    Wis2,
    /// Synthetic network of stations `syn-<n>`, **for load tests only**. It never shares a database
    /// with real data: weatherd refuses to start on such a database.
    #[serde(rename = "synthetic")]
    Synthetic,
}

impl Source {
    pub const ALL: [Source; 27] = [
        Self::MscSwob,
        Self::Shmu,
        Self::ESoh,
        Self::DwdSynop,
        Self::Metar,
        Self::Dmi,
        Self::Fmi,
        Self::Imo,
        Self::MeteoSwiss,
        Self::HungaroMet,
        Self::Imgw,
        Self::Arso,
        Self::CyDom,
        Self::Buienradar,
        Self::Ilmateenistus,
        Self::MeteoHub,
        Self::Smhi,
        Self::MeteoRomania,
        Self::Dhmz,
        Self::Ipma,
        Self::Lvgmc,
        Self::Lhmt,
        Self::Rmi,
        Self::Chmi,
        Self::GeoSphere,
        Self::Wis2,
        Self::Synthetic,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MscSwob => "msc-swob",
            Self::Shmu => "shmu",
            Self::ESoh => "e-soh",
            Self::DwdSynop => "dwd-synop",
            Self::Metar => "metar",
            Self::Dmi => "dmi",
            Self::Fmi => "fmi",
            Self::Imo => "imo",
            Self::MeteoSwiss => "meteoswiss",
            Self::HungaroMet => "hungaromet",
            Self::Imgw => "imgw",
            Self::Arso => "arso",
            Self::CyDom => "cy-dom",
            Self::Buienradar => "buienradar",
            Self::Ilmateenistus => "ilmateenistus",
            Self::MeteoHub => "meteohub",
            Self::Smhi => "smhi",
            Self::MeteoRomania => "meteoromania",
            Self::Dhmz => "dhmz",
            Self::Ipma => "ipma",
            Self::Lvgmc => "lvgmc",
            Self::Lhmt => "lhmt",
            Self::Rmi => "rmi",
            Self::Chmi => "chmi",
            Self::GeoSphere => "geosphere",
            Self::Wis2 => "wis2",
            Self::Synthetic => "synthetic",
        }
    }

    /// Prefix of the source's station ids (`msc` in `msc-2202578`). It goes into URLs and topics:
    /// changing it breaks consumers. It contains no hyphen, and none is a prefix of another.
    pub fn station_prefix(self) -> &'static str {
        match self {
            Self::MscSwob => "msc",
            Self::Shmu => "shmu",
            Self::ESoh => "esoh",
            Self::DwdSynop => "synop",
            Self::Metar => "metar",
            Self::Dmi => "dmi",
            Self::Fmi => "fmi",
            Self::Imo => "imo",
            Self::MeteoSwiss => "meteoswiss",
            Self::HungaroMet => "hungaromet",
            Self::Imgw => "imgw",
            Self::Arso => "arso",
            Self::CyDom => "cydom",
            Self::Buienradar => "buienradar",
            Self::Ilmateenistus => "ilmateenistus",
            Self::MeteoHub => "meteohub",
            Self::Smhi => "smhi",
            Self::MeteoRomania => "meteoromania",
            Self::Dhmz => "dhmz",
            Self::Ipma => "ipma",
            Self::Lvgmc => "lvgmc",
            Self::Lhmt => "lhmt",
            Self::Rmi => "rmi",
            Self::Chmi => "chmi",
            Self::GeoSphere => "geosphere",
            Self::Wis2 => "wis2",
            Self::Synthetic => "syn",
        }
    }

    /// Delivery margin for places where the age of a measurement is compared with the service clock
    /// (the `stale` flag). It is not the p99 of the delay but a rounded-up value at which a healthy
    /// station does not look silent. The condition for a new source: step + publication delay +
    /// polling pause ≤ allowed silence (2.5 steps, at least 10 minutes) + margin; with a 10-minute
    /// step, delay + pause ≤ 15 minutes + margin. For a source that publishes what it has
    /// accumulated once an hour the delay is over an hour, although it measures every 10 minutes.
    pub fn max_delay(self) -> TimeDelta {
        TimeDelta::minutes(match self {
            Self::MscSwob
            | Self::Metar
            | Self::Fmi
            | Self::Ilmateenistus
            | Self::MeteoRomania
            | Self::Rmi
            | Self::Synthetic => 10,
            Self::Shmu
            | Self::Dmi
            | Self::MeteoSwiss
            | Self::HungaroMet
            | Self::Imgw
            | Self::Arso
            | Self::CyDom
            | Self::Buienradar
            | Self::Lvgmc
            | Self::Lhmt
            | Self::GeoSphere
            | Self::Wis2 => 20,
            Self::ESoh | Self::DwdSynop | Self::Smhi | Self::Dhmz | Self::Ipma => 40,
            // Some stations send their ten-minute data in one batch once an hour.
            Self::Imo => 50,
            Self::MeteoHub => 70,
            // Files come once an hour, and at ~30 stations they lack the last 40 minutes.
            Self::Chmi => 100,
        })
    }

    /// If the newest measurement of a source is older than this, the source is down. For one-minute
    /// networks 15 minutes of silence is already a problem, while for E-SOH it can be normal: the
    /// step is 10 minutes, publication takes another 5–8, polling is every 3. METAR comes mostly at
    /// :20, :30, :50 and :00, and German SYNOP reports (every 10 minutes) are published after 5–30.
    /// National networks also have a 10-minute step, most take up to 10 more to publish; Poland,
    /// Hungary and Italy take 20 and longer. Hourly networks publish an hour's data after 1–40
    /// minutes, and it stays the latest until the next one. The Czech network measures every 10
    /// minutes but publishes once an hour.
    ///
    /// Not the same as [`Source::max_delay`]: that is a margin for a single station, the latest of
    /// the healthy ones, and this is for the first of them.
    pub fn stale_after(self) -> TimeDelta {
        TimeDelta::minutes(match self {
            Self::MscSwob | Self::Shmu | Self::Synthetic => 15,
            Self::ESoh
            | Self::Dmi
            | Self::Fmi
            | Self::Imo
            | Self::MeteoSwiss
            | Self::Arso
            | Self::CyDom
            | Self::Buienradar
            | Self::Ilmateenistus
            | Self::Rmi
            | Self::GeoSphere => 30,
            Self::DwdSynop | Self::Metar | Self::HungaroMet | Self::Imgw | Self::MeteoHub => 45,
            Self::Smhi
            | Self::MeteoRomania
            | Self::Dhmz
            | Self::Ipma
            | Self::Lvgmc
            | Self::Lhmt
            | Self::Chmi
            | Self::Wis2 => 120,
        })
    }

    /// Whose station this is, by the id prefix. No allocations: called on every rule transition.
    pub fn of_station(station: &StationId) -> Option<Self> {
        let (prefix, _) = station.as_str().split_once('-')?;
        Self::ALL.into_iter().find(|s| s.station_prefix() == prefix)
    }
}

/// A set of sources: `Copy`, no allocations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SourceSet(u32);

// Each source has its own bit.
const _: () = assert!(Source::ALL.len() <= u32::BITS as usize);

impl SourceSet {
    fn bit(source: Source) -> u32 {
        1 << source as u8
    }

    pub fn insert(&mut self, source: Source) {
        self.0 |= Self::bit(source);
    }

    pub fn remove(&mut self, source: Source) {
        self.0 &= !Self::bit(source);
    }

    pub fn contains(self, source: Source) -> bool {
        self.0 & Self::bit(source) != 0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl std::str::FromStr for Source {
    type Err = UnknownSource;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|source| source.as_str() == s)
            .ok_or_else(|| UnknownSource(s.to_owned()))
    }
}

/// The string does not match any known [`Source`] (for example, when read from the database).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown source {0:?}")]
pub struct UnknownSource(pub String);

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One measurement of one metric at a station (the value is in SI).
#[derive(Debug, Clone, PartialEq)]
pub struct Measurement {
    pub station: StationId,
    pub metric: Metric,
    pub observed_at: DateTime<Utc>,
    pub fetched_at: DateTime<Utc>,
    pub source: Source,
    pub value: f32,
}

/// Metric values of one observation, already in SI. `None`: no value (the station does not measure
/// it, or the value is missing or was rejected by quality or range).
///
/// `f32` rather than `f64`: 7 significant digits are more than enough for weather data, and the hot
/// state takes half the memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Metrics {
    /// Air temperature, °C.
    pub temperature: Option<f32>,
    /// Dew point, °C.
    pub dew_point: Option<f32>,
    /// Relative humidity, %.
    pub relative_humidity: Option<f32>,
    /// Wind speed at 10 m, 2-minute mean, m/s. A 10-minute mean for SYNOP reports, for European
    /// national networks and for E-SOH stations that have no 2-minute one.
    pub wind_speed: Option<f32>,
    /// Wind direction at 10 m over the same period, degrees (where it blows from).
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

impl Metrics {
    /// Complements `self` with values from `other`: where `other` has a value, it wins.
    ///
    /// Needed when several records arrive for the same station and time (for example, a one-minute
    /// and an hourly report, or a correction).
    pub fn merge_from(&mut self, other: &Metrics) {
        // Through `Metric::ALL` rather than field by field: a new metric gets here by itself (the
        // compiler checks that `get`/`slot` are complete through `match`).
        for metric in Metric::ALL {
            if let Some(v) = metric.get(other) {
                *metric.slot(self) = Some(v);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        *self == Metrics::default()
    }
}

/// One observation: station + time + metric values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub station: StationId,
    pub source: Source,
    /// Time of the measurement (UTC).
    pub observed_at: DateTime<Utc>,
    /// When we received this observation from the source (UTC).
    pub fetched_at: DateTime<Utc>,
    pub metrics: Metrics,
}

/// How a batch relates to what came before it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Origin {
    /// A regular poll: the latest minutes.
    #[default]
    Live,
    /// Catching up: what was missed recently, in order and before live data. For the rules these
    /// are the same measurements that would have arrived in time.
    CatchUp,
    /// The past collected after newer data.
    History,
    /// Fresh values while catching up has not reached them yet: only to answer "what is it like
    /// now". They will come again, in order, so they go neither into history nor to the rules.
    Preview,
}

impl Origin {
    /// Whether the batch came in time order. Only such batches are checked by the rules: with the
    /// others transitions would be out of order.
    pub fn in_order(self) -> bool {
        matches!(self, Self::Live | Self::CatchUp)
    }
}

/// Whether the database writer is ready to accept the past that is being caught up after downtime.
/// It always accepts live data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WriterState {
    #[default]
    Ready,
    /// Still writing what it received: the next chunk would stay in the channel, which is not
    /// infinite.
    Busy,
    /// Writing fails: in the buffer the past would push out live data.
    Failing,
}

/// Observations of one request to a provider, a poll or an archive chunk, and the metadata of their
/// stations.
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    /// Whose batch it is. An empty one needs it too: a live batch without observations means that
    /// catching up is over for this source, while for others it may still be running.
    pub source: Source,
    pub origin: Origin,
    pub stations: Vec<StationInfo>,
    pub observations: Vec<Observation>,
}

impl Batch {
    /// An empty live batch.
    pub fn new(source: Source) -> Self {
        Self {
            source,
            origin: Origin::default(),
            stations: Vec::new(),
            observations: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.observations.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_takes_present_values_and_keeps_others() {
        let mut base = Metrics {
            temperature: Some(1.0),
            wind_speed: Some(3.0),
            ..Metrics::default()
        };
        let newer = Metrics {
            temperature: Some(2.0),
            pressure_msl: Some(1013.0),
            ..Metrics::default()
        };
        base.merge_from(&newer);
        assert_eq!(base.temperature, Some(2.0));
        assert_eq!(base.wind_speed, Some(3.0));
        assert_eq!(base.pressure_msl, Some(1013.0));
    }

    #[test]
    fn source_roundtrips_through_string() {
        assert_eq!("msc-swob".parse::<Source>(), Ok(Source::MscSwob));
        assert_eq!("synthetic".parse::<Source>(), Ok(Source::Synthetic));
        for source in Source::ALL {
            assert_eq!(source.as_str().parse::<Source>(), Ok(source));
        }
        assert!("nope".parse::<Source>().is_err());
    }

    #[test]
    fn station_prefix_tells_the_source() {
        for source in Source::ALL {
            let station = StationId::new(source.station_prefix(), "0-20000-0-06260");
            assert_eq!(Source::of_station(&station), Some(source));
        }
        for id in ["", "msc", "mscx-1", "knmi-06260"] {
            assert_eq!(Source::of_station(&StationId::from(id.to_owned())), None);
        }
    }

    #[test]
    fn source_set_keeps_sources_apart() {
        let mut set = SourceSet::default();
        assert!(set.is_empty());
        set.insert(Source::Shmu);
        set.insert(Source::ESoh);
        set.remove(Source::MscSwob);
        assert!(set.contains(Source::Shmu) && set.contains(Source::ESoh));
        assert!(!set.contains(Source::MscSwob) && !set.contains(Source::Synthetic));
        set.remove(Source::Shmu);
        assert!(!set.contains(Source::Shmu) && !set.is_empty());
    }

    #[test]
    fn source_serializes_as_its_name() {
        for source in Source::ALL {
            let json = serde_json::to_string(&source).ok();
            assert_eq!(json, Some(format!("\"{}\"", source.as_str())));
            let back: Option<Source> = json.and_then(|j| serde_json::from_str(&j).ok());
            assert_eq!(back, Some(source));
        }
    }
}
