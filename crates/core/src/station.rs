use std::fmt;

use serde::{Deserialize, Serialize};

use crate::observation::Source;

/// Station identifier with a source prefix, for example `msc-2202578`.
///
/// It goes into URLs and MQTT topics, so the format is stable: changing it breaks consumers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StationId(String);

impl StationId {
    /// Builds an id from the source prefix and the native station identifier.
    pub fn new(prefix: &str, native_id: &str) -> Self {
        Self(format!("{prefix}-{native_id}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for StationId {
    /// For a ready string (for example, from a URL). The format is not checked: an id that does not
    /// exist simply will not be found in the hot state.
    fn from(s: String) -> Self {
        Self(s)
    }
}

/// Other identifiers of the same station, so that a consumer can match it with their own data.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StationAliases {
    /// ICAO code (airports only), for example `CYVR`.
    pub icao: Option<String>,
    /// WMO index, for example `71892`.
    pub wmo: Option<String>,
    /// Transport Canada code (3 characters), for example `ZEV`.
    pub tc: Option<String>,
}

/// Station metadata. Changes rarely, comes together with observations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StationInfo {
    pub id: StationId,
    /// The source of the station's metadata and observations.
    pub source: Source,
    pub name: String,
    /// Latitude, degrees (WGS84).
    pub lat: f64,
    /// Longitude, degrees (WGS84).
    pub lon: f64,
    /// Height above sea level, m.
    pub elevation: Option<f32>,
    pub aliases: StationAliases,
}
