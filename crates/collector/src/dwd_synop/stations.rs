//! Which stations we take and what they are called.

use std::collections::HashMap;
use std::fmt;

use ventus_core::{Source, StationAliases, StationId, StationInfo};

use crate::is_safe_id;

/// Stations with a WMO index: `index;latitude;longitude;height;name` from the OSCAR registry. Text
/// reports have no coordinates, and in BUFR some stations lack them.
const STATIONS: &str = include_str!("stations.csv");

/// Station of a report.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    /// WMO index: five digits.
    Wmo(u32),
    /// WIGOS identifier, for stations that were not given a WMO index.
    Wigos(String),
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wmo(number) => write!(f, "{number:05}"),
            Self::Wigos(id) => f.write_str(id),
        }
    }
}

/// Name and location from the report itself.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Place {
    pub name: Option<String>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub elevation: Option<f32>,
}

/// Known stations of one source of reports.
#[derive(Debug)]
pub struct Stations {
    source: Source,
    known: HashMap<Key, StationInfo>,
}

impl Stations {
    /// The directory from the OSCAR registry with the ids of the source `source`.
    pub fn embedded(source: Source) -> Result<Self, String> {
        let lines = STATIONS.lines().filter(|l| !l.starts_with('#'));
        let known = lines.map(|line| {
            station(source, line).ok_or_else(|| format!("bad line in stations.csv: {line:?}"))
        });
        Ok(Self {
            source,
            known: known.collect::<Result<_, _>>()?,
        })
    }

    pub fn get(&self, key: &Key) -> Option<&StationInfo> {
        self.known.get(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = &StationInfo> {
        self.known.values()
    }

    /// Remembers a station that is not in the directory if it is European and its location is
    /// known.
    pub fn learn(&mut self, key: &Key, place: &Place) -> bool {
        if !self.known.contains_key(key) {
            let Some(info) = info(self.source, key, place).filter(|_| is_european(key, place))
            else {
                return false;
            };
            self.known.insert(key.clone(), info);
        }
        true
    }
}

/// A line of the built-in directory.
fn station(source: Source, line: &str) -> Option<(Key, StationInfo)> {
    let mut fields = line.split(';');
    let key = Key::Wmo(fields.next()?.parse().ok()?);
    let lat = fields.next()?.parse().ok()?;
    let lon = fields.next()?.parse().ok()?;
    let elevation = match fields.next()? {
        "" => None,
        metres => Some(metres.parse().ok()?),
    };
    let place = Place {
        name: Some(fields.next()?.to_owned()),
        lat: Some(lat),
        lon: Some(lon),
        elevation,
    };
    let info = info(source, &key, &place)?;
    Some((key, info))
}

fn info(source: Source, key: &Key, place: &Place) -> Option<StationInfo> {
    let id = key.to_string();
    let (lat, lon) = (place.lat?, place.lon?);
    let valid = (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon);
    if !valid || !is_safe_id(&id) {
        return None;
    }
    Some(StationInfo {
        id: StationId::new(source.station_prefix(), &id),
        source,
        name: place.name.clone().unwrap_or_else(|| id.clone()),
        lat,
        lon,
        elevation: place.elevation,
        aliases: StationAliases {
            wmo: matches!(key, Key::Wmo(_)).then_some(id),
            ..StationAliases::default()
        },
    })
}

/// Whether the station is European: the folder has reports of the whole world. WMO indexes are
/// divided into blocks by country; for the others we look at the location.
fn is_european(key: &Key, place: &Place) -> bool {
    match key {
        Key::Wmo(number) => is_european_number(*number),
        Key::Wigos(_) => {
            let within = |value: Option<f64>, min, max| value.is_some_and(|v| v > min && v < max);
            within(place.lat, 34.0, 82.0) && within(place.lon, -32.0, 60.0)
        }
    }
}

/// Europe with Greenland, the Caucasus, Turkey and Cyprus; 60001–60040 are the Canary Islands.
pub fn is_european_number(number: u32) -> bool {
    matches!(number / 1_000, 1..=4 | 6..=8 | 10..=17 | 22 | 26 | 27 | 33 | 34 | 37)
        && !(8_580..=8_599).contains(&number)
        || (60_001..=60_040).contains(&number)
}
