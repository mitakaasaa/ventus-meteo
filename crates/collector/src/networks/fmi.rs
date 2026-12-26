//! FMI (Finland): WFS, the stored query `multipointcoverage` for the whole country,
//! `https://opendata.fmi.fi/wfs`.
//!
//! The response is three lists: points of the stations, "latitude longitude time" and rows of
//! values in the same order. Hourly precipitation comes only at HH:00, in between it is computed
//! from the ten-minute intensity.

use std::collections::HashMap;

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use roxmltree::{Document, Node};
use ventus_core::{Metric, Source, StationId};

use super::readings::{Station, parse_xml};
use super::{Http, Readings};
use crate::{ProviderError, Span};

const QUERY: &str = "fmi::observations::weather::multipointcoverage";
/// The whole of Finland: west, south, east, north.
const BBOX: &str = "19,59,32,71";
const RAIN: &str = "ri_10min";

const METRICS: [(&str, Metric, &str); 8] = [
    ("t2m", Metric::Temperature, "°C"),
    ("td", Metric::DewPoint, "°C"),
    ("rh", Metric::RelativeHumidity, "%"),
    ("ws_10min", Metric::WindSpeed, "m/s"),
    ("wd_10min", Metric::WindDirection, "°"),
    ("p_sea", Metric::PressureMsl, "hPa"),
    ("vis", Metric::Visibility, "m"),
    ("r_1h", Metric::Precipitation1h, "mm"),
];

pub(super) async fn read(http: &Http, span: Span) -> Result<Readings, ProviderError> {
    let time = |t: DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
    let names: Vec<_> = METRICS
        .iter()
        .map(|(name, ..)| *name)
        .chain([RAIN])
        .collect();
    let mut url = http.url("wfs")?;
    url.query_pairs_mut()
        .append_pair("service", "WFS")
        .append_pair("version", "2.0.0")
        .append_pair("request", "getFeature")
        .append_pair("storedquery_id", QUERY)
        .append_pair("bbox", BBOX)
        .append_pair("timestep", "10")
        .append_pair("parameters", &names.join(","))
        .append_pair("starttime", &time(span.from))
        // Both boundaries are inclusive.
        .append_pair("endtime", &time(span.to - TimeDelta::seconds(1)));
    parse(&String::from_utf8_lossy(&http.get(url).await?))
}

pub fn parse(xml: &str) -> Result<Readings, ProviderError> {
    let document = parse_xml(xml)?;
    let find = |name: &str| {
        let mut nodes = document.descendants();
        nodes.find(|n| n.tag_name().name() == name)
    };
    let mut readings = Readings::new(Source::Fmi);
    // A period without data is a response without a coverage.
    let (Some(positions), Some(tuples)) = (find("positions"), find("doubleOrNilReasonTupleList"))
    else {
        if find("FeatureCollection").is_some() {
            return Ok(readings);
        }
        return Err(ProviderError::Format("not a feature collection".to_owned()));
    };
    let fields: Vec<&str> = document
        .descendants()
        .filter(|n| n.tag_name().name() == "field")
        .filter_map(|n| n.attribute("name"))
        .collect();
    let positions: Vec<&str> = words(positions).collect();
    let (positions, rest) = positions.as_chunks::<3>();
    let tuples: Vec<&str> = words(tuples).collect();
    if fields.is_empty() || !rest.is_empty() || positions.len() * fields.len() != tuples.len() {
        return Err(ProviderError::Format(
            "positions and values do not match".to_owned(),
        ));
    }

    let stations = stations(&document, &mut readings);
    let rows = positions.iter().zip(tuples.chunks_exact(fields.len()));
    for (&[lat, lon, time], row) in rows {
        let at = time.parse().ok();
        let at = at.and_then(|t| DateTime::<Utc>::from_timestamp(t, 0));
        let (Some(station), Some(at)) = (stations.get(&(lat, lon)), at) else {
            readings.malformed += 1;
            continue;
        };
        for (field, value) in fields.iter().zip(row) {
            // No value is `NaN`.
            let Some(value) = value.parse::<f64>().ok().filter(|v| v.is_finite()) else {
                continue;
            };
            if *field == RAIN {
                // Intensity, mm/h, 10-minute mean.
                readings.rain(station, at, value / 6.0);
            } else if let Some((_, metric, unit)) = METRICS.iter().find(|(n, ..)| n == field) {
                readings.set(station, at, *metric, value, unit);
            }
        }
    }
    Ok(readings)
}

fn words<'a>(node: Node<'a, '_>) -> impl Iterator<Item = &'a str> {
    node.text().unwrap_or_default().split_ascii_whitespace()
}

/// Stations by coordinates, as the same text that is in the rows of values. The code is in the
/// `gml:id` of the point.
fn stations<'a>(
    document: &'a Document<'_>,
    readings: &mut Readings,
) -> HashMap<(&'a str, &'a str), StationId> {
    let mut stations = HashMap::new();
    let mut shared = Vec::new();
    let points = document
        .descendants()
        .filter(|n| n.tag_name().name() == "Point");
    for point in points {
        let child = |name: &str| point.children().find(|n| n.tag_name().name() == name);
        let id = point.attributes().find(|a| a.name() == "id");
        let code = id.and_then(|id| id.value().strip_prefix("point-"));
        let mut position = child("pos").into_iter().flat_map(words);
        let (Some(code), Some(lat), Some(lon)) = (code, position.next(), position.next()) else {
            readings.malformed += 1;
            continue;
        };
        let station = Station {
            code,
            name: child("name").and_then(|n| n.text()).unwrap_or_default(),
            lat: lat.parse().unwrap_or(f64::NAN),
            lon: lon.parse().unwrap_or(f64::NAN),
            ..Station::default()
        };
        if let Some(id) = readings.station(&station)
            && stations.insert((lat, lon), id).is_some()
        {
            shared.push((lat, lon));
        }
    }
    // Two stations at one point: there is no way to tell whose values are whose.
    for position in shared {
        readings.malformed += 1;
        stations.remove(&position);
    }
    stations
}
