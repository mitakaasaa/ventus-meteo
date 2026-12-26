//! Parsing of SHMU files and computing the metrics they lack. No I/O.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use ventus_core::derive::saturated;
use ventus_core::{Metric, Metrics, Observation, Source, StationAliases, StationId, StationInfo};

use crate::values::derived_dew_point;

/// Coordinates of the stations: the data does not have them. Where they come from is in the file
/// itself.
const STATIONS: &str = include_str!("stations.csv");

/// Hourly precipitation is the sum of one-minute values. How many of the 60 minutes must be there
/// for the sum to count as an hourly one: the same 90 % as for rule windows.
const MIN_RAIN_MINUTES: usize = 54;
const HOUR: TimeDelta = TimeDelta::hours(1);
const MINUTE: TimeDelta = TimeDelta::minutes(1);

/// How much later than the publication of its file a minute may be (measured on 22 Dec 2026: the
/// newest one is 2 minutes earlier). The documentation calls the time local, but in fact it is UTC;
/// if they change it, the minutes will move an hour ahead, and the file will be rejected instead of
/// being written with a shift.
const AFTER_PUBLISHED: TimeDelta = TimeDelta::minutes(2);

/// A file in the folder listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// The link from the listing, relative to the folder.
    pub href: String,
    /// When it was published. We go by this and not by the time in the name: the name is in local
    /// time.
    pub published_at: DateTime<Utc>,
}

/// Files from an Apache listing. Whatever does not look like a data file is skipped.
pub fn parse_listing(html: &str) -> Vec<FileEntry> {
    html.split("<a href=\"")
        .skip(1)
        .filter_map(|row| {
            let (href, rest) = row.split_once('"')?;
            // Without `/`: a link must not lead outside the folder.
            if !(href.starts_with("aws1min") && href.ends_with(".json")) || href.contains('/') {
                return None;
            }
            let (_, rest) = rest.split_once("<td align=\"right\">")?;
            let time = NaiveDateTime::parse_from_str(rest.get(..16)?, "%Y-%m-%d %H:%M").ok()?;
            Some(FileEntry {
                href: href.to_owned(),
                published_at: time.and_utc(),
            })
        })
        .collect()
}

/// Folders that may have files published in `[from, to]`. A folder is a day in local time: UTC+1 in
/// winter (in summer probably UTC+2, both are taken).
pub fn folders(from: DateTime<Utc>, to: DateTime<Utc>) -> BTreeSet<NaiveDate> {
    let first = (from + TimeDelta::hours(1)).date_naive();
    let last = (to + TimeDelta::hours(2)).date_naive();
    first.iter_days().take_while(|day| *day <= last).collect()
}

/// One minute of one station. The file has more fields: new metrics.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Row {
    #[serde(rename = "ind_kli")]
    station: u32,
    #[serde(deserialize_with = "utc")]
    minuta: DateTime<Utc>,
    t: Option<f64>,
    vlh_rel: Option<f64>,
    tlak: Option<f64>,
    dohl: Option<f64>,
    /// Mean wind speed over the minute.
    vie_pr_rych: Option<f64>,
    /// Mean wind over the minute as a vector.
    vie_vp_rych: Option<f64>,
    vie_vp_smer: Option<f64>,
    /// Precipitation over the minute, mm.
    zra_uhrn: Option<f64>,
}

fn utc<'de, D: serde::Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
    NaiveDateTime::deserialize(d).map(|t| t.and_utc())
}

/// Contents of a file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct File {
    pub rows: Vec<Row>,
    /// How many rows were not accepted: not parsed or with a time in the future.
    pub malformed: usize,
}

#[derive(Deserialize)]
struct RawFile<'a> {
    #[serde(borrow)]
    data: Vec<&'a RawValue>,
}

/// Rows are parsed one by one: an invalid one does not take away the data of the whole network.
pub fn parse_file(body: &[u8]) -> Result<File, serde_json::Error> {
    let raw: RawFile = serde_json::from_slice(body)?;
    let mut file = File::default();
    for row in raw.data {
        match serde_json::from_str(row.get()) {
            Ok(row) => file.rows.push(row),
            Err(error) => {
                tracing::debug!(%error, "malformed row");
                file.malformed += 1;
            }
        }
    }
    Ok(file)
}

impl File {
    /// The time of the rows is UTC, as we understand it. The majority of the stations decides: a
    /// fast clock at one of them is no reason to drop the file of the whole network. An empty file
    /// contradicts nothing.
    pub fn time_is_utc(&self, published_at: DateTime<Utc>) -> bool {
        let mut newest: HashMap<u32, DateTime<Utc>> = HashMap::new();
        for row in &self.rows {
            let minute = newest.entry(row.station).or_insert(row.minuta);
            *minute = row.minuta.max(*minute);
        }
        let ahead = newest
            .values()
            .filter(|t| **t > published_at + AFTER_PUBLISHED);
        newest.is_empty() || ahead.count() * 2 < newest.len()
    }

    /// Drops rows from the future: of stations whose clock is fast.
    pub fn drop_future(&mut self, published_at: DateTime<Utc>) {
        let before = self.rows.len();
        self.rows
            .retain(|row| row.minuta <= published_at + AFTER_PUBLISHED);
        self.malformed += before - self.rows.len();
    }
}

/// Station directory of the network.
#[derive(Debug, Clone)]
pub struct Stations(HashMap<u32, StationInfo>);

impl Stations {
    /// The built-in directory. An error is a line of the file that could not be parsed.
    pub fn embedded() -> Result<Self, String> {
        STATIONS
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| station(line).ok_or_else(|| line.to_owned()))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn get(&self, station: u32) -> Option<&StationInfo> {
        self.0.get(&station)
    }

    pub fn iter(&self) -> impl Iterator<Item = &StationInfo> {
        self.0.values()
    }
}

fn station(line: &str) -> Option<(u32, StationInfo)> {
    let mut fields = line.split(';');
    let id: u32 = fields.next()?.parse().ok()?;
    let name = fields.next()?.to_owned();
    let lat = fields.next()?.parse().ok()?;
    let lon = fields.next()?.parse().ok()?;
    let elevation = match fields.next()? {
        "" => None,
        metres => Some(metres.parse().ok()?),
    };
    let info = StationInfo {
        id: StationId::new(Source::Shmu.station_prefix(), &id.to_string()),
        source: Source::Shmu,
        name,
        lat,
        lon,
        elevation,
        aliases: StationAliases {
            wmo: Some(id.to_string()),
            ..StationAliases::default()
        },
    };
    Some((id, info))
}

/// Rows of one station by time and when they were received.
type Minutes<'a> = BTreeMap<DateTime<Utc>, (&'a Row, DateTime<Utc>)>;

/// Result of the computation.
#[derive(Debug, Default, PartialEq)]
pub struct Assembled {
    /// By station, within a station by time.
    pub observations: Vec<Observation>,
    /// Stations that are not in the directory: we do not accept them without coordinates.
    pub unknown: BTreeSet<u32>,
    /// Values outside the physical limits.
    pub dropped_values: usize,
}

/// Observations for `[from, to)` from the rows of the files (with the time when the file was
/// received). Rows are needed with a margin of an hour before `from`: precipitation is computed
/// from them, and wind from the previous minute.
pub fn assemble<'a>(
    rows: impl IntoIterator<Item = (&'a Row, DateTime<Utc>)>,
    stations: &Stations,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Assembled {
    let mut by_station: BTreeMap<u32, Minutes> = BTreeMap::new();
    for (row, fetched_at) in rows {
        by_station
            .entry(row.station)
            .or_default()
            .insert(row.minuta, (row, fetched_at));
    }
    let mut result = Assembled::default();
    for (id, minutes) in by_station {
        let Some(info) = stations.get(id) else {
            result.unknown.insert(id);
            continue;
        };
        for (&minute, &(row, _)) in minutes.range(from..to) {
            let observation = observe(info, &minutes, minute, row, &mut result.dropped_values);
            result.observations.extend(observation);
        }
    }
    result
}

/// The observation of a station at the minute `minute`, which has the row `row`. `None`: there is
/// nothing of ours in it.
fn observe(
    station: &StationInfo,
    minutes: &Minutes<'_>,
    minute: DateTime<Utc>,
    row: &Row,
    dropped_values: &mut usize,
) -> Option<Observation> {
    let mut metrics = Metrics::default();
    let mut set = |metric: Metric, value: Option<f64>| {
        let Some(value) = value.map(|v| v as f32) else {
            return;
        };
        if metric.is_plausible(value) {
            *metric.slot(&mut metrics) = Some(value);
        } else {
            *dropped_values += 1;
            tracing::debug!(station = %station.id, metric = metric.name(), value, "value dropped");
        }
    };
    set(Metric::Temperature, row.t);
    let humidity = row.vlh_rel.map(|rh| f64::from(saturated(rh as f32)));
    set(Metric::RelativeHumidity, humidity);
    set(Metric::PressureStation, row.tlak);
    set(Metric::Visibility, row.dohl);
    if let Some((previous, _)) = minutes.get(&(minute - MINUTE)) {
        let (speed, direction) = two_minute_wind(previous, row);
        set(Metric::WindSpeed, speed);
        set(Metric::WindDirection, direction);
    }
    let hour = minutes.range(minute - HOUR + MINUTE..=minute);
    // An observation is computed from several files and is ready when the last of them has been
    // received.
    let fetched_at = hour.clone().map(|(_, (_, fetched_at))| *fetched_at).max()?;
    let rain = hour.filter_map(|(_, (row, _))| row.zra_uhrn);
    set(Metric::Precipitation1h, hourly_rain(rain));
    metrics.dew_point = derived_dew_point(&metrics);
    (!metrics.is_empty()).then(|| Observation {
        station: station.id.clone(),
        source: Source::Shmu,
        observed_at: minute,
        fetched_at,
        metrics,
    })
}

/// Wind over two minutes, as with the other sources: speed is a mean, direction is that of the mean
/// vector (the mean of the angles 350° and 10° is 360° and not 180°). In calm weather there is no
/// direction.
fn two_minute_wind(previous: &Row, row: &Row) -> (Option<f64>, Option<f64>) {
    let speed = previous
        .vie_pr_rych
        .zip(row.vie_pr_rych)
        .map(|(a, b)| round((a + b) / 2.0, 100.0));
    let vector = |row: &Row| {
        // Some stations have no vector speed: the weight of a minute is the mean speed.
        let speed = row.vie_vp_rych.or(row.vie_pr_rych);
        let (speed, direction) = speed.zip(row.vie_vp_smer)?;
        let (sin, cos) = direction.to_radians().sin_cos();
        Some((speed * sin, speed * cos))
    };
    let direction = vector(previous)
        .zip(vector(row))
        .map(|((x1, y1), (x2, y2))| (x1 + x2, y1 + y2))
        .filter(|(x, y)| x.hypot(*y) > 0.01)
        .map(|(x, y)| round(x.atan2(y).to_degrees().rem_euclid(360.0), 10.0))
        // North is 360°, as in reports: zero means calm there.
        .map(|degrees| if degrees == 0.0 { 360.0 } else { degrees });
    (speed, direction)
}

/// Sum of one-minute precipitation over an hour; `None`: there are not enough minutes.
fn hourly_rain(minutes: impl Iterator<Item = f64>) -> Option<f64> {
    let (count, sum) = minutes.fold((0, 0.0), |(n, sum), mm| (n + 1, sum + mm));
    (count >= MIN_RAIN_MINUTES).then(|| round(sum, 100.0))
}

fn round(value: f64, scale: f64) -> f64 {
    (value * scale).round() / scale
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(minute: i64) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + TimeDelta::days(20_000) + TimeDelta::minutes(minute)
    }

    fn row(minute: i64) -> Row {
        Row {
            station: 11816,
            minuta: at(minute),
            t: None,
            vlh_rel: None,
            tlak: None,
            dohl: None,
            vie_pr_rych: None,
            vie_vp_rych: None,
            vie_vp_smer: None,
            zra_uhrn: None,
        }
    }

    /// Metrics of the last minute of `rows`.
    fn last(rows: &[Row]) -> Option<Metrics> {
        let stations = Stations::embedded().expect("directory parses");
        let to = rows.iter().map(|r| r.minuta).max().expect("rows");
        let rows = rows.iter().map(|r| (r, at(0)));
        let assembled = assemble(rows, &stations, to, to + MINUTE);
        assembled.observations.first().map(|o| o.metrics)
    }

    #[test]
    fn rain_is_the_sum_of_the_last_sixty_minutes() {
        let rain = |minutes: std::ops::RangeInclusive<i64>| -> Vec<Row> {
            minutes
                .map(|m| Row {
                    // The 5 mm at minute 0 are outside the hour that ends at minute 60.
                    zra_uhrn: Some(if m == 0 { 5.0 } else { 0.1 }),
                    ..row(m)
                })
                .collect()
        };
        let hour = |rows: &[Row]| last(rows).and_then(|m| m.precipitation_1h);
        assert_eq!(hour(&rain(0..=60)), Some(6.0));
        assert_eq!(hour(&rain(7..=60)), Some(5.4), "54 minutes are enough");
        assert_eq!(hour(&rain(8..=60)), None, "53 are not");
    }

    #[test]
    fn wind_is_averaged_over_two_minutes_as_a_vector() {
        let wind = |minute, speed, direction| Row {
            vie_pr_rych: Some(speed),
            vie_vp_rych: Some(speed),
            vie_vp_smer: Some(direction),
            ..row(minute)
        };
        let m = last(&[wind(1, 4.0, 350.0), wind(2, 4.0, 10.0)]).expect("wind");
        assert_eq!(m.wind_speed, Some(4.0));
        assert_eq!(m.wind_direction, Some(360.0));
        // Without the previous minute there is no two-minute mean.
        assert_eq!(last(&[wind(2, 4.0, 10.0)]), None);
        assert_eq!(last(&[wind(0, 4.0, 10.0), wind(2, 4.0, 10.0)]), None);
        let calm = last(&[wind(1, 0.0, 0.0), wind(2, 0.0, 0.0)]).expect("wind");
        assert_eq!((calm.wind_speed, calm.wind_direction), (Some(0.0), None));
    }

    #[test]
    fn impossible_values_are_dropped_alone() {
        let m = last(&[Row {
            t: Some(-999.0),
            vlh_rel: Some(80.0),
            ..row(1)
        }]);
        let m = m.expect("humidity is fine");
        assert_eq!((m.temperature, m.dew_point), (None, None));
        assert_eq!(m.relative_humidity, Some(80.0));
    }

    #[test]
    fn folders_cover_both_local_offsets() {
        let t = |s: &str| s.parse::<DateTime<Utc>>().expect("valid time");
        let days = |from, to| {
            let days = folders(t(from), t(to)).into_iter();
            days.map(|d| d.to_string()).collect::<Vec<_>>()
        };
        assert_eq!(
            days("2026-12-22T10:00:00Z", "2026-12-22T12:00:00Z"),
            ["2026-12-22"]
        );
        assert_eq!(
            days("2026-12-22T21:30:00Z", "2026-12-22T22:30:00Z"),
            ["2026-12-22", "2026-12-23"]
        );
        assert_eq!(
            days("2026-12-22T23:00:00Z", "2026-12-23T01:00:00Z"),
            ["2026-12-23"]
        );
    }

    #[test]
    fn file_in_local_time_is_refused() {
        let file = File {
            rows: vec![row(-5), row(0)],
            malformed: 0,
        };
        assert!(file.time_is_utc(at(2)));
        assert!(file.time_is_utc(at(62)), "old rows after an outage");
        assert!(!file.time_is_utc(at(-58)), "an hour ahead");
        assert!(File::default().time_is_utc(at(0)));
    }

    #[test]
    fn station_with_a_fast_clock_costs_only_its_rows() {
        let of = |station, minute| Row {
            station,
            ..row(minute)
        };
        let mut file = File {
            rows: vec![of(1, 0), of(2, 0), of(3, 0), of(3, 30)],
            malformed: 0,
        };
        assert!(file.time_is_utc(at(2)));
        file.drop_future(at(2));
        assert_eq!((file.rows.len(), file.malformed), (3, 1));
    }

    #[test]
    fn late_minute_renews_the_fetch_time_of_its_hour() {
        let stations = Stations::embedded().expect("directory parses");
        let minute = |m, rain| Row {
            zra_uhrn: rain,
            t: Some(1.0),
            ..row(m)
        };
        let (late, last) = (minute(30, Some(0.1)), minute(60, Some(0.0)));
        let rows = [(&last, at(62)), (&late, at(67))];
        let assembled = assemble(rows, &stations, at(60), at(61));
        assert_eq!(assembled.observations[0].fetched_at, at(67));
    }
}
