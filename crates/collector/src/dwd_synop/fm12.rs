//! SYNOP reports as text (FM 12): `11816 32970 70502 10021 20004 39940 40107 52005=`. Some
//! countries (Bulgaria, Moldova) do not give BUFR for exchange, and some do not give all stations.

use chrono::{DateTime, Datelike, Months, NaiveDate, TimeDelta, Utc};
use ventus_core::{Metric, Metrics};

use super::report::{File, Report};
use super::stations::{Key, Stations};
use crate::values::convert;

/// The measurement time and the unit of wind speed are common to the reports of a bulletin.
#[derive(Debug, Clone, Copy)]
struct Header {
    observed_at: DateTime<Utc>,
    /// `None`: the unit is not given, and the speeds in the reports of the bulletin cannot be
    /// understood.
    wind_unit: Option<&'static str>,
}

/// Parses a file of bulletins. `published_at`: a report has only the day of the month, without the
/// year and the month. The text does not give the location of stations, so only those known to the
/// directory are taken.
pub fn parse_text(text: &str, published_at: DateTime<Utc>, stations: &Stations) -> File {
    let mut file = File {
        // A bulletin ends with `\x03`: if it is missing, the file is still being written.
        truncated: text
            .rsplit('\u{3}')
            .next()
            .is_some_and(|rest| rest.contains(|c: char| c.is_ascii_alphabetic())),
        ..File::default()
    };
    // `\x03` is the end of a bulletin.
    for bulletin in text.split('\u{3}') {
        let mut header = None;
        for report in bulletin.split('=') {
            let mut groups: &[&str] = &report.split_ascii_whitespace().collect::<Vec<_>>();
            // The header is before the first report and sometimes before each of them. BBXX and
            // OOXX are ships and mobile stations.
            if let Some(at) = groups
                .iter()
                .rposition(|g| matches!(*g, "AAXX" | "BBXX" | "OOXX"))
            {
                header = match groups[at..] {
                    ["AAXX", time, ..] => {
                        let header = parse_header(time, published_at);
                        file.malformed += usize::from(header.is_none());
                        header
                    }
                    _ => None,
                };
                groups = groups.get(at + 2..).unwrap_or_default();
            }
            if let (Some(header), [station, groups @ ..]) = (header, groups) {
                add_report(&mut file, stations, header, station, groups);
            }
        }
    }
    file
}

/// Adds the report of a station to `file`. `groups` are those after the station index.
fn add_report(
    file: &mut File,
    stations: &Stations,
    header: Header,
    station: &str,
    groups: &[&str],
) {
    // A bulletin without reports.
    if station == "NIL" {
        return;
    }
    let Some(number) = digits(station).filter(|_| station.len() == 5) else {
        file.malformed += 1;
        return;
    };
    let station = Key::Wmo(number);
    if stations.get(&station).is_none() {
        return;
    }
    let mut values = Values::default();
    values.parse(groups, header.wind_unit);
    file.dropped_values += values.dropped;
    if !values.metrics.is_empty() {
        file.reports.push(Report {
            station,
            observed_at: header.observed_at,
            metrics: values.metrics,
            rain_10min: None,
        });
    }
}

/// The group `YYGGi`: day of the month, hour and unit of wind.
fn parse_header(group: &str, published_at: DateTime<Utc>) -> Option<Header> {
    let (time, unit) = group.split_at_checked(4)?;
    let value = digits(time).filter(|_| unit.len() == 1)?;
    let (day, hour) = (value / 100, value % 100);
    let wind_unit = match unit {
        "0" | "1" => Some("m/s"),
        "3" | "4" => Some("kn"),
        _ => None,
    };
    // The last such day that is not later than the publication; the measurement time may be
    // slightly later than it.
    let latest = published_at + TimeDelta::hours(1);
    let month = NaiveDate::from_ymd_opt(latest.year(), latest.month(), 1)?;
    let observed_at = (0..2)
        .filter_map(|ago| {
            let month = month.checked_sub_months(Months::new(ago))?;
            Some(month.with_day(day)?.and_hms_opt(hour, 0, 0)?.and_utc())
        })
        .find(|at| *at <= latest)?;
    Some(Header {
        observed_at,
        wind_unit,
    })
}

fn digits(group: &str) -> Option<u32> {
    let all = !group.is_empty() && group.bytes().all(|b| b.is_ascii_digit());
    all.then(|| group.parse().ok()).flatten()
}

#[derive(Debug, Default)]
struct Values {
    metrics: Metrics,
    dropped: usize,
}

impl Values {
    fn set(&mut self, metric: Metric, raw: f64, unit: &str) {
        let value = convert(metric, raw, unit);
        self.dropped += usize::from(value.is_none());
        *metric.slot(&mut self.metrics) = value;
    }

    /// Groups after the station index. `NIL`: there is no report.
    fn parse(&mut self, groups: &[&str], wind_unit: Option<&str>) {
        let [indicator, wind, rest @ ..] = groups else {
            return;
        };
        if indicator.len() != 5 || wind.len() != 5 {
            return;
        }
        if let Some(metres) = indicator.get(3..).and_then(digits).and_then(visibility) {
            self.set(Metric::Visibility, metres, "m");
        }
        let mut rest = rest;
        self.wind(wind, &mut rest, wind_unit);

        // Section 1 is groups by ascending first digit; section 3 begins with `333`. The other
        // sections are sea and national ones, group numbers mean something else there.
        let mut section = 1;
        for group in rest {
            match *group {
                "333" => section = 3,
                "444" | "555" => return,
                g if g.starts_with("222") => section = 2,
                g if g.len() != 5 || !g.is_ascii() => {}
                g if section == 1 => self.first_section(g),
                g if section == 3 && g.starts_with('6') => self.rain(g),
                _ => {}
            }
        }
    }

    /// `Nddff`, and for speeds from 99 also `00fff`.
    fn wind(&mut self, group: &str, rest: &mut &[&str], unit: Option<&str>) {
        let direction = group.get(1..3).and_then(digits);
        let mut speed = group.get(3..).and_then(digits);
        if let (Some(99), [next, after @ ..]) = (speed, *rest)
            && let Some(more) = next.strip_prefix("00").filter(|m| m.len() == 3)
        {
            speed = digits(more);
            *rest = after;
        }
        if let (Some(speed), Some(unit)) = (speed, unit) {
            self.set(Metric::WindSpeed, f64::from(speed), unit);
        }
        // 00 is calm, 99 is variable.
        match direction {
            Some(0) if speed == Some(0) => self.set(Metric::WindDirection, 0.0, "°"),
            Some(tens @ 1..=36) => {
                self.set(Metric::WindDirection, f64::from(tens) * 10.0, "°");
            }
            _ => {}
        }
    }

    fn first_section(&mut self, group: &str) {
        let Some(value) = group.get(2..).and_then(digits).map(f64::from) else {
            return;
        };
        // Pressure is in tenths of hPa without the leading digit of the thousands.
        let pressure = |min: u32| {
            let tenths = group.get(1..).and_then(digits)?;
            let tenths = if tenths < min {
                tenths + 10_000
            } else {
                tenths
            };
            Some(f64::from(tenths) / 10.0)
        };
        match group.as_bytes() {
            [b'1', b'0', ..] => self.set(Metric::Temperature, value / 10.0, "°C"),
            [b'1', b'1', ..] => self.set(Metric::Temperature, -value / 10.0, "°C"),
            [b'2', b'0', ..] => self.set(Metric::DewPoint, value / 10.0, "°C"),
            [b'2', b'1', ..] => self.set(Metric::DewPoint, -value / 10.0, "°C"),
            [b'2', b'9', ..] => self.set(Metric::RelativeHumidity, value, "%"),
            [b'3', ..] => {
                if let Some(hpa) = pressure(3_000) {
                    self.set(Metric::PressureStation, hpa, "hPa");
                }
            }
            // `41…48`: at mountain stations this is the height of an isobaric surface and not
            // pressure.
            [b'4', b'0' | b'9', ..] => {
                if let Some(hpa) = pressure(5_000) {
                    self.set(Metric::PressureMsl, hpa, "hPa");
                }
            }
            [b'6', ..] => self.rain(group),
            _ => {}
        }
    }

    /// `6RRRt`: only hourly sums are taken (`t` = 5).
    fn rain(&mut self, group: &str) {
        let Some(amount) = group.get(1..4).and_then(digits) else {
            return;
        };
        if !group.ends_with('5') {
            return;
        }
        let mm = match amount {
            // A trace.
            990 => 0.0,
            991.. => f64::from(amount - 990) / 10.0,
            _ => f64::from(amount),
        };
        self.set(Metric::Precipitation1h, mm, "mm");
    }
}

/// Visibility by the code `VV` (table 4377), m. We do not take code 90 ("less than 50 m"):
/// Azerbaijan and Georgia send it instead of 99, while BUFR has 50 km in the same reports (22 Dec
/// 2026: 14 of 14).
fn visibility(code: u32) -> Option<f64> {
    let km = match code {
        0..=50 => f64::from(code) / 10.0,
        56..=80 => f64::from(code - 50),
        81..=89 => f64::from(code - 80) * 5.0 + 30.0,
        91 => 0.05,
        92 => 0.2,
        93 => 0.5,
        94 => 1.0,
        95 => 2.0,
        96 => 4.0,
        97 => 10.0,
        98 => 20.0,
        99 => 50.0,
        _ => return None,
    };
    Some(km * 1_000.0)
}
