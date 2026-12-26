//! Parsing of SYNOP reports. The fixture `dwd_synop.bufr` has real reports from opendata.dwd.de
//! (18–22 Dec 2026), the reference values are from ecCodes.

#![allow(clippy::expect_used)]

use chrono::{DateTime, TimeDelta, Utc};
use ventus_collector::bufr::Tables;
use ventus_collector::dwd_synop::{
    File, Key, Kind, Place, Report, Stations, assemble, parse_bufr, parse_listing, parse_text,
};
use ventus_core::{Metrics, Observation, Source};

const SYNOP: &[u8] = include_bytes!("fixtures/dwd_synop.bufr");

fn t(s: &str) -> DateTime<Utc> {
    s.parse().expect("valid time")
}

fn stations() -> Stations {
    Stations::embedded(Source::DwdSynop).expect("stations.csv")
}

fn bufr() -> File {
    let tables = Tables::embedded().expect("tables");
    parse_bufr(SYNOP, &tables, &mut stations())
}

fn text(body: &str) -> File {
    parse_text(body, t("2026-12-22T18:12:00Z"), &stations())
}

fn report(file: &File, number: u32) -> &Report {
    let mut reports = file.reports.iter();
    reports
        .find(|r| r.station == Key::Wmo(number))
        .expect("report")
}

#[test]
fn bufr_reports_become_values_in_our_units() {
    let file = bufr();
    assert_eq!((file.reports.len(), file.malformed), (7, 0));
    assert!(!file.truncated);

    let czech = report(&file, 11_414);
    assert_eq!(czech.observed_at, t("2026-12-22T14:00:00Z"));
    let expected = Metrics {
        temperature: Some(1.2),
        dew_point: Some(1.2),
        relative_humidity: Some(100.0),
        wind_speed: Some(2.0),
        wind_direction: Some(30.0),
        pressure_station: Some(938.1),
        pressure_msl: None,
        visibility: Some(900.0),
        precipitation_1h: Some(0.0),
    };
    let close = |a: Option<f32>, b: Option<f32>| match (a, b) {
        (Some(a), Some(b)) => (a - b).abs() < 0.001,
        (a, b) => a == b,
    };
    for metric in ventus_core::Metric::ALL {
        let (got, want) = (metric.get(&czech.metrics), metric.get(&expected));
        assert!(close(got, want), "{metric:?}: {got:?} != {want:?}");
    }
    // From a compressed message: each station has its own values.
    let crimea = report(&file, 33_998).metrics;
    assert!(close(crimea.temperature, Some(4.9)));
    assert!(close(crimea.pressure_station, Some(885.2)));
    assert_eq!(crimea.pressure_msl, None, "mountain station");
}

#[test]
fn unfinished_file_is_noticed() {
    let tables = Tables::embedded().expect("tables");
    let file = parse_bufr(&SYNOP[..SYNOP.len() - 30], &tables, &mut stations());
    assert!(file.truncated);
    assert_eq!(file.reports.len(), 3, "the rest is readable");
}

#[test]
fn text_reports_become_values() {
    let file = text(
        "\u{1}123\r\r\nSMBU01 LZSO 221800\r\r\nAAXX 22181\r\r\n\
         15614 32970 73206 10021 21013 39512 40235 53002\r\r\n 333 60035=\r\r\n\
         15730 NIL=\r\r\n\
         11816 41598 03299 00105 11005 29087 39940 40107 60055=\r\r\n\u{3}",
    );
    assert_eq!((file.reports.len(), file.malformed), (2, 0));
    let sofia = report(&file, 15_614);
    assert_eq!(sofia.observed_at, t("2026-12-22T18:00:00Z"));
    let expected = Metrics {
        temperature: Some(2.1),
        dew_point: Some(-1.3),
        wind_speed: Some(6.0),
        wind_direction: Some(320.0),
        pressure_station: Some(951.2),
        pressure_msl: Some(1_023.5),
        visibility: Some(20_000.0),
        precipitation_1h: Some(3.0),
        ..Metrics::default()
    };
    assert_eq!(sofia.metrics, expected);

    let bratislava = report(&file, 11_816).metrics;
    assert_eq!(bratislava.wind_speed, Some(105.0), "99 and the 00fff group");
    assert_eq!(bratislava.wind_direction, Some(320.0));
    assert_eq!(bratislava.temperature, Some(-0.5));
    assert_eq!(bratislava.relative_humidity, Some(87.0));
    assert_eq!(bratislava.visibility, Some(20_000.0));
    assert_eq!(bratislava.precipitation_1h, Some(5.0));
}

#[test]
fn text_of_ships_and_other_continents_is_ignored() {
    let file = text(
        "SMVD01 KWBC 221800\r\r\nBBXX\r\r\nWXYZ 22181 99450 10300 41598 70502 10021=\r\r\n\u{3}\
         SMAA01 XXXX 221800\r\r\nAAXX 22181\r\r\n72503 41598 70502 10021=\r\r\n\
         SMBZ01 XXXX 221800\r\r\nAAXX 22181\r\r\nNIL=\r\r\n\u{3}",
    );
    assert_eq!((file.reports.len(), file.malformed), (0, 0));
}

#[test]
fn text_with_missing_and_unusual_groups() {
    // Wind in knots, visibility "less than 50 m" (code 90, see fm12.rs), height instead of
    // pressure.
    let file = text("AAXX 22184\r\r\n37871 32/90 /9910 1//// 20021 48512 60021=\r\r\n\u{3}");
    let metrics = report(&file, 37_871).metrics;
    let expected = Metrics {
        wind_speed: Some(10.0 * 1_852.0 / 3_600.0),
        dew_point: Some(2.1),
        ..Metrics::default()
    };
    assert_eq!(metrics, expected);
    // Groups of the national section look like ordinary ones but mean something else.
    let file = text("AAXX 22181\r\r\n11816 41598 73206 10021 555 11155 60105=\r\r\n\u{3}");
    let metrics = report(&file, 11_816).metrics;
    assert_eq!(metrics.temperature, Some(2.1));
    assert_eq!(metrics.precipitation_1h, None);
}

#[test]
fn text_without_wind_unit_loses_only_the_wind() {
    let file = text("AAXX 2218/\r\r\n11816 41598 73206 10021=\r\r\n\u{3}");
    let metrics = report(&file, 11_816).metrics;
    assert_eq!((metrics.temperature, metrics.wind_speed), (Some(2.1), None));
    assert_eq!(metrics.wind_direction, Some(320.0));
    let file = text("AAXX XX181\r\r\n11816 41598 73206 10021=\r\r\n\u{3}");
    assert_eq!((file.reports.len(), file.malformed), (0, 1));
}

#[test]
fn unfinished_text_is_noticed() {
    let whole = "AAXX 22181\r\r\n11816 41598 73206 10021=\r\r\n\u{3}00000000";
    assert!(!text(whole).truncated);
    assert!(text(&whole.repeat(2)[..whole.len() + 30]).truncated);
}

/// The header has only the day of the month: a report for the 31st that came on the 1st belongs to
/// the previous month.
#[test]
fn day_of_month_is_resolved_around_the_month_boundary() {
    let at = |header: &str, published: &str| {
        let body = format!("AAXX {header}\r\r\n11816 41598 73206 10021=\r\r\n\u{3}");
        let file = parse_text(&body, t(published), &stations());
        file.reports.first().map(|r| r.observed_at)
    };
    let new_year = Some(t("2026-12-31T23:00:00Z"));
    assert_eq!(at("31231", "2027-01-01T00:10:00Z"), new_year);
    assert_eq!(
        at("01001", "2026-12-31T23:50:00Z"),
        Some(t("2027-01-01T00:00:00Z")),
        "sent before its time"
    );
    assert_eq!(at("32001", "2027-01-01T00:10:00Z"), None);
}

#[test]
fn stations_are_european_and_have_positions() {
    let mut stations = stations();
    assert!(stations.iter().count() > 3_000);
    for s in stations.iter() {
        assert!((27.0..=85.0).contains(&s.lat), "{s:?}");
        assert!((-75.0..=70.0).contains(&s.lon), "{s:?}");
        assert!(!s.name.is_empty() && !s.name.contains('\0'), "{s:?}");
    }
    let sofia = stations.get(&Key::Wmo(15_614)).expect("known");
    assert_eq!(sofia.id.as_str(), "synop-15614");
    assert_eq!(sofia.aliases.wmo.as_deref(), Some("15614"));

    let place = |lat, lon| Place {
        name: Some("Test".to_owned()),
        lat: Some(lat),
        lon: Some(lon),
        elevation: None,
    };
    let own = Key::Wigos("0-276-3-L926".to_owned());
    assert!(stations.learn(&own, &place(50.0, 10.0)));
    let id = stations.get(&own).expect("learned").id.clone();
    assert_eq!(id.as_str(), "synop-0-276-3-L926");

    let abroad = Key::Wigos("0-840-0-X".to_owned());
    assert!(!stations.learn(&abroad, &place(40.0, -100.0)));
    assert!(!stations.learn(&Key::Wmo(72_503), &place(40.8, -73.9)));
    let unsafe_id = Key::Wigos("0-276-3-A/+#".to_owned());
    assert!(!stations.learn(&unsafe_id, &place(50.0, 10.0)));
    let nowhere = Key::Wmo(10_999);
    assert!(!stations.learn(&nowhere, &Place::default()));
}

#[test]
fn listing_gives_both_kinds_of_files() {
    let html = concat!(
        "<a href=\"../\">../</a>\n",
        "<a href=\"Z__C_EDZW_20261222191701_bda01%2Csynop_bufr_999999_999999__MW_925.bin\">",
        "Z__C_EDZW_20261222191701_bda01,synop_bufr_99999..&gt;</a> 22-Dec-2026 19:22:05    1100\n",
        "<a href=\"Z__C_EDZW_latest_bda01%2Csynop_bufr_999999_999999__MW_XXX.bin\">Z..</a>",
        " 22-Dec-2026 19:22:05    1100\n",
        "<a href=\"gda01-synop-202612221912.txt\">gda01-synop-202612221912.txt</a>",
        "       22-Dec-2026 19:17:01    2480\n",
        "<a href=\"/etc/gda01-synop-1.txt\">x</a> 22-Dec-2026 19:17:01    2480\n",
        "<a href=\"json/\">json/</a>       22-Dec-2026 20:43:11       -\n",
    );
    let files: Vec<_> = parse_listing(html)
        .into_iter()
        .map(|f| (f.kind, f.published_at))
        .collect();
    let expected = [
        (Kind::Bufr, t("2026-12-22T19:22:05Z")),
        (Kind::Text, t("2026-12-22T19:17:01Z")),
    ];
    assert_eq!(files, expected);
}

fn rain(at: DateTime<Utc>, mm: Option<f32>, metrics: Metrics) -> Report {
    Report {
        station: Key::Wmo(10_356),
        observed_at: at,
        metrics,
        rain_10min: mm,
    }
}

#[test]
fn hourly_rain_is_summed_and_later_reports_complete_earlier() {
    let stations = stations();
    let at = |minutes| t("2026-12-22T18:00:00Z") + TimeDelta::minutes(minutes);
    let warm = Metrics {
        temperature: Some(1.0),
        visibility: Some(5_000.0),
        ..Metrics::default()
    };
    let corrected = Metrics {
        temperature: Some(1.5),
        ..Metrics::default()
    };
    let mut reports: Vec<_> = (0..7)
        .map(|i| rain(at(i * 10), Some(0.2), Metrics::default()))
        .collect();
    reports.push(rain(at(60), None, warm));
    reports.push(rain(at(60), None, corrected));
    let run = |reports: &[Report], from, to| {
        let fetched = reports.iter().map(|r| (r, at(65)));
        assemble(fetched, &stations, from, to)
    };
    let observations: Vec<Observation> = run(&reports, at(50), at(61));
    assert_eq!(observations.len(), 2);
    let last = &observations[1];
    assert_eq!(last.observed_at, at(60));
    assert_eq!(last.metrics.precipitation_1h, Some(1.2));
    assert_eq!(last.metrics.temperature, Some(1.5));
    assert_eq!(last.metrics.visibility, Some(5_000.0));

    // One of the six values is missing: the hourly sum is unknown.
    reports.remove(3);
    let observations = run(&reports, at(60), at(61));
    assert_eq!(observations[0].metrics.precipitation_1h, None);
    assert!(run(&reports, at(50), at(60)).is_empty(), "nothing in it");
}
