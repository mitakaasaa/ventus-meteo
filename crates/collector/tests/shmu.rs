//! Parsing of SHMU files on saved responses. No network calls.

// Test code: `clippy.toml` allows expect only inside `#[test]`, not in helper functions.
#![allow(clippy::expect_used)]

use chrono::{DateTime, Utc};
use ventus_collector::shmu::{Assembled, Stations, assemble, parse_file, parse_listing};
use ventus_core::{Observation, Source, StationId};

const LISTING: &str = include_str!("fixtures/shmu_listing.html");
/// Two files in a row, four stations of the network.
const FILES: [&[u8]; 2] = [
    include_bytes!("fixtures/shmu_aws1min_1.json"),
    include_bytes!("fixtures/shmu_aws1min_2.json"),
];

fn t(s: &str) -> DateTime<Utc> {
    s.parse().expect("valid test time")
}

fn assembled() -> Assembled {
    let files = FILES.map(|body| parse_file(body).expect("real file parses"));
    let stations = Stations::embedded().expect("directory parses");
    let fetched_at = t("2026-12-22T17:30:10Z");
    let rows = files.iter().flat_map(|f| &f.rows).map(|r| (r, fetched_at));
    let (from, to) = (t("2026-12-22T17:00:00Z"), t("2026-12-22T17:30:00Z"));
    assemble(rows, &stations, from, to)
}

fn at<'a>(assembled: &'a Assembled, station: &str, time: &str) -> &'a Observation {
    let station = StationId::new("shmu", station);
    let mut observations = assembled.observations.iter();
    observations
        .find(|o| o.station == station && o.observed_at == t(time))
        .expect("observation exists")
}

#[test]
fn listing_gives_files_with_publication_time() {
    let files = parse_listing(LISTING);
    assert_eq!(files.len(), 4);
    assert_eq!(files[0].href, "aws1min%20-%202026-12-22%2000-00-00.json");
    // The name has local time, the listing UTC.
    assert_eq!(files[0].published_at, t("2026-12-21T23:00:00Z"));
    assert_eq!(files[3].published_at, t("2026-12-22T18:05:00Z"));
}

#[test]
fn listing_links_outside_the_folder_are_ignored() {
    let row = |href: &str| {
        format!("<a href=\"{href}\">x</a></td><td align=\"right\">2026-12-21 23:00  </td>")
    };
    assert_eq!(parse_listing(&row("aws1min-1.json")).len(), 1);
    for href in [
        "aws1min/../../x.json",
        "https://example.org/x.json",
        "/x.json",
    ] {
        assert!(parse_listing(&row(href)).is_empty(), "{href}");
    }
    assert!(parse_listing("<html>maintenance</html>").is_empty());
}

#[test]
fn rows_become_observations_in_our_units() {
    let assembled = assembled();
    assert_eq!(assembled.dropped_values, 0);
    // A file boundary: the wind at 17:20 comes from minutes of different files.
    let obs = at(&assembled, "11816", "2026-12-22T17:20:00Z");
    assert_eq!(obs.source, Source::Shmu);
    let m = obs.metrics;
    assert_eq!(m.temperature, Some(5.7));
    assert_eq!(m.relative_humidity, Some(95.0));
    assert_eq!(m.dew_point, Some(5.0));
    assert_eq!(m.pressure_station, Some(994.1));
    assert_eq!(m.wind_speed, Some(2.4));
    assert_eq!(m.wind_direction, Some(275.5));
    assert_eq!((m.pressure_msl, m.visibility), (None, None));
    // Ten minutes of precipitation are not an hour.
    assert_eq!(m.precipitation_1h, None);
}

#[test]
fn first_minute_has_no_two_minute_wind() {
    let assembled = assembled();
    let first = at(&assembled, "11816", "2026-12-22T17:15:00Z").metrics;
    assert_eq!((first.wind_speed, first.wind_direction), (None, None));
    assert_eq!(first.temperature, Some(5.7));
}

#[test]
fn station_without_coordinates_is_not_accepted() {
    let assembled = assembled();
    assert_eq!(assembled.unknown.iter().collect::<Vec<_>>(), [&11919]);
    let known = ["shmu-11800", "shmu-11816", "shmu-11930"];
    let accepted = assembled.observations.iter();
    assert!(
        accepted
            .clone()
            .all(|o| known.contains(&o.station.as_str()))
    );
    assert_eq!(accepted.count(), 30);
}

#[test]
fn malformed_row_costs_only_itself() {
    let body = br#"{"data": [
        {"ind_kli": 11816, "minuta": "2026-12-22T17:15:00", "t": 1.5},
        {"ind_kli": 11816, "minuta": "yesterday", "t": 1.5},
        {"ind_kli": 11816, "minuta": "2026-12-22T17:16:00", "t": "x"}]}"#;
    let file = parse_file(body).expect("parses");
    assert_eq!((file.rows.len(), file.malformed), (1, 2));
}

#[test]
fn directory_has_a_position_for_every_station() {
    let stations = Stations::embedded().expect("directory parses");
    assert_eq!(stations.iter().count(), 98);
    for s in stations.iter() {
        // Slovakia.
        assert!((47.7..49.7).contains(&s.lat), "{s:?}");
        assert!((16.8..22.6).contains(&s.lon), "{s:?}");
        assert!(!s.name.is_empty(), "{s:?}");
    }
}
