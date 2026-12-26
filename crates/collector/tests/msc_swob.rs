//! Parsing and normalization of MSC SWOB on saved API responses. No network calls.

// Test code: `clippy.toml` allows expect only inside `#[test]`, not in helper functions.
#![allow(clippy::expect_used)]

use chrono::{DateTime, Utc};
use ventus_collector::msc_swob::{
    Dedup, Feature, Normalized, Rejection, ValueDrop, normalize, parse_page,
};
use ventus_core::{Batch, Metric, Source, StationId};

const REAL_PAGE: &[u8] = include_bytes!("fixtures/swob_realtime_page.json");
const EDGE_CASES: &[u8] = include_bytes!("fixtures/swob_edge_cases.json");

fn t(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .expect("valid test time")
        .with_timezone(&Utc)
}

/// "Now" for the fixtures: a little later than the newest records in them.
fn now() -> DateTime<Utc> {
    t("2026-12-06T18:15:00Z")
}

fn feature<'a>(features: &'a [Feature], id: &str) -> &'a Feature {
    features
        .iter()
        .find(|f| f.id == id)
        .unwrap_or_else(|| panic!("fixture has feature {id}"))
}

fn normalized(features: &[Feature], id: &str) -> Normalized {
    normalize(feature(features, id), now(), now()).expect("record must be accepted")
}

fn close(a: Option<f32>, b: f32) -> bool {
    a.is_some_and(|a| (a - b).abs() < 1e-3)
}

// --- A real API response ---

#[test]
fn real_page_parses_completely() {
    let page = parse_page(REAL_PAGE).expect("real page parses");
    assert_eq!(page.features.len(), 30);
    let accepted = page
        .features
        .iter()
        .filter(|f| normalize(f, now(), now()).is_ok())
        .count();
    // In the real response all records are usable (some have single values dropped).
    assert_eq!(accepted, 30);
}

#[test]
fn real_record_is_converted_to_si() {
    let page = parse_page(REAL_PAGE).expect("real page parses");
    let n = normalized(&page.features, "2026-12-06-1814-CVXS-AUTO-minute-swob.xml");

    assert_eq!(n.observation.station, StationId::new("msc", "1096453"));
    assert_eq!(n.observation.source, Source::MscSwob);
    assert_eq!(n.observation.observed_at, t("2026-12-06T18:14:00Z"));

    let m = n.observation.metrics;
    assert!(close(m.temperature, 1.7));
    assert!(close(m.dew_point, -1.9));
    assert!(close(m.relative_humidity, 77.0));
    // 30.9 km/h → 8.583 m/s
    assert!(close(m.wind_speed, 30.9 / 3.6), "{:?}", m.wind_speed);
    assert!(close(m.wind_direction, 188.0));
    assert!(close(m.pressure_station, 936.4));
    assert!(close(m.precipitation_1h, 0.0));
    assert_eq!(m.pressure_msl, None);
    assert!(n.dropped.is_empty());

    assert_eq!(n.station.name, "PRINCE GEORGE AIRPORT AUTO");
    assert!((n.station.lat - 53.888996).abs() < 1e-9);
    assert!((n.station.lon - -122.67208).abs() < 1e-9);
    assert!(close(n.station.elevation, 680.44));
    assert_eq!(n.station.aliases.tc.as_deref(), Some("VXS"));
    assert_eq!(n.station.aliases.wmo.as_deref(), Some("71302"));
}

/// 17:16 at an hourly station is a special report: its precipitation has accumulated since 17:00.
#[test]
fn precipitation_since_the_top_of_the_hour_is_not_the_last_hour() {
    let page = parse_page(REAL_PAGE).expect("real page parses");
    let precipitation = |id: &str| {
        let n = normalized(&page.features, id);
        let partial = (Metric::Precipitation1h, ValueDrop::PartialHour);
        (
            n.observation.metrics.precipitation_1h,
            n.dropped.contains(&partial),
        )
    };

    assert_eq!(
        precipitation("2026-12-06-1716-CYER-AUTO-swob.xml"),
        (None, true)
    );
    // An hourly and a one-minute report are taken as they are.
    assert_eq!(
        precipitation("2026-12-06-1700-CMRF-AUTO-swob.xml"),
        (Some(0.0), false)
    );
    assert_eq!(
        precipitation("2026-12-06-1814-CTLS-AUTO-minute-swob.xml"),
        (Some(0.5), false)
    );
}

// --- Pitfalls ---

#[test]
fn values_are_dropped_individually() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    let n = normalized(&page.features, "ok-values-and-drops");
    let m = n.observation.metrics;

    assert!(close(m.temperature, -20.4));
    // No quality flag means that the quality is unknown: accepted.
    assert!(close(m.relative_humidity, 82.0));
    // A string with a number and conversion km → m.
    assert!(close(m.visibility, 2500.0));
    // "MSNG" is just a missing value, not an error.
    assert_eq!(m.pressure_msl, None);

    assert_eq!(m.wind_speed, None);
    assert_eq!(m.wind_direction, None);
    assert_eq!(m.pressure_station, None);
    assert_eq!(m.dew_point, None);

    let reason = |metric| {
        n.dropped
            .iter()
            .find(|(m, _)| *m == metric)
            .map(|(_, r)| r.clone())
    };
    assert_eq!(reason(Metric::WindSpeed), Some(ValueDrop::Quality(-10.0)));
    assert_eq!(
        reason(Metric::WindDirection),
        Some(ValueDrop::Unit("mph-ish".to_owned()))
    );
    assert_eq!(
        reason(Metric::PressureStation),
        Some(ValueDrop::MissingUnit)
    );
    assert_eq!(reason(Metric::DewPoint), Some(ValueDrop::OutOfRange(99.0)));
    assert_eq!(n.dropped.len(), 4);
}

/// `data_flag` is not read: "incomplete" precipitation (4), an hourly sum without some of the
/// minutes that is lower than the real one by their precipitation, is better than an hour without
/// precipitation.
#[test]
fn data_flag_does_not_drop_values() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    let precipitation = |id| {
        let n = normalized(&page.features, id);
        let reason = n
            .dropped
            .iter()
            .find(|(m, _)| *m == Metric::Precipitation1h)
            .map(|(_, r)| r.clone());
        (n.observation.metrics.precipitation_1h, reason)
    };
    let incomplete = precipitation("data-flag-incomplete-minute-a");
    assert!(close(incomplete.0, 1.2) && incomplete.1.is_none());
    let listed = precipitation("data-flag-list-minute-c");
    assert!(close(listed.0, 0.4) && listed.1.is_none());
    assert_eq!(precipitation("data-flag-trace-minute-b"), (Some(0.0), None));
    let derived = precipitation("data-flag-derived-minute-d");
    assert!(close(derived.0, 0.6) && derived.1.is_none());

    // The same for wind; the quality flag is compared as a whole.
    let n = normalized(&page.features, "data-flag-incomplete-minute-a");
    assert!(close(n.observation.metrics.wind_speed, 10.0));
    assert_eq!(n.observation.metrics.temperature, None);
    assert!(
        n.dropped
            .contains(&(Metric::Temperature, ValueDrop::Quality(100.7)))
    );
}

#[test]
fn numeric_ids_and_kpa_are_accepted() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    let n = normalized(&page.features, "numeric-ids-and-kpa");
    assert_eq!(n.observation.station.as_str(), "msc-1000002");
    assert_eq!(n.station.aliases.wmo.as_deref(), Some("71000"));
    assert!(close(n.observation.metrics.pressure_msl, 1013.0));
    // No height in the coordinates is not an error.
    assert_eq!(n.station.elevation, None);
    // No name: we substitute the id.
    assert_eq!(n.station.name, "1000002");
}

#[test]
fn partner_ids_and_names_are_kept_and_trimmed() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    let n = normalized(&page.features, "unknown-extra-fields-are-ignored");
    assert_eq!(n.observation.station.as_str(), "msc-ON-MNRF-AFFES_OGI");
    assert_eq!(n.station.name, "Ogoki Camp");
}

#[test]
fn broken_records_are_rejected_with_reason() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    let reject = |id| normalize(feature(&page.features, id), now(), now()).err();
    assert_eq!(reject("future-time"), Some(Rejection::FutureTime));
    assert_eq!(reject("no-time"), Some(Rejection::NoTime));
    assert_eq!(reject("unsafe-id"), Some(Rejection::InvalidStationId));
    assert_eq!(reject("no-geometry"), Some(Rejection::NoGeometry));
    assert_eq!(reject("no-valid-metrics"), Some(Rejection::NoValidMetrics));
    assert_eq!(reject("no-station-id"), Some(Rejection::NoStationId));
}

/// A record that cannot be parsed at all does not affect the others; control characters are removed
/// from names: Postgres would not accept a zero byte.
#[test]
fn malformed_record_does_not_spoil_the_page() {
    let record = |id: &str, coordinates: &str, time: &str| {
        format!(
            r#"{{"id": "{id}", "geometry": {{"coordinates": {coordinates}}}, "properties": {{
                "msc_id-value": "1", "stn_nam-value": "A\u0000B", "icao_stn_id-value": "\u0000",
                "date_tm-value": {time}, "air_temp": 1.0, "air_temp-uom": "°C"}}}}"#
        )
    };
    let time = r#""2026-12-06T18:10:00Z""#;
    let body = format!(
        r#"{{"features": [{}, {}, {}, {}]}}"#,
        record("null-coordinates", "null", time),
        record("null-in-coordinates", "[null, null]", time),
        record("number-for-time", "[1, 2]", "20261206"),
        record("good", "[1, 2]", time),
    );
    let page = parse_page(body.as_bytes()).expect("page is valid json");
    assert_eq!(page.malformed, 3);
    let mut batch = Batch::new(Source::MscSwob);
    let stats = Dedup::default().ingest(page, now(), now(), &mut batch);
    assert_eq!((stats.rows, stats.rejected), (4, 3));
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(batch.stations[0].name, "AB");
    assert_eq!(batch.stations[0].aliases.icao, None);

    parse_page(b"<html>").expect_err("not a page at all");
}

#[test]
fn next_link_is_found() {
    let page = parse_page(EDGE_CASES).expect("edge cases parse");
    assert_eq!(
        page.next_url(),
        Some("https://api.weather.gc.ca/collections/swob-realtime/items?offset=9&limit=9")
    );
    let real = parse_page(REAL_PAGE).expect("real page parses");
    assert_eq!(real.next_url(), None);
}

// --- Deduplication with an overlapping window ---

#[test]
fn overlapping_polls_yield_each_record_once() {
    let mut dedup = Dedup::default();

    let mut first = Batch::new(Source::MscSwob);
    let s1 = dedup.ingest(
        parse_page(REAL_PAGE).expect("parses"),
        now(),
        now(),
        &mut first,
    );
    assert_eq!(s1.new_observations, 30);
    assert_eq!(s1.duplicates, 0);
    assert_eq!(first.observations.len(), 30);

    // The next poll returned the same window: there are no new records.
    let mut second = Batch::new(Source::MscSwob);
    let s2 = dedup.ingest(
        parse_page(REAL_PAGE).expect("parses"),
        now(),
        now(),
        &mut second,
    );
    assert_eq!(s2.duplicates, 30);
    assert!(second.is_empty());
}

#[test]
fn rejected_records_are_remembered_too() {
    let mut dedup = Dedup::default();
    let mut batch = Batch::new(Source::MscSwob);
    let s = dedup.ingest(
        parse_page(EDGE_CASES).expect("parses"),
        now(),
        now(),
        &mut batch,
    );
    assert_eq!(s.new_observations, 7);
    assert_eq!((s.rejected, s.deferred), (5, 1));
    // Except the record from the future.
    assert_eq!(dedup.len(), 12);
}

/// The record from the future is not lost: when its time comes, the next poll accepts it.
#[test]
fn record_from_the_future_is_accepted_when_its_time_comes() {
    let mut dedup = Dedup::default();
    let ingest = |dedup: &mut Dedup, now| {
        let mut batch = Batch::new(Source::MscSwob);
        let page = parse_page(EDGE_CASES).expect("parses");
        let stats = dedup.ingest(page, now, now, &mut batch);
        (stats, batch)
    };
    let (stats, batch) = ingest(&mut dedup, now());
    let future = StationId::new("msc", "1000003");
    assert!(!batch.observations.iter().any(|o| o.station == future));
    assert_eq!(stats.deferred, 1);
    // Not yet: put off again and not dropped.
    let (stats, _) = ingest(&mut dedup, now());
    assert_eq!((stats.deferred, stats.rejected), (1, 0));

    // The same response after its time (earlier, given the margin for clock skew).
    let (stats, batch) = ingest(&mut dedup, t("2027-12-30T23:56:00Z"));
    assert_eq!((stats.new_observations, stats.duplicates), (1, 12));
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(batch.observations[0].station, future);
    assert_eq!(batch.observations[0].observed_at, t("2027-12-31T00:00:00Z"));
}

#[test]
fn prune_forgets_records_older_than_cutoff() {
    let mut dedup = Dedup::default();
    let mut batch = Batch::new(Source::MscSwob);
    dedup.ingest(
        parse_page(REAL_PAGE).expect("parses"),
        now(),
        now(),
        &mut batch,
    );
    // All records of the fixture are between ~17:00 and 18:14.
    dedup.prune(t("2026-12-06T18:00:00Z"));
    assert!(dedup.len() < 30);
    assert!(!dedup.is_empty());
    dedup.prune(t("2026-12-06T19:00:00Z"));
    assert!(dedup.is_empty());
}
