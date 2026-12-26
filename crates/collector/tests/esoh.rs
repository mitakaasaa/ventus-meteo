//! Parsing of E-SOH responses on saved API responses. No network calls.

// Test code: `clippy.toml` allows expect only inside `#[test]`, not in helper functions.
#![allow(clippy::expect_used)]

use chrono::{DateTime, Utc};
use ventus_collector::esoh::{Meaning, Readings, Stations, choose, parse_locations};
use ventus_collector::rain::TenMinuteRain;
use ventus_core::{Metric, Metrics, Observation, StationId};

const AREA: &[u8] = include_bytes!("fixtures/esoh_area.json");
const LOCATIONS: &[u8] = include_bytes!("fixtures/esoh_locations.json");

fn t(s: &str) -> DateTime<Utc> {
    s.parse().expect("valid test time")
}

fn now() -> DateTime<Utc> {
    t("2026-12-21T21:10:00Z")
}

fn observations(body: &[u8], stations: &mut Stations) -> (Vec<Observation>, usize) {
    let mut readings = Readings::default();
    let mut rain = TenMinuteRain::default();
    readings.add(body, &mut rain, now()).expect("parses");
    readings.observations(&rain, stations, t("2026-12-21T20:00:00Z"), now())
}

fn metrics(observations: &[Observation], station: &str, time: &str) -> Metrics {
    let station = StationId::new("esoh", station);
    let mut found = observations.iter();
    found
        .find(|o| o.station == station && o.observed_at == t(time))
        .expect("observation exists")
        .metrics
}

fn real() -> Vec<Observation> {
    let mut stations = parse_locations(LOCATIONS).expect("parses").0;
    let (observations, unknown) = observations(AREA, &mut stations);
    assert_eq!(unknown, 0);
    observations
}

#[test]
fn two_minute_wind_is_preferred_and_hourly_means_are_ignored() {
    // Finland: 21:00 also has hourly means (5.8 °C, 95 %, 6.5 m/s).
    let m = metrics(&real(), "0-246-0-100683", "2026-12-21T21:00:00Z");
    assert_eq!(m.temperature, Some(6.0));
    assert_eq!(m.relative_humidity, Some(94.0));
    assert_eq!(m.dew_point, Some(5.1));
    assert_eq!((m.wind_speed, m.wind_direction), (Some(7.6), Some(200.0)));
}

#[test]
fn placeholders_are_not_values() {
    // Réunion: next to the real ones there are −273 °C, 0 % and 0 hPa "over 10 minutes".
    let observations = real();
    let m = metrics(&observations, "0-250-0-61980", "2026-12-21T21:00:00Z");
    assert_eq!(m.temperature, Some(24.3));
    assert_eq!(m.relative_humidity, Some(79.0));
    assert_eq!(m.pressure_station, Some(1011.0));
    assert_eq!(m.pressure_msl, Some(1012.0));
    assert_eq!((m.wind_speed, m.wind_direction), (Some(2.8), Some(190.0)));
    // Mayotte: −0.1 mm is a trace.
    let traces = metrics(&observations, "0-250-0-67005", "2026-12-21T21:00:00Z");
    assert_eq!(traces.precipitation_1h, Some(0.0));
}

#[test]
fn hourly_rain_is_summed_from_ten_minutes() {
    let observations = real();
    let rain = |time| metrics(&observations, "0-578-0-40005", time).precipitation_1h;
    assert_eq!(rain("2026-12-21T21:00:00Z"), Some(0.58));
    // There are no six consecutive periods yet.
    assert_eq!(rain("2026-12-21T20:50:00Z"), None);
}

#[test]
fn missing_dew_point_is_derived() {
    let body = response(&[
        ("air_temperature:2.0:point:PT0S", "°C", 20.0),
        ("relative_humidity:2.0:point:PT0S", "%", 50.0),
    ]);
    let (observations, unknown) = observations(body.as_bytes(), &mut Stations::new());
    // The station was not in the directory: the coordinates come from the response.
    assert_eq!(unknown, 1);
    let m = observations.first().expect("observation").metrics;
    assert_eq!(m.dew_point, Some(9.3));
}

/// A response with one station: the coverage itself, not a collection.
fn response(values: &[(&str, &str, f64)]) -> String {
    let parameters: Vec<_> = values
        .iter()
        .map(|(key, unit, _)| {
            format!(r#""{key}": {{"unit": {{"symbol": {{"value": "{unit}"}}}}}}"#)
        })
        .collect();
    let ranges: Vec<_> = values
        .iter()
        .map(|(key, _, value)| format!(r#""{key}": {{"values": [{value}]}}"#))
        .collect();
    format!(
        r#"{{"type": "Coverage", "metocean:wigosId": "0-1-0-x",
            "domain": {{"axes": {{"x": {{"values": [10.5]}}, "y": {{"values": [60.5]}},
                                  "t": {{"values": ["2026-12-21T21:00:00Z"]}}}}}},
            "parameters": {{{}}}, "ranges": {{{}}}}}"#,
        parameters.join(","),
        ranges.join(",")
    )
}

#[test]
fn bad_values_are_dropped_one_by_one() {
    let body = response(&[
        ("air_temperature:2.0:point:PT0S", "°C", -32767.0),
        ("relative_humidity:2.0:point:PT0S", "%", 100.1),
        ("wind_speed:10.0:mean:PT2M", "furlong", 3.0),
        ("wind_speed:2.0:point:PT0S", "m/s", 3.0),
    ]);
    let (observations, _) = observations(body.as_bytes(), &mut Stations::new());
    let expected = Metrics {
        relative_humidity: Some(100.0),
        ..Metrics::default()
    };
    assert_eq!(observations.first().expect("observation").metrics, expected);
}

/// The order of parameters in a response is random: the value must not depend on it, otherwise the
/// same measurement would look corrected from poll to poll.
#[test]
fn choice_between_kinds_does_not_depend_on_their_order() {
    let mut kinds = [
        ("air_pressure:134.0:point:PT0S", "hPa", 992.0),
        ("air_pressure:0.0:point:PT0S", "hPa", 1008.4),
        ("air_temperature:2.0:point:PT1M", "°C", 2.0),
        ("air_temperature:2.0:mean:PT1M", "°C", 1.0),
    ];
    for _ in 0..2 {
        let body = response(&kinds);
        let (observations, _) = observations(body.as_bytes(), &mut Stations::new());
        let m = observations.first().expect("observation").metrics;
        assert_eq!(m.pressure_station, Some(1008.4));
        assert_eq!(m.temperature, Some(1.0));
        kinds.reverse();
    }
}

#[test]
fn future_moments_wait() {
    let body = response(&[("air_temperature:2.0:point:PT0S", "°C", 1.0)]);
    let mut readings = Readings::default();
    let early = t("2026-12-21T20:50:00Z");
    let mut rain = TenMinuteRain::default();
    readings
        .add(body.as_bytes(), &mut rain, early)
        .expect("parses");
    assert_eq!(readings.stats.deferred, 1);
    let (observations, _) = readings.observations(&rain, &mut Stations::new(), early, early);
    assert_eq!(observations, []);
}

#[test]
fn malformed_coverage_costs_only_itself() {
    let good = response(&[("air_temperature:2.0:point:PT0S", "°C", 1.0)]);
    let bad_id = good.replace("0-1-0-x", "0/1/#");
    let body = format!(r#"{{"coverages": [{{"domain": 1}}, {bad_id}, {good}]}}"#);
    let mut readings = Readings::default();
    let mut rain = TenMinuteRain::default();
    readings
        .add(body.as_bytes(), &mut rain, now())
        .expect("parses");
    assert_eq!((readings.stats.coverages, readings.stats.rejected), (3, 2));
    let found = readings.observations(
        &rain,
        &mut Stations::new(),
        t("2026-12-21T20:00:00Z"),
        now(),
    );
    assert_eq!(found.0.len(), 1);
}

#[test]
fn parameters_are_chosen_by_kind() {
    let metric = |key| match choose(key) {
        Some(Meaning::Metric(metric, _)) => Some(metric),
        _ => None,
    };
    assert_eq!(
        metric("air_pressure:631.29:point:PT0S"),
        Some(Metric::PressureStation)
    );
    assert_eq!(
        metric("rainfall_amount:2.0:point:PT1H"),
        Some(Metric::Precipitation1h)
    );
    assert_eq!(
        choose("precipitation_amount:0.0:sum:PT10M"),
        Some(Meaning::TenMinuteRain)
    );
    for ignored in [
        "air_temperature:2.0:mean:PT1H",
        "air_temperature:2.0:point:PT10M",
        "air_temperature:0.05:point:PT0S",
        "wind_speed:2.0:point:PT0S",
        "wind_speed:10.0:maximum:PT10M",
        "precipitation_amount:0.0:sum:PT0S",
        "air_temperature",
        "",
    ] {
        assert_eq!(choose(ignored), None, "{ignored}");
    }
}

#[test]
fn directory_has_names_and_positions() {
    let (stations, rejected) = parse_locations(LOCATIONS).expect("parses");
    assert_eq!((stations.len(), rejected), (6, 0));
    let bratislava = &stations["0-20000-0-11816"];
    assert_eq!(bratislava.id.as_str(), "esoh-0-20000-0-11816");
    assert_eq!(bratislava.name, "BRATISLAVA_LETISKO");
    assert_eq!((bratislava.lat, bratislava.lon), (48.17028, 17.2075));
    assert_eq!(bratislava.aliases.wmo.as_deref(), Some("11816"));
    // An Estonian station under someone else's name.
    assert_eq!(stations["0-0-0-115"].name, "0-0-0-115");
}
