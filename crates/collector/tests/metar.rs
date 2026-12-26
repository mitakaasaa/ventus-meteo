//! Parsing of METAR: real reports from aviationweather.gov (22 Dec 2026).

#![allow(clippy::expect_used)]

use std::io::Write;

use chrono::{DateTime, Utc};
use ventus_collector::metar::{Stations, gunzip, parse_api, parse_csv, parse_report};
use ventus_core::Metrics;

const HEADER: &str = "raw_text,station_id,observation_time,latitude,longitude,temp_c,elevation_m";

fn t(s: &str) -> DateTime<Utc> {
    s.parse().expect("valid time")
}

fn near(value: Option<f32>, expected: f32) -> bool {
    value.is_some_and(|v| (v - expected).abs() < 0.05)
}

#[test]
fn report_becomes_values_in_our_units() {
    let metrics = parse_report(
        "METAR LZIB 222030Z 29005KT 9000 BKN015 07/05 Q1012 TEMPO 0800 BKN010",
        Some(129.0),
    );
    assert!(near(metrics.wind_speed, 2.57));
    assert!(near(metrics.pressure_station, 996.6));
    let expected = Metrics {
        temperature: Some(7.0),
        dew_point: Some(5.0),
        wind_direction: Some(290.0),
        // Nothing is taken from the TEMPO forecast.
        visibility: Some(9_000.0),
        wind_speed: metrics.wind_speed,
        pressure_station: metrics.pressure_station,
        ..Metrics::default()
    };
    assert_eq!(metrics, expected);
}

#[test]
fn unusual_groups() {
    let fog = parse_report(
        "SPECI UMMS 222041Z 11003MPS 080V150 0400 0250S R13L/P2000N PRFG OVC001 06/06 Q1015 NOSIG",
        None,
    );
    assert_eq!(fog.wind_speed, Some(3.0));
    assert_eq!(fog.visibility, Some(400.0));
    assert_eq!(fog.pressure_station, None, "elevation is unknown");

    let american = "SPECI ETEB 222040Z AUTO VRB12G20KT 0400 FG BKN000 M01/M02 A2996 RMK AO2 $";
    let american = parse_report(american, Some(0.0));
    assert_eq!(american.wind_direction, None);
    assert!(near(american.wind_speed, 6.17), "mean, not the gust");
    assert_eq!(american.temperature, Some(-1.0));
    assert!(near(american.pressure_station, 1_014.6));

    let norwegian = "METAR ENUG 222020Z AUTO 26011KT 200V280 9999NDV /// 04/M06 Q1006 W///S6";
    let norwegian = parse_report(norwegian, None);
    assert_eq!(norwegian.visibility, Some(10_000.0));
    assert_eq!(norwegian.dew_point, Some(-6.0));

    let clear = parse_report(
        "METAR LFBM 222030Z AUTO 00000KT CAVOK M00/// Q////",
        Some(9.0),
    );
    assert_eq!(clear.visibility, Some(10_000.0));
    assert_eq!(clear.wind_direction, Some(0.0));
    let zero = clear.temperature.expect("temperature");
    assert!(zero == 0.0 && zero.is_sign_positive(), "M00 is not -0");
    assert_eq!((clear.dew_point, clear.pressure_station), (None, None));

    // The wind sensor has failed: the group is missing or consists of slashes only.
    for calm in ["9999 CLR", "///// 9999 CLR"] {
        let raw = format!("METAR ETEB 222055Z AUTO {calm} 05/02 Q1012");
        let metrics = parse_report(&raw, Some(0.0));
        assert_eq!(metrics.temperature, Some(5.0), "{raw}");
        assert_eq!(metrics.visibility, Some(10_000.0), "{raw}");
        assert!(metrics.pressure_station.is_some() && metrics.wind_speed.is_none());
    }

    let empty = "METAR UGAM 222030Z AUTO /////KT //// ////// ///// Q////";
    assert_eq!(parse_report(empty, Some(10.0)), Metrics::default());
    for broken in [
        "",
        "METAR",
        "METAR LZIB 222030Z NIL",
        "é é/é Qé 1é/22",
        "KT Q 05KT",
    ] {
        assert_eq!(parse_report(broken, Some(10.0)), Metrics::default());
    }
}

#[test]
fn csv_rows_are_read_and_changed_columns_are_an_error() {
    let csv = format!(
        "{HEADER}\n\
         \"METAR LZIB 222030Z 29005KT 9000 07/05 Q1012, X\",LZIB,2026-12-22T20:30:00.000Z,48.17,17.207,7,129\n\
         \"METAR LFVP 222000Z\",LFVP,2026-12-22T20:00:00.000Z,-99.99,-99.99,,\n\
         \"METAR BROKEN\",LZKZ,yesterday,48,21,7,230\n"
    );
    let (reports, malformed) = parse_csv(&csv).expect("columns are the same");
    assert_eq!((reports.len(), malformed), (2, 1));
    assert_eq!(reports[0].station, "LZIB");
    assert_eq!(reports[0].observed_at, t("2026-12-22T20:30:00Z"));
    assert_eq!(reports[0].elevation, Some(129.0));
    assert_eq!(reports[1].elevation, None);

    assert!(parse_csv("station_id,raw_text\n").is_err());
    assert!(parse_csv("<html>").is_err());
}

const STATIONS: &str = r#"[
    {"icaoId": "LZIB", "wmoId": "11816", "site": "Bratislava/Stefanik", "lat": 48.17,
     "lon": 17.207, "elev": 129, "siteType": ["METAR", "TAF"]},
    {"icaoId": "LZKZ", "wmoId": null, "site": null, "lat": 48.663, "lon": 21.241, "elev": 230,
     "siteType": ["METAR"]},
    {"icaoId": "LZXX", "site": "Forecast only", "lat": 48.0, "lon": 21.0, "siteType": ["TAF"]},
    {"icaoId": "EGYP", "site": "Falklands", "lat": -51.82, "lon": -58.448, "elev": 70,
     "siteType": ["METAR"]},
    {"icaoId": "LLBG", "site": "Tel Aviv", "lat": 32.0, "lon": 34.9, "siteType": ["METAR"]},
    {"icaoId": 7, "site": "Malformed"},
    {"icaoId": null, "site": "Buoy", "lat": 48.0, "lon": 1.0, "siteType": ["METAR"]}
]"#;

#[test]
fn only_european_airports_are_taken() {
    let mut stations = Stations::parse(STATIONS.as_bytes()).expect("list");
    let mut ids: Vec<_> = stations.iter().map(|s| s.id.as_str().to_owned()).collect();
    ids.sort();
    assert_eq!(ids, ["metar-LZIB", "metar-LZKZ"]);
    let named = |id| {
        let found = stations.iter().find(|s| s.id.as_str() == id);
        found.expect("known").name.clone()
    };
    assert_eq!(named("metar-LZKZ"), "LZKZ", "no name in the list");

    let api = r#"[
        {"icaoId": "LZIB", "obsTime": 1797971400, "reportTime": "2026-12-22T21:00:00.000Z",
         "rawOb": "METAR LZIB 222030Z 29005KT 9000 07/05 Q1012", "lat": 48.17, "lon": 17.2},
        {"icaoId": "LFVP", "obsTime": 1797971400, "rawOb": "METAR LFVP 222030Z 29005KT 07/05",
         "lat": 46.764, "lon": -56.17, "elev": 8},
        {"icaoId": "LOWW", "obsTime": 1797971400, "rawOb": "METAR LOWW 222030Z 29005KT 07/05",
         "lat": 48.11, "lon": 16.57, "elev": 183},
        {"icaoId": "LOWL", "obsTime": 1797971400, "rawOb": "METAR LOWL 222030Z NIL",
         "lat": 48.23, "lon": 14.19, "elev": 298},
        {"icaoId": "LOWG"}
    ]"#;
    let (reports, malformed) = parse_api(api.as_bytes()).expect("list");
    assert_eq!(
        (reports.len(), malformed),
        (4, 1),
        "malformed record costs only itself"
    );
    let now = Utc::now();
    let taken: Vec<_> = reports
        .iter()
        .filter_map(|r| stations.observation(r, now))
        .map(|o| (o.station.as_str().to_owned(), o.observed_at))
        .collect();
    let at = t("2026-12-22T20:30:00Z");
    let expected = [("metar-LZIB".to_owned(), at), ("metar-LOWW".to_owned(), at)];
    assert_eq!(taken, expected, "Saint-Pierre is not in Europe");

    assert!(Stations::parse(b"[]").is_err());
}

#[test]
fn broken_archive_is_an_error() {
    let mut packed = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    packed.write_all(b"text").expect("packs");
    let packed = packed.finish().expect("packs");
    assert_eq!(gunzip(&packed).expect("unpacks"), b"text");
    assert!(gunzip(&packed[..packed.len() - 4]).is_err());
    assert!(gunzip(b"<html>").is_err());
}
