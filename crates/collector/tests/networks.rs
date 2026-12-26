//! National networks: parsing of saved responses (22 Dec 2026), without network.
#![allow(clippy::expect_used)]

use chrono::{DateTime, TimeDelta, Utc};
use ventus_collector::networks::{Readings, parse, profile};
use ventus_collector::{Span, rain::TenMinuteRain};
use ventus_core::{Metric, Metrics, Observation, Source, StationInfo};

/// `20:00` is 22 December, `23T20:00` is the 23rd.
fn utc(time: &str) -> DateTime<Utc> {
    let day = if time.contains('T') { "" } else { "22T" };
    format!("2026-12-{day}{time}:00Z").parse().expect("time")
}

/// Both days for which responses are saved.
fn both_days() -> Span {
    Span::new(utc("00:00"), utc("23T23:59")).expect("span")
}

/// All observations of the response.
fn day(mut readings: Readings) -> Vec<Observation> {
    readings.observations(&mut TenMinuteRain::default(), both_days(), utc("23T23:59"))
}

#[track_caller]
fn at<'a>(observations: &'a [Observation], station: &str, time: &str) -> &'a Metrics {
    let found = observations
        .iter()
        .find(|o| o.station.as_str() == station && o.observed_at == utc(time));
    &found.expect("no such observation").metrics
}

#[track_caller]
fn station<'a>(stations: impl IntoIterator<Item = &'a StationInfo>, id: &str) -> &'a StationInfo {
    let mut stations = stations.into_iter();
    stations.find(|s| s.id.as_str() == id).expect("no station")
}

#[test]
fn denmark() {
    let readings = parse::dmi(include_bytes!("fixtures/networks/dmi.json")).expect("parses");
    let observations = day(readings);
    let hour = at(&observations, "dmi-06190", "20:00");
    assert!(hour.temperature.is_some() && hour.dew_point.is_some());
    assert!(hour.wind_speed.is_some() && hour.wind_direction.is_some());
    assert!(hour.pressure_station < hour.pressure_msl);
    assert!(hour.visibility.is_some() && hour.relative_humidity.is_some());
    assert_eq!(hour.precipitation_1h, None, "no rain gauge");
    // A rain gauge: at 20:00 the hourly sum of the source, at 20:10 from six ten-minute values.
    for time in ["20:00", "20:10"] {
        let rain = at(&observations, "dmi-05408", time);
        assert_eq!(rain.temperature, None);
        assert!(rain.precipitation_1h.is_some(), "{time}");
    }
    let early = observations
        .iter()
        .find(|o| o.station.as_str() == "dmi-05408" && o.observed_at == utc("19:50"));
    assert_eq!(early, None, "five ten-minute values are not an hour");

    let list = include_bytes!("fixtures/networks/dmi_stations.json");
    let stations = parse::dmi_stations(list).expect("parses");
    assert_eq!(stations.len(), 2, "one record per station");
    let bornholm = station(&stations, "dmi-06190");
    assert_eq!(bornholm.aliases.wmo.as_deref(), Some("06190"));
    let airport = station(&stations, "dmi-05408");
    assert_eq!(airport.name, "H. C. Andersen Airport");
    assert_eq!((airport.lat, airport.lon), (55.4709, 10.3188));
    assert_eq!(airport.elevation, Some(14.0));
    assert_eq!(
        airport.aliases.wmo, None,
        "looks like a WMO number, but is not"
    );
}

#[test]
fn denmark_traces_are_zero_and_bad_records_cost_only_themselves() {
    let record = |parameter: &str, value: &str| {
        format!(
            r#"{{"geometry":{{"coordinates":[10,55]}},"properties":{{"parameterId":"{parameter}",
            "stationId":"06190","observed":"2026-12-22T20:00:00Z","value":{value}}}}}"#
        )
    };
    let body = format!(
        r#"{{"features":[{},{},{},{}]}}"#,
        record("precip_past1h", "-0.1"),
        record("temp_dry", "null"),
        record("humidity", "250"),
        record("wind_speed", "3.2"),
    );
    let readings = parse::dmi(body.as_bytes()).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (1, 1));
    let observations = day(readings);
    let expected = Metrics {
        precipitation_1h: Some(0.0),
        wind_speed: Some(3.2),
        ..Metrics::default()
    };
    assert_eq!(*at(&observations, "dmi-06190", "20:00"), expected);
}

#[test]
fn finland() {
    let xml = include_str!("fixtures/networks/fmi.xml");
    let mut readings = parse::fmi(xml).expect("parses");
    assert_eq!(readings.malformed, 0);
    let stations = readings.take_stations();
    let mariehamn = station(stations.values(), "fmi-100907");
    assert_eq!(mariehamn.name, "Maarianhamina lentoasema");
    assert_eq!((mariehamn.lat, mariehamn.lon), (60.12735, 19.90038));

    let observations = day(readings);
    let expected = Metrics {
        temperature: Some(1.0),
        wind_speed: Some(1.5),
        wind_direction: Some(249.0),
        relative_humidity: Some(97.0),
        dew_point: Some(0.6),
        pressure_msl: Some(1016.9),
        visibility: Some(25_076.0),
        ..Metrics::default()
    };
    assert_eq!(*at(&observations, "fmi-100907", "18:20"), expected);
    // For 19:20 the source gives no hourly precipitation: the sum of ten-minute values.
    let helsinki = observations
        .iter()
        .filter(|o| o.station.as_str() == "fmi-100971")
        .filter(|o| o.metrics.precipitation_1h.is_some())
        .count();
    assert!(helsinki >= 2, "hourly value and at least one sum");
}

#[test]
fn finland_without_data_is_empty_and_mismatch_is_an_error() {
    let empty = r#"<wfs:FeatureCollection xmlns:wfs="w" numberReturned="0"/>"#;
    assert!(day(parse::fmi(empty).expect("parses")).is_empty());
    assert!(parse::fmi("<ExceptionReport/>").is_err());
    assert!(parse::fmi("not xml").is_err());
    let xml = include_str!("fixtures/networks/fmi.xml");
    let cut = xml.replacen("1.0 1.5 249.0", "1.0 249.0", 1);
    assert_ne!(cut, xml);
    assert!(parse::fmi(&cut).is_err(), "values would shift");
}

#[test]
fn iceland() {
    let body = include_bytes!("fixtures/networks/imo.json");
    let readings = parse::imo(body).expect("parses");
    assert_eq!(readings.malformed, 0);
    let observations = day(readings);
    let keflavik = at(&observations, "imo-1350", "21:40");
    assert!(keflavik.temperature.is_some() && keflavik.wind_speed.is_some());
    assert!(keflavik.pressure_station < keflavik.pressure_msl);

    let list = include_bytes!("fixtures/networks/imo_stations.json");
    let stations = parse::imo_stations(list).expect("parses");
    let keflavik = station(&stations, "imo-1350");
    assert_eq!(keflavik.name, "Keflavíkurflugvöllur");
    let manual = stations.iter().find(|s| s.id.as_str() == "imo-1");
    assert_eq!(manual, None, "manual stations have no ten-minute data");
}

#[test]
fn switzerland() {
    let csv = include_str!("fixtures/networks/meteoswiss.csv");
    let mut readings = parse::meteoswiss(csv).expect("parses");
    let rain = include_str!("fixtures/networks/meteoswiss_rain.csv");
    readings.merge(parse::meteoswiss(rain).expect("parses"));
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));

    // The five previous ten-minute periods of two stations and a rain gauge.
    let mut store = TenMinuteRain::default();
    for minutes in 1..=5 {
        let stamp =
            |time: &str| (utc(time) - TimeDelta::minutes(10 * minutes)).format("%Y%m%d%H%M");
        let past = format!(
            "Station/Location;Date;rre150z0\nTAE;{};0.30\nAGATT;{};0.10\n",
            stamp("21:20"),
            stamp("21:30")
        );
        let mut past = parse::meteoswiss(&past).expect("parses");
        let span = Span::new(utc("00:00"), utc("23:59")).expect("span");
        past.observations(&mut store, span, utc("21:30"));
    }
    let span = Span::new(utc("21:00"), utc("23:00")).expect("span");
    let observations = readings.observations(&mut store, span, utc("21:35"));
    let expected = Metrics {
        temperature: Some(2.0),
        dew_point: Some(1.1),
        relative_humidity: Some(93.6),
        // 2.2 km/h.
        wind_speed: Some(0.611_111_1),
        wind_direction: Some(35.0),
        pressure_station: Some(952.4),
        pressure_msl: Some(1017.7),
        visibility: None,
        precipitation_1h: Some(1.5),
    };
    assert_eq!(*at(&observations, "meteoswiss-TAE", "21:20"), expected);
    let gauge = at(&observations, "meteoswiss-AGATT", "21:30");
    assert_eq!(gauge.precipitation_1h, Some(0.5));
    let high = at(&observations, "meteoswiss-ABO", "21:20");
    assert_eq!(high.pressure_msl, None, "not reduced to sea level up there");
    let silent = |o: &Observation| o.station.as_str() == "meteoswiss-MRP";
    assert!(!observations.iter().any(silent));

    let list = include_bytes!("fixtures/networks/meteoswiss_stations.csv");
    let stations = parse::meteoswiss_stations(list).expect("parses");
    assert_eq!(stations.len(), 3, "notes at the end are not stations");
    let tae = station(&stations, "meteoswiss-TAE");
    assert_eq!(tae.name, "Aadorf / Tänikon");
    assert_eq!(tae.aliases.wmo.as_deref(), Some("06679"));
    assert_eq!(tae.elevation, Some(539.0));
}

#[test]
fn hungary() {
    let zip = include_bytes!("fixtures/networks/hungaromet.csv.zip");
    let file = parse::HungaroMetFile::parse(zip).expect("unpacks");
    let mut readings = Readings::new(Source::HungaroMet);
    let span = Span::new(utc("21:20"), utc("22:00")).expect("span");
    file.add_to(&mut readings, span);
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let stations = readings.take_stations();
    let village = station(stations.values(), "hungaromet-99901");
    assert_eq!(village.name, "Példafalva Erőmű");
    assert_eq!((village.lat, village.lon), (46.5, 18.5));
    let observations = day(readings);
    let expected = Metrics {
        temperature: Some(5.5),
        ..Metrics::default()
    };
    // −999: no value.
    assert_eq!(*at(&observations, "hungaromet-99901", "21:20"), expected);
    let town = at(&observations, "hungaromet-99902", "21:20");
    assert_eq!(town.temperature, Some(4.5));
    assert_eq!(town.relative_humidity, Some(88.0));
    assert_eq!(town.pressure_station, Some(990.5));
    assert_eq!(town.visibility, Some(7_500.0));
    assert_eq!(town.wind_direction, Some(135.0));
    assert!(town.dew_point.is_some(), "computed");
    at(&observations, "hungaromet-99902", "21:30");

    assert!(parse::HungaroMetFile::parse(b"PK\x03\x04").is_err());
    assert!(
        parse::HungaroMetFile::parse(&zip[..100]).is_err(),
        "cut off"
    );
}

#[test]
fn hungarian_listing() {
    let html = r#"<a href="?C=N;O=D">Name</a>
        <a href="HABP_10M_SYNOP_LATEST.csv.zip">x</a>
        <a href="HABP_10M_SYNOP_20261222213803.csv.zip">x</a>
        <a href="HABP_10M_SYNOP_20261222212804.csv.zip">x</a>"#;
    let files = parse::hungaromet_listing(html);
    let names: Vec<_> = files.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "HABP_10M_SYNOP_20261222212804.csv.zip",
            "HABP_10M_SYNOP_20261222213803.csv.zip"
        ]
    );
    assert_eq!(files[1].1, utc("21:38") + TimeDelta::seconds(3));
}

/// Each value has its own time: the temperature lags behind.
#[test]
fn poland() {
    let body = include_bytes!("fixtures/networks/imgw.json");
    let mut readings = parse::imgw(body).expect("parses");
    assert_eq!(readings.malformed, 0);
    let stations = readings.take_stations();
    let wlodawa = station(stations.values(), "imgw-351230497");
    assert_eq!(wlodawa.name, "WŁODAWA");
    assert_eq!(wlodawa.elevation, Some(177.0));
    let observations = day(readings);
    let temperature = at(&observations, "imgw-351230497", "21:10");
    assert_eq!(temperature.temperature, Some(4.0));
    assert_eq!(temperature.wind_speed, None);
    let rest = at(&observations, "imgw-351230497", "21:20");
    assert_eq!(rest.temperature, None);
    assert_eq!(rest.relative_humidity, Some(99.8));
    assert_eq!(rest.wind_speed, Some(0.0));
    // The rain gauge has been silent for three days.
    let old = |o: &Observation| o.station.as_str() == "imgw-252210290";
    assert!(!observations.iter().any(old));
}

#[test]
fn slovenia() {
    let xml = include_str!("fixtures/networks/arso.xml");
    let mut readings = parse::arso(xml).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let stations = readings.take_stations();
    let babno = station(stations.values(), "arso-BABNO-POL_");
    assert_eq!(babno.name, "Babno Polje");
    assert_eq!((babno.lat, babno.lon), (45.6452, 14.5449));
    assert_eq!(babno.elevation, Some(756.0));
    let observations = day(readings);
    let expected = Metrics {
        temperature: Some(-0.8),
        dew_point: Some(-1.1),
        relative_humidity: Some(98.0),
        ..Metrics::default()
    };
    assert_eq!(*at(&observations, "arso-BABNO-POL_", "21:30"), expected);
    let bilje = observations
        .iter()
        .find(|o| o.metrics.pressure_msl.is_some());
    let bilje = &bilje.expect("a full station").metrics;
    assert!(bilje.wind_speed.is_some() && bilje.pressure_station.is_some());
    assert!(bilje.visibility.is_none_or(|v| v > 100.0), "kilometres");
}

#[test]
fn cyprus() {
    let xml = include_str!("fixtures/networks/cydom.xml");
    let mut readings = parse::cydom(xml, utc("21:36")).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let stations = readings.take_stations();
    let first = station(stations.values(), "cydom-EXAMPLE_A");
    assert_eq!((first.lat, first.lon), (35.0125, 33.5125));
    let observations = day(readings);
    // 23:30 local time.
    let first = at(&observations, "cydom-EXAMPLE_A", "21:30");
    assert_eq!(first.temperature, Some(12.5));
    assert_eq!(first.relative_humidity, Some(65.0));
    // 10 knots at 10 m and not 3 m/s at 2 m.
    let wind = first.wind_speed.expect("wind");
    assert!((wind - 5.144).abs() < 0.001, "{wind}");
    let full = observations
        .iter()
        .find(|o| o.metrics.pressure_msl.is_some());
    assert!(full.is_some());
}

#[test]
fn netherlands() {
    let body = include_bytes!("fixtures/networks/buienradar.json");
    let mut readings = parse::buienradar(body, utc("21:30")).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let stations = readings.take_stations();
    let village = station(stations.values(), "buienradar-6901");
    assert_eq!(village.name, "Voorbeeld");
    assert_eq!(village.aliases.wmo.as_deref(), Some("06901"));
    let observations = day(readings);
    // 22:20 local time.
    let village = at(&observations, "buienradar-6901", "21:20");
    assert_eq!(village.temperature, Some(7.5));
    assert_eq!(village.wind_speed, Some(4.5));
    assert_eq!(village.pressure_msl, Some(1008.5));
    assert_eq!(village.visibility, Some(9_000.0));
    assert_eq!(village.precipitation_1h, Some(0.3));
}

/// A measurement from the future is a wrong clock: not accepted.
#[test]
fn future_is_deferred() {
    let csv = "Station/Location;Date;tre200s0\nTAE;202612222120;1.0\nABO;202612222220;1.0\n";
    let mut readings = parse::meteoswiss(csv).expect("parses");
    let span = Span::new(utc("21:00"), utc("23:00")).expect("span");
    let observations = readings.observations(&mut TenMinuteRain::default(), span, utc("21:30"));
    assert_eq!((observations.len(), readings.deferred), (1, 1));
}

/// A source was added to `Source` but has no default settings: weatherd would not start.
#[test]
fn every_real_source_without_own_adapter_has_a_profile() {
    let own = [
        Source::MscSwob,
        Source::Shmu,
        Source::ESoh,
        Source::DwdSynop,
        Source::Metar,
        Source::Wis2,
        Source::Synthetic,
    ];
    for source in Source::ALL {
        assert_eq!(profile(source).is_none(), own.contains(&source), "{source}");
    }
}

/// The Estonian file requested at this time.
fn estonian(time: &str, edits: &[(&str, &str)]) -> String {
    let xml = include_str!("fixtures/networks/ilmateenistus.xml");
    let time = (utc(time) + TimeDelta::seconds(50)).timestamp().to_string();
    let xml = xml.replacen("1797975625", &time, 1);
    edits.iter().fold(xml, |xml, (from, to)| {
        assert!(xml.contains(from), "{from}");
        xml.replacen(from, to, 1)
    })
}

/// Measurement time of the station's temperature in the file; `None`: the response does not have
/// the station.
fn slot(clock: &mut parse::IlmateenistusClock, xml: &str, id: &str) -> Option<String> {
    let observations = day(clock.accept(xml).expect("parses"));
    let mut found = observations
        .iter()
        .filter(|o| o.station.as_str() == id && o.metrics.temperature.is_some());
    let at = found.next()?.observed_at;
    assert_eq!(found.next(), None);
    Some(at.format("%H:%M").to_string())
}

/// With wind, every 10 minutes.
const HARKU: &str = "ilmateenistus-tallinn-harku";
/// Without wind, once an hour.
const KURESSAARE: &str = "ilmateenistus-kuressaare-linn";

#[test]
fn estonia() {
    let mut clock = parse::IlmateenistusClock::default();
    let mut readings = clock.accept(&estonian("21:44", &[])).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let stations = readings.take_stations();
    assert_eq!(stations.len(), 3, "water stations are not ours");
    let harku = station(stations.values(), HARKU);
    assert_eq!(harku.name, "Tallinn-Harku");
    assert_eq!(harku.aliases.wmo.as_deref(), Some("26038"));
    assert_eq!(
        station(stations.values(), "ilmateenistus-tuulemae").name,
        "Tuulemäe"
    );
    let observations = day(readings);
    let harku = at(&observations, HARKU, "21:40");
    assert_eq!(harku.temperature, Some(4.5));
    assert_eq!(harku.wind_speed, Some(0.7));
    assert_eq!(harku.pressure_msl, Some(1018.0));
    assert_eq!(harku.visibility, Some(3_000.0));
    assert_eq!(harku.precipitation_1h, None, "belongs to the full hour");
    let hour = at(&observations, HARKU, "21:00");
    assert_eq!(hour.precipitation_1h, Some(0.1));

    assert!(clock.accept("<html/>").is_err());
    assert!(clock.accept("not xml").is_err());
}

/// At the beginning of an hour the file is updated in parts: each station has its own measurement
/// time.
#[test]
fn estonian_time_follows_the_change_of_each_station() {
    let mut clock = parse::IlmateenistusClock::default();
    let old = |time| estonian(time, &[]);
    // For the first time: while the file may still be being updated, the time is unknown.
    assert_eq!(slot(&mut clock, &old("21:52"), HARKU), None);
    let first = slot(&mut clock, &old("21:54"), HARKU);
    assert_eq!(first.as_deref(), Some("21:50"));
    for minute in 55..60 {
        let now = slot(&mut clock, &estonian(&format!("21:{minute}"), &[]), HARKU);
        assert_eq!(now.as_deref(), Some("21:50"));
    }
    // A new hour: the values are still the previous ones, and so is the time.
    for minute in 0..5 {
        let now = slot(&mut clock, &estonian(&format!("22:0{minute}"), &[]), HARKU);
        assert_eq!(now.as_deref(), Some("21:50"), "{minute}");
    }
    // One station has been updated, the other has not.
    let harku = [(">4.5<", ">4.6<")];
    let xml = estonian("22:05", &harku);
    assert_eq!(slot(&mut clock, &xml, HARKU).as_deref(), Some("22:00"));
    let xml = estonian("22:06", &harku);
    assert_eq!(slot(&mut clock, &xml, KURESSAARE).as_deref(), Some("21:00"));
    let both = [(">4.5<", ">4.6<"), (">4.3<", ">4.4<")];
    let xml = estonian("22:07", &both);
    assert_eq!(slot(&mut clock, &xml, KURESSAARE).as_deref(), Some("22:00"));
    for time in ["22:08", "22:09", "22:10", "22:11", "22:12", "22:13"] {
        let now = slot(&mut clock, &estonian(time, &both), HARKU);
        assert_eq!(now.as_deref(), Some("22:00"), "{time}");
    }
    // The same values after the update are a new measurement time, but for an hourly station the
    // previous one.
    let xml = estonian("22:14", &both);
    assert_eq!(slot(&mut clock, &xml, HARKU).as_deref(), Some("22:10"));
    let xml = estonian("22:15", &both);
    assert_eq!(slot(&mut clock, &xml, KURESSAARE).as_deref(), Some("22:00"));
}

#[test]
fn stuck_estonian_station_stops_looking_fresh() {
    let mut clock = parse::IlmateenistusClock::default();
    let mut last = None;
    for minute in 0..150 {
        let time = utc("20:14") + TimeDelta::minutes(minute);
        let xml = estonian(&time.format("%H:%M").to_string(), &[]);
        last = slot(&mut clock, &xml, HARKU);
    }
    assert_eq!(last.as_deref(), Some("21:10"), "an hour without a change");
}

/// After a break it is unknown when the values changed: we wait until the update ends.
#[test]
fn estonian_change_after_a_gap_waits_for_the_update_to_finish() {
    let mut clock = parse::IlmateenistusClock::default();
    let first = slot(&mut clock, &estonian("21:44", &[]), HARKU);
    assert_eq!(first.as_deref(), Some("21:40"));
    let changed = [(">4.5<", ">4.6<")];
    let xml = estonian("22:01", &changed);
    assert_eq!(slot(&mut clock, &xml, HARKU), None);
    let xml = estonian("22:09", &changed);
    assert_eq!(slot(&mut clock, &xml, HARKU).as_deref(), Some("22:00"));
}

#[test]
fn estonian_local_codes_are_not_wmo_numbers() {
    let mut clock = parse::IlmateenistusClock::default();
    let xml = estonian("21:44", &[(">26038<", ">41080<")]);
    let stations = clock.accept(&xml).expect("parses").take_stations();
    assert_eq!(station(stations.values(), HARKU).aliases.wmo, None);
}

/// At the beginning of an hour the file still has the precipitation of the hour before last.
#[test]
fn estonian_rain_waits_until_it_is_updated() {
    for (time, rain) in [("22:14", false), ("22:24", true)] {
        let mut clock = parse::IlmateenistusClock::default();
        let observations = day(clock.accept(&estonian(time, &[])).expect("parses"));
        let found = observations
            .iter()
            .find(|o| o.metrics.precipitation_1h.is_some());
        assert_eq!(found.map(|o| o.observed_at), rain.then(|| utc("22:00")));
    }
}

/// Two Finnish stations at one point: the values cannot be told apart, so neither is taken.
#[test]
fn finnish_stations_in_one_place_are_skipped() {
    let xml = include_str!("fixtures/networks/fmi.xml");
    let point = xml
        .split("<gml:pointMember>")
        .nth(1)
        .and_then(|rest| rest.split("</gml:pointMember>").next())
        .expect("a point");
    let twin = point.replace("100907", "999999");
    let both = format!("<gml:pointMember>{point}</gml:pointMember>");
    let xml = xml.replacen(
        &both,
        &format!("{both}<gml:pointMember>{twin}</gml:pointMember>"),
        1,
    );
    let readings = parse::fmi(&xml).expect("parses");
    assert!(readings.malformed > 0);
    let observations = day(readings);
    assert!(!observations.is_empty());
    assert!(
        observations
            .iter()
            .all(|o| o.station.as_str() == "fmi-100971")
    );
}

#[test]
fn italy() {
    let json = include_bytes!("fixtures/networks/meteohub.json");
    let mut readings = parse::meteohub(json).expect("parses");
    assert_eq!(readings.malformed, 0);
    // 163,820 Pa instead of a missing value: 5 times at one station and 7 at another.
    assert_eq!(readings.dropped_values, 12);
    let stations = readings.take_stations();
    assert_eq!(stations.len(), 6, "a river gauge is not a weather station");
    let salorno = "meteohub-dpcn-bolzanoboze-4623639-1118528";
    let found = station(stations.values(), salorno);
    assert_eq!(found.name, "Salorno");
    assert_eq!((found.lat, found.lon), (46.23639, 11.18528));

    let observations = day(readings);
    let noon = at(&observations, salorno, "12:00");
    assert_eq!(noon.temperature.map(|t| (t * 100.0).round()), Some(670.0));
    assert_eq!(noon.relative_humidity, Some(85.0));
    assert_eq!(
        (noon.wind_speed, noon.wind_direction),
        (Some(4.4), Some(95.0))
    );
    assert!(noon.dew_point < noon.temperature);
    assert_eq!(noon.pressure_station, None);
    assert_eq!(noon.precipitation_1h, None, "no hour before the answer");
}

#[test]
fn italian_rain_is_summed_from_periods_of_any_length() {
    let json = include_bytes!("fixtures/networks/meteohub.json");
    let observations = day(parse::meteohub(json).expect("parses"));
    for (id, mm) in [
        ("meteohub-dpcn-campania-4091778-1472917", 2.9), // one-minute
        ("meteohub-dpcn-liguria-4440645-862464", 1.6),   // five-minute
        ("meteohub-open-trentino-4613343-1088141", 2.0), // over 15 minutes
        ("meteohub-mnw-4591348-1335177", 1.6),           // hourly
    ] {
        let rain = at(&observations, id, "13:00").precipitation_1h;
        assert_eq!(rain, Some(mm), "{id}");
    }
    // Only a rain gauge with one-minute sums: a row every 10 minutes and not every minute.
    let gauge = "meteohub-dpcn-campania-4091778-1472917";
    let rows = observations.iter().filter(|o| o.station.as_str() == gauge);
    assert_eq!(rows.count(), 1);
}

/// Precipitation of the station for each minute of the hour before 13:00 (0.1 mm each), except
/// `missing`.
fn italian_minutes(missing: &[i64]) -> Option<f32> {
    let values: Vec<_> = (0..60)
        .filter(|minute| !missing.contains(minute))
        .map(|minute| {
            let time = utc("13:00") - TimeDelta::minutes(minute);
            format!(
                r#"{{"val":0.1,"ref":"{}"}}"#,
                time.format("%Y-%m-%dT%H:%M:%S")
            )
        })
        .collect();
    let body = format!(
        r#"{{"data":[{{"stat":{{"lat":44.5,"lon":11.0,"net":"boa","details":[]}},"prod":[
        {{"var":"B12101","lev":"103,2000,0,0","trange":"254,0,0",
          "val":[{{"val":280.15,"ref":"2026-12-22T13:00:00"}}]}},
        {{"var":"B13011","lev":"1,0,0,0","trange":"1,0,60","val":[{}]}}]}},
        {{"stat":{{"lat":"?"}},"prod":[]}}]}}"#,
        values.join(",")
    );
    let readings = parse::meteohub(body.as_bytes()).expect("parses");
    assert_eq!(readings.malformed, 1, "a bad record costs only itself");
    at(&day(readings), "meteohub-boa-4450000-1100000", "13:00").precipitation_1h
}

#[test]
fn italian_hour_needs_its_last_minute_and_most_of_the_others() {
    assert_eq!(italian_minutes(&[]), Some(6.0));
    assert_eq!(italian_minutes(&[5, 6, 20, 30, 40, 59]), Some(5.4));
    assert_eq!(italian_minutes(&[5, 6, 20, 30, 40, 50, 59]), None);
    assert_eq!(
        italian_minutes(&[0]),
        None,
        "the hour has not arrived in full"
    );
}

/// A parameter in the Italian response: code, height, period, values (time and JSON).
type ItalianProduct<'a> = (&'a str, &'a str, &'a str, &'a [(&'a str, &'a str)]);

/// An Italian station with such parameters.
fn italian(products: &[ItalianProduct<'_>]) -> Readings {
    let products: Vec<_> = products
        .iter()
        .map(|(var, level, period, values)| {
            let values: Vec<_> = values
                .iter()
                .map(|(time, value)| format!(r#"{{"val":{value},"ref":"2026-12-22T{time}:00"}}"#))
                .collect();
            let values = values.join(",");
            format!(r#"{{"var":"{var}","lev":"{level}","trange":"{period}","val":[{values}]}}"#)
        })
        .collect();
    let body = format!(
        r#"{{"data":[{{"stat":{{"lat":44.5,"lon":11.0,"net":"boa"}},"prod":[{{"lev":null}},{}]}}]}}"#,
        products.join(",")
    );
    parse::meteohub(body.as_bytes()).expect("parses")
}

const ITALIAN: &str = "meteohub-boa-4450000-1100000";
const AIR: &str = "103,2000,0,0";
const NOW: &str = "254,0,0";
const TENS: [(&str, &str); 7] = [
    ("12:10", "0.5"),
    ("12:20", "0.5"),
    ("12:30", "-0.1"), // a trace
    ("12:40", "0.5"),
    ("12:50", "0.5"),
    ("13:00", "0.5"),
    ("13:10", "0.5"),
];

#[test]
fn italian_rain_does_not_hide_the_temperature() {
    let temperature = [("12:30", "280.15"), ("13:00", "281.15")];
    let rain = ("B13011", "1,0,0,0", "1,0,600", &TENS[..]);
    let observations = day(italian(&[("B12101", AIR, NOW, &temperature), rain]));
    let times: Vec<_> = observations.iter().map(|o| o.observed_at).collect();
    assert_eq!(times, [utc("12:30"), utc("13:00")], "no rain-only rows");
    let hour = at(&observations, ITALIAN, "13:00");
    assert_eq!(hour.precipitation_1h, Some(2.5));

    // No temperature time matches the end of an hour: the precipitation is not lost.
    let observations = day(italian(&[
        ("B12101", AIR, NOW, &[("12:55", "280.15")]),
        rain,
    ]));
    let hour = at(&observations, ITALIAN, "13:00");
    assert_eq!(hour.precipitation_1h, Some(2.5));
}

#[test]
fn italian_bad_values_cost_only_themselves() {
    let temperature = [
        ("12:00", "\"-\""),
        ("12:10", "280.15"),
        ("12:20", "null"),
        ("12:30", "0.0"),
    ];
    let humidity = [("12:10", "0"), ("12:20", "80")];
    let readings = italian(&[
        ("B12101", AIR, NOW, &temperature),
        ("B13003", AIR, NOW, &humidity),
    ]);
    // An invalid parameter and an invalid value; 0 K and 0 % are placeholders.
    assert_eq!((readings.malformed, readings.dropped_values), (2, 2));
    let observations = day(readings);
    assert_eq!(observations.len(), 2);
    let first = at(&observations, ITALIAN, "12:10");
    assert!(first.temperature.is_some() && first.relative_humidity.is_none());
    assert_eq!(
        at(&observations, ITALIAN, "12:20").relative_humidity,
        Some(80.0)
    );
}

// --- Hourly networks

#[test]
fn sweden() {
    let answers: [(&[u8], _, _); 2] = [
        (
            include_bytes!("fixtures/networks/smhi_temperature.json"),
            Metric::Temperature,
            "°C",
        ),
        (
            include_bytes!("fixtures/networks/smhi_rain.json"),
            Metric::Precipitation1h,
            "mm",
        ),
    ];
    let mut readings = Readings::new(Source::Smhi);
    for (body, metric, unit) in answers {
        readings.merge(parse::smhi(body, metric, unit).expect("parses"));
    }
    let stations = readings.take_stations();
    let place = station(stations.values(), "smhi-157870");
    assert_eq!(place.name, "Buresjön A");
    assert_eq!((place.lat, place.lon), (65.558, 17.8554));
    assert_eq!(place.elevation, Some(394.05));
    assert_eq!(readings.malformed, 0);

    let observations = day(readings);
    assert_eq!(observations.len(), 1, "the other station sent nothing");
    let hour = at(&observations, "smhi-157870", "23T15:00");
    assert_eq!(hour.temperature, Some(-2.4));
    assert_eq!(hour.precipitation_1h, Some(0.2));
}

#[test]
fn romania() {
    let body = include_bytes!("fixtures/networks/meteoromania.json");
    let mut readings = parse::meteoromania(body, utc("23T16:01")).expect("parses");
    let stations = readings.take_stations();
    let peak = station(stations.values(), "meteoromania-varful-omu");
    // Location of the station in the WMO registry (15280): 45.4458 and 25.4567.
    assert!((peak.lat - 45.4458).abs() < 0.01, "{}", peak.lat);
    assert!((peak.lon - 25.4567).abs() < 0.01, "{}", peak.lon);
    station(stations.values(), "meteoromania-calimani-retitis");

    // 17:00 local winter time.
    let observations = day(readings);
    let hour = at(&observations, "meteoromania-varful-omu", "23T15:00");
    assert_eq!(hour.temperature, Some(-4.5));
    assert_eq!(hour.relative_humidity, Some(96.0));
    assert_eq!(hour.wind_speed, Some(4.3));
    assert_eq!(hour.wind_direction, Some(202.5));
    assert_eq!(hour.pressure_station, Some(749.8));
    assert_eq!(hour.pressure_msl, None);
    let west = at(&observations, "meteoromania-calimani-retitis", "23T15:00");
    assert_eq!(west.wind_direction, Some(247.5), "VSV");
    let calm = at(&observations, "meteoromania-constanta-dig", "23T15:00");
    assert_eq!((calm.wind_speed, calm.wind_direction), (Some(0.0), None));
}

#[test]
fn romanian_gaps_cost_only_themselves() {
    let feature = |name: &str, time: &str, temperature: &str| {
        format!(
            r#"{{"geometry":{{"coordinates":["2810390.9","5958069.0"]}},"properties":{{
            "nume":"{name}","actualizat":"{time}","tempe":{temperature},"umezeala":"indisponibil",
            "vant":"indisponibil","presiunetext":"999.8 mb, variabila"}}}}"#
        )
    };
    let time = "23-12-2026&nbsp;ora&nbsp;17:00";
    let body = format!(
        r#"{{"features":[{},{},{}]}}"#,
        feature("A", time, r#""indisponibil""#),
        feature("B", "indisponibil", r#""1.0""#),
        feature("C", time, "1.5"),
    );
    let readings = parse::meteoromania(body.as_bytes(), utc("23T16:01")).expect("parses");
    assert_eq!(readings.malformed, 1, "no time");
    let observations = day(readings);
    assert_eq!(observations.len(), 2);
    let gap = at(&observations, "meteoromania-a", "23T15:00");
    assert_eq!((gap.temperature, gap.wind_speed), (None, None));
    assert_eq!(gap.pressure_station, Some(999.8));
    let number = at(&observations, "meteoromania-c", "23T15:00");
    assert_eq!(number.temperature, Some(1.5));
}

#[test]
fn croatia() {
    let xml = include_str!("fixtures/networks/dhmz.xml");
    let mut readings = parse::dhmz(xml, utc("23T16:01")).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 1));
    let stations = readings.take_stations();
    let place = station(stations.values(), "dhmz-gospic");
    assert_eq!(place.name, "Gospić");
    assert_eq!((place.lat, place.lon), (44.551, 15.373));

    // The measurement time 16 is local.
    let observations = day(readings);
    let hour = at(&observations, "dhmz-gospic", "23T15:00");
    assert_eq!(hour.temperature, Some(5.9));
    assert_eq!(hour.relative_humidity, Some(96.0));
    assert_eq!(hour.pressure_msl, Some(1022.8));
    assert_eq!(hour.wind_speed, Some(3.1));
    assert_eq!(hour.wind_direction, Some(0.0));
    let mountain = at(&observations, "dhmz-zavizan", "23T15:00");
    assert_eq!(mountain.pressure_msl, None);
    assert_eq!(mountain.pressure_station, Some(830.0));
    let stub = at(&observations, "dhmz-bosiljevo", "23T15:00");
    assert_eq!((stub.relative_humidity, stub.dew_point), (None, None));
    assert_eq!(stub.temperature, Some(5.4));
    let gaps = at(&observations, "dhmz-otocac", "23T15:00");
    assert_eq!((gaps.wind_speed, gaps.pressure_msl), (None, None));
    let no_direction = at(&observations, "dhmz-dubrovnik", "23T15:00");
    assert_eq!(no_direction.wind_speed, Some(1.6));
    assert_eq!(no_direction.wind_direction, None);
}

#[test]
fn croatian_summer_time() {
    // A copy of the file from a web archive: measurement time 19, Last-Modified 17:09 UTC.
    let xml = "<Hrvatska><DatumTermin><Datum>05.08.2025</Datum><Termin>19</Termin></DatumTermin>\
        <Grad><GradIme>Knin</GradIme><Lat>44.0</Lat><Lon>16.2</Lon>\
        <Podatci><Temp>30.1</Temp></Podatci></Grad></Hrvatska>";
    let now = "2025-08-05T17:18:00Z".parse().expect("time");
    let mut readings = parse::dhmz(xml, now).expect("parses");
    let span = Span::new(now - TimeDelta::hours(2), now).expect("span");
    let observations = readings.observations(&mut TenMinuteRain::default(), span, now);
    let expected: DateTime<Utc> = "2025-08-05T17:00:00Z".parse().expect("time");
    assert_eq!(observations[0].observed_at, expected);

    let undated = xml.replace("<Termin>19</Termin>", "");
    assert!(parse::dhmz(&undated, now).is_err());
}

#[test]
fn portugal() {
    let body = include_bytes!("fixtures/networks/ipma.json");
    let readings = parse::ipma(body, both_days()).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let observations = day(readings);
    let hour = at(&observations, "ipma-9900001", "23T15:00");
    assert_eq!(hour.temperature, Some(15.5));
    assert_eq!(hour.relative_humidity, Some(72.0));
    assert_eq!(hour.pressure_msl, Some(1015.5));
    assert_eq!(hour.wind_speed, Some(5.0), "m/s, not km/h");
    assert_eq!(hour.wind_direction, Some(180.0));
    assert_eq!(hour.precipitation_1h, Some(0.4));
    let gap = at(&observations, "ipma-99000004", "23T14:00");
    assert_eq!(gap.pressure_msl, None);
    // At 15:00 this station sent nothing.
    assert_eq!(observations.len(), 7);

    let last = Span::new(utc("23T14:30"), utc("23T16:00")).expect("span");
    let readings = parse::ipma(body, last).expect("parses");
    assert_eq!(day(readings).len(), 3, "only the hours asked for");

    let list = include_bytes!("fixtures/networks/ipma_stations.json");
    let stations = parse::ipma_stations(list).expect("parses");
    assert_eq!(stations.len(), 3);
    let place = station(&stations, "ipma-9900003");
    assert_eq!(place.name, "Praia de São Exemplo");
    assert_eq!((place.lat, place.lon), (38.25, -8.125));
}

#[test]
fn portuguese_wind_directions() {
    for (class, expected) in [
        (0, None),
        (1, Some(0.0)),
        (2, Some(45.0)),
        (8, Some(315.0)),
        (9, Some(0.0)),
        (10, None),
    ] {
        let body = format!(
            r#"{{"2026-12-23T15:00":{{"1":{{"temperatura":9.0,"idDireccVento":{class}}}}}}}"#
        );
        let readings = parse::ipma(body.as_bytes(), both_days()).expect("parses");
        let observations = day(readings);
        let hour = at(&observations, "ipma-1", "23T15:00");
        assert_eq!(hour.wind_direction, expected, "{class}");
    }
}

#[test]
fn latvia() {
    let body = include_bytes!("fixtures/networks/lvgmc.json");
    let readings = parse::lvgmc(body).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let observations = day(readings);
    let hour = at(&observations, "lvgmc-RIGASLU", "23T14:00");
    assert_eq!(hour.temperature, Some(4.6));
    assert_eq!(hour.relative_humidity, Some(97.0));
    assert_eq!(hour.wind_speed, Some(1.5));
    assert_eq!(hour.wind_direction, Some(235.0));
    assert_eq!(hour.pressure_station, Some(1012.8));
    assert_eq!(hour.pressure_msl, Some(1013.2));
    assert_eq!(hour.precipitation_1h, Some(0.1));
    assert_eq!(hour.visibility, Some(5920.0));
    let gauge = at(&observations, "lvgmc-SIGULDA", "23T15:00");
    assert_eq!(
        (gauge.temperature, gauge.precipitation_1h),
        (None, Some(0.3))
    );

    let list = include_bytes!("fixtures/networks/lvgmc_stations.json");
    let stations = parse::lvgmc_stations(list).expect("parses");
    let ventspils = station(&stations, "lvgmc-RIVE99PA");
    assert_eq!(ventspils.name, "Ventspils");
    assert_eq!((ventspils.lat, ventspils.lon), (57.3956, 21.5372));
    assert_eq!(ventspils.elevation, Some(2.33));
    assert_eq!(ventspils.aliases.wmo.as_deref(), Some("26314"));
    assert_eq!(station(&stations, "lvgmc-SIGULDA").aliases.wmo, None);
}

#[test]
fn latvian_answer_that_was_cut_is_an_error() {
    let answer = |total: usize| {
        let body = format!(
            r#"{{"result":{{"total":{total},"records":[["A","TDRY","2026-12-23T15:00:00",1.5],
            ["A","WNDD10","2026-12-23T15:00:00",999],["A","RLH","2026-12-23T15:00:00",null]]}}}}"#
        );
        parse::lvgmc(body.as_bytes())
    };
    assert!(answer(4).is_err());
    let readings = answer(3).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let observations = day(readings);
    let hour = at(&observations, "lvgmc-A", "23T15:00");
    assert_eq!((hour.temperature, hour.wind_direction), (Some(1.5), None));
}

#[test]
fn lithuania() {
    let body = include_bytes!("fixtures/networks/lhmt_vilniaus.json");
    let observations = day(parse::lhmt(body).expect("parses"));
    let hour = at(&observations, "lhmt-vilniaus-ams", "23T15:00");
    assert_eq!(hour.temperature, Some(3.3));
    assert_eq!(hour.relative_humidity, Some(99.0));
    assert_eq!(hour.wind_speed, Some(1.8));
    assert_eq!(hour.wind_direction, Some(274.0));
    assert_eq!(hour.pressure_msl, Some(1014.8));
    assert_eq!(hour.precipitation_1h, Some(0.8));
    let body = include_bytes!("fixtures/networks/lhmt_akmenes.json");
    let observations = day(parse::lhmt(body).expect("parses"));
    let hour = at(&observations, "lhmt-akmenes-ams", "23T15:00");
    assert_eq!((hour.temperature, hour.wind_speed), (Some(4.7), None));

    let list = include_bytes!("fixtures/networks/lhmt_stations.json");
    let stations = parse::lhmt_stations(list).expect("parses");
    let vilnius = station(&stations, "lhmt-vilniaus-ams");
    assert_eq!(vilnius.name, "Vilniaus AMS");
    assert_eq!((vilnius.lat, vilnius.lon), (54.625992, 25.107064));
}

/// An invalid field is a missing value and not the loss of the hour.
#[test]
fn bad_fields_of_hourly_networks_cost_only_themselves() {
    let body = r#"{"2026-12-23T15:00":{"1":{"temperatura":9.0,"humidade":"x","idDireccVento":-99},
        "2":{"temperatura":8.0,"idDireccVento":3.0}}}"#;
    let observations = day(parse::ipma(body.as_bytes(), both_days()).expect("parses"));
    let hour = at(&observations, "ipma-1", "23T15:00");
    assert_eq!((hour.temperature, hour.wind_direction), (Some(9.0), None));
    let hour = at(&observations, "ipma-2", "23T15:00");
    assert_eq!(hour.wind_direction, Some(90.0));

    let body = r#"{"station":{"code":"a","name":"A","coordinates":{"latitude":55,"longitude":24}},
        "observations":[{"observationTimeUtc":"2026-12-23 15:00:00","airTemperature":1.5,
        "windSpeed":"calm"}]}"#;
    let observations = day(parse::lhmt(body.as_bytes()).expect("parses"));
    let hour = at(&observations, "lhmt-a", "23T15:00");
    assert_eq!((hour.temperature, hour.wind_speed), (Some(1.5), None));
}

/// Midnight: 24 h of the 22nd and 0 h of the 23rd are the same.
#[test]
fn croatian_midnight() {
    for (date, hour) in [("22.12.2026", "24"), ("23.12.2026", "0")] {
        let xml = format!(
            "<Hrvatska><DatumTermin><Datum>{date}</Datum><Termin>{hour}</Termin></DatumTermin>\
            <Grad><GradIme>Knin</GradIme><Lat>44.0</Lat><Lon>16.2</Lon>\
            <Podatci><Temp>1.1</Temp></Podatci></Grad></Hrvatska>"
        );
        let observations = day(parse::dhmz(&xml, utc("22T23:15")).expect("parses"));
        assert_eq!(
            at(&observations, "dhmz-knin", "23:00").temperature,
            Some(1.1)
        );
    }
}

#[test]
fn belgium() {
    let body = include_bytes!("fixtures/networks/rmi.json");
    let mut readings = parse::rmi(body).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    assert!(
        readings.take_stations().is_empty(),
        "coordinates are in the list"
    );
    let observations = day(readings);
    let hour = at(&observations, "rmi-6414", "23T11:00");
    assert_eq!(hour.temperature, Some(7.9));
    assert_eq!(hour.wind_speed, Some(5.38));
    assert_eq!(hour.pressure_station, Some(1_017.25));
    assert_eq!(hour.pressure_msl, None);
    assert!(hour.dew_point < hour.temperature && hour.dew_point.is_some());
    // Six ten-minute periods: 10:10–11:00.
    assert!(hour.precipitation_1h.is_some());
    let early = at(&observations, "rmi-6414", "23T10:40");
    assert_eq!(early.precipitation_1h, None);

    let list = include_bytes!("fixtures/networks/rmi_stations.json");
    let stations = parse::rmi_stations(list).expect("parses");
    let beitem = station(&stations, "rmi-6414");
    assert_eq!(beitem.name, "BEITEM");
    assert_eq!((beitem.lat, beitem.lon), (50.904, 3.122));
    assert_eq!(beitem.aliases.wmo.as_deref(), Some("06414"));
    let coast = station(&stations, "rmi-10101002");
    assert_eq!(coast.aliases.wmo, None);
}

/// The server did not return everything that matched the request: no one would look for what is
/// missing.
#[test]
fn truncated_belgian_answer_is_an_error() {
    let body = r#"{"features":[],"numberMatched":3}"#;
    assert!(parse::rmi(body.as_bytes()).is_err());
    let body = r#"{"features":[],"numberMatched":0}"#;
    assert!(day(parse::rmi(body.as_bytes()).expect("parses")).is_empty());
}

#[test]
fn belgian_wind_direction_without_speed_is_from_another_height() {
    let body = r#"{"features":[{"geometry":null,"properties":{"code":6447,
        "timestamp":"2026-12-22T20:00:00Z","wind_speed_10m":null,"wind_speed_avg_30m":6.0,
        "wind_direction":200.0,"pressure":1010.0}}]}"#;
    let observations = day(parse::rmi(body.as_bytes()).expect("parses"));
    let metrics = at(&observations, "rmi-6447", "20:00");
    assert_eq!((metrics.wind_speed, metrics.wind_direction), (None, None));
    assert_eq!(metrics.pressure_station, Some(1_010.0));
}

fn czech(body: &[u8]) -> Readings {
    let mut readings = Readings::new(Source::Chmi);
    let file = parse::ChmiFile::parse(body).expect("parses");
    file.add_to(&mut readings, both_days());
    readings
}

#[test]
fn czechia() {
    let readings = czech(include_bytes!("fixtures/networks/chmi.json"));
    // A suspicious temperature at 20:30 (quality code 1).
    assert_eq!((readings.malformed, readings.dropped_values), (0, 1));
    let observations = day(readings);
    let suspicious = at(&observations, "chmi-0-20000-0-11999", "23T20:30");
    assert_eq!((suspicious.temperature, suspicious.dew_point), (None, None));
    // The mean over 10 minutes and not the momentary value (2.4 m/s).
    assert_eq!(suspicious.wind_speed, Some(2.3));
    let next = at(&observations, "chmi-0-20000-0-11999", "23T20:40");
    assert_eq!(next.temperature, Some(4.5));
    assert_eq!(next.pressure_station, Some(980.6));
    assert_eq!(next.wind_direction, Some(141.0));
    // 19:50 has 0.3 mm and 20:00 has 0.2; the first full hour is 19:50–20:40.
    assert_eq!(next.precipitation_1h, Some(0.5));
    assert_eq!(suspicious.precipitation_1h, None);
    let last = at(&observations, "chmi-0-20000-0-11999", "23T21:00");
    assert_eq!(last.precipitation_1h, Some(0.0));

    let list = include_bytes!("fixtures/networks/chmi_stations.json");
    let stations = parse::chmi_stations(list).expect("parses");
    assert_eq!(stations.len(), 2, "Iceland is not Czech");
    let town = station(&stations, "chmi-0-20000-0-11999");
    assert_eq!(town.name, "Vzorov, Příkladná");
    assert_eq!((town.lat, town.lon), (49.5, 16.5));
    assert_eq!(town.aliases.wmo.as_deref(), Some("11999"));
}

#[test]
fn unexpected_czech_columns_are_an_error() {
    let body = r#"{"data":{"data":{"header":"STATION,ELEMENT,DT,VAL","values":[]}}}"#;
    assert!(parse::ChmiFile::parse(body.as_bytes()).is_err());
    assert!(parse::chmi_stations(body.as_bytes()).is_err());
}

#[test]
fn czech_listing() {
    let html = r#"<a href="../">../</a>
<a href="10m-0-203-0-42108066001-20261222.json">10m-0-203-0-42108066001-20261222.json</a>   23-Dec-2026 00:02     8873
<a href="1h-0-203-0-42108066001-20261222.json">1h-0-203-0-42108066001-20261222.json</a>    23-Dec-2026 00:15     1778
<a href="10m-/etc/x-20261222.json">x</a>    23-Dec-2026 00:15     1778"#;
    let files = parse::chmi_listing(html);
    let [file] = &files[..] else {
        panic!("one file expected: {files:?}");
    };
    assert_eq!(file.href, "10m-0-203-0-42108066001-20261222.json");
    assert_eq!(file.day.to_string(), "2026-12-22");
    assert_eq!(file.published_at, utc("23T00:02"));
}

#[test]
fn austria() {
    let body = include_bytes!("fixtures/networks/geosphere.json");
    let readings = parse::geosphere(body).expect("parses");
    assert_eq!((readings.malformed, readings.dropped_values), (0, 0));
    let observations = day(readings);
    let vienna = at(&observations, "geosphere-11035", "23T20:00");
    assert_eq!(vienna.temperature, Some(6.1));
    assert_eq!(vienna.dew_point, Some(4.0));
    assert_eq!(vienna.relative_humidity, Some(86.0));
    assert_eq!(vienna.wind_speed, Some(4.8));
    assert_eq!(vienna.wind_direction, Some(280.0));
    assert_eq!(vienna.pressure_station, Some(997.7));
    assert_eq!(vienna.pressure_msl, Some(1_023.3));
    // 19:40 and 19:50 have 0.1 mm each.
    assert_eq!(vienna.precipitation_1h, Some(0.2));
    let early = at(&observations, "geosphere-11035", "23T18:40");
    assert_eq!(early.precipitation_1h, None);
    // At 3109 m the "reduced" pressure is not at sea level (705 hPa).
    let peak = at(&observations, "geosphere-11343", "23T20:00");
    assert_eq!(peak.pressure_station, Some(694.1));
    assert_eq!((peak.pressure_msl, peak.precipitation_1h), (None, None));

    let list = include_bytes!("fixtures/networks/geosphere_stations.json");
    let stations = parse::geosphere_stations(list).expect("parses");
    assert_eq!(stations.len(), 3, "the closed one is skipped");
    let vienna = station(&stations, "geosphere-11035");
    assert_eq!(vienna.name, "WIEN/HOHE WARTE");
    assert_eq!(vienna.elevation, Some(198.0));
    assert_eq!(vienna.aliases.wmo.as_deref(), Some("11035"));
    let own = station(&stations, "geosphere-8989114");
    assert_eq!(own.aliases.wmo, None);
}

/// From 900 m the pressure is reduced to 850 hPa: such values look like possible ones at sea level.
#[test]
fn austrian_mountain_pressure_is_not_at_sea_level() {
    let answer = |reduced: f64| {
        format!(
            r#"{{"timestamps":["2026-12-23T20:00+00:00"],"features":[{{"properties":{{
            "station":"11110","parameters":{{"PRED":{{"data":[{reduced}]}},
            "P":{{"data":[800.0]}}}}}}}}]}}"#
        )
    };
    let msl = |reduced| {
        let readings = parse::geosphere(answer(reduced).as_bytes()).expect("parses");
        at(&day(readings), "geosphere-11110", "23T20:00").pressure_msl
    };
    assert_eq!(msl(865.0), None);
    assert_eq!(msl(985.0), Some(985.0));
}

/// The number of values does not match the number of times: which ones they belong to is unknown.
#[test]
fn austrian_series_of_wrong_length_is_malformed() {
    let body = r#"{"timestamps":["2026-12-23T19:50+00:00","2026-12-23T20:00+00:00"],
        "features":[{"properties":{"station":"11035","parameters":{"TL":{"data":[1.0]}}}}]}"#;
    let readings = parse::geosphere(body.as_bytes()).expect("parses");
    assert_eq!(readings.malformed, 1);
    assert!(day(readings).is_empty());
    let body = r#"{"timestamps":["yesterday"],"features":[]}"#;
    assert!(parse::geosphere(body.as_bytes()).is_err());
}
