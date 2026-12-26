//! WIS 2.0: parsing of saved messages and the subscription against a fake broker (raw TCP).

// Test code: `clippy.toml` allows expect only inside `#[test]`, not in helper functions.
#![allow(clippy::expect_used)]

use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use chrono::{DateTime, Datelike, TimeDelta, Timelike, Utc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use ventus_collector::bufr::Tables;
use ventus_collector::dwd_synop::{Report, Stations};
use ventus_collector::wis2::{Stats, Wis2, Wis2Config, parse_message};
use ventus_collector::{Provider, ProviderError};
use ventus_core::Source;

const AUSTRIA: &str = include_str!("fixtures/wis2/at-geosphere.json");
const SERBIA: &str = include_str!("fixtures/wis2/rs-rhmz.json");

fn parse(payload: &str) -> (Vec<Report>, Stations, Stats) {
    let tables = Tables::embedded().expect("tables");
    let mut stations = Stations::embedded(Source::Wis2).expect("stations");
    let mut stats = Stats::default();
    let reports = parse_message(payload.as_bytes(), &tables, &mut stations, &mut stats);
    (reports, stations, stats)
}

#[test]
fn reports_come_inside_the_messages() {
    for (payload, id) in [(AUSTRIA, "wis2-11274"), (SERBIA, "wis2-13274")] {
        let (reports, stations, stats) = parse(payload);
        let expected = Stats {
            messages: 1,
            ..Stats::default()
        };
        assert_eq!(stats, expected, "{id}");
        let [report] = &reports[..] else {
            panic!("one report expected: {reports:?}");
        };
        assert_eq!(report.observed_at.to_rfc3339(), "2026-12-23T22:00:00+00:00");
        let station = stations.get(&report.station).expect("known station");
        assert_eq!((station.id.as_str(), station.source), (id, Source::Wis2));
        let m = report.metrics;
        assert!(m.temperature.is_some() && m.dew_point.is_some(), "{m:?}");
        assert!(m.wind_speed.is_some() && m.pressure_station.is_some());
    }
}

#[test]
fn bad_messages_are_counted_and_skipped() {
    let link_only = r#"{"properties":{"data_id":"x"},"links":[]}"#;
    let (reports, _, stats) = parse(link_only);
    assert_eq!((reports.len(), stats.without_content), (0, 1));
    for bad in [
        "not json",
        r#"{"properties":{"content":{"encoding":"gzip","value":"AA=="}}}"#,
        r#"{"properties":{"content":{"encoding":"base64","value":"***"}}}"#,
    ] {
        let (reports, _, stats) = parse(bad);
        assert_eq!((reports.len(), stats.malformed), (0, 1), "{bad}");
    }
}

/// An Austrian report for the time `at`: BUFR also has the time as separate elements, so the bit
/// stream is edited.
fn report_for(at: DateTime<Utc>) -> String {
    let mut message: serde_json::Value = serde_json::from_str(AUSTRIA).expect("json");
    let content = &mut message["properties"]["content"]["value"];
    let mut bufr = BASE64_STANDARD
        .decode(content.as_str().expect("text"))
        .expect("base64");
    // Year (12 bits), month (4), day (6), hour (5), minute (6): 2026-12-23 22:00.
    let stamp = |at: DateTime<Utc>| {
        let year = u64::try_from(at.year()).expect("year");
        [
            (year, 12),
            (at.month().into(), 4),
            (at.day().into(), 6),
            (at.hour().into(), 5),
            (at.minute().into(), 6),
        ]
        .into_iter()
        .fold(0u64, |bits, (value, width)| (bits << width) | value)
    };
    let bit = |bytes: &[u8], i: usize| u64::from(bytes[i / 8] >> (7 - i % 8) & 1);
    let old = stamp("2026-12-23T22:00:00Z".parse().expect("time"));
    let found = (0..bufr.len() * 8 - 33)
        .find(|start| (0..33).fold(0, |bits, i| (bits << 1) | bit(&bufr, start + i)) == old)
        .expect("time in the message");
    let new = stamp(at);
    for i in 0..33 {
        let (byte, mask) = ((found + i) / 8, 0x80 >> ((found + i) % 8));
        if new >> (32 - i) & 1 == 1 {
            bufr[byte] |= mask;
        } else {
            bufr[byte] &= !mask;
        }
    }
    *content = BASE64_STANDARD.encode(bufr).into();
    message.to_string()
}

/// The start of the current hour, this many hours ago.
fn hour(ago: i64) -> DateTime<Utc> {
    let seconds = Utc::now().timestamp();
    DateTime::from_timestamp(seconds - seconds % 3_600 - ago * 3_600, 0).expect("valid time")
}

struct Broker(TcpListener);

impl Broker {
    async fn start() -> (Self, Wis2) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let provider = Wis2::new(config(listener.local_addr().expect("address").port()));
        (Self(listener), provider.expect("valid config"))
    }

    /// Accepts a connection and a subscription; `granted` is the reply to it.
    async fn accept(&self, granted: u8) -> (TcpStream, Vec<u8>) {
        let (mut stream, _) = self.0.accept().await.expect("accepts");
        let (kind, _) = read(&mut stream).await;
        assert_eq!(kind >> 4, 1, "CONNECT");
        stream.write_all(&[0x20, 2, 0, 0]).await.expect("CONNACK");
        let (kind, body) = read(&mut stream).await;
        assert_eq!(kind >> 4, 8, "SUBSCRIBE");
        let ack = [0x90, 4, body[0], body[1], granted, granted];
        stream.write_all(&ack).await.expect("SUBACK");
        (stream, body)
    }
}

fn config(port: u16) -> Wis2Config {
    Wis2Config {
        host: "127.0.0.1".to_owned(),
        port,
        tls: false,
        username: "everyone".to_owned(),
        password: "everyone".to_owned(),
        centres: vec!["at-geosphere".to_owned(), "rs-rhmz".to_owned()],
        window: Duration::from_secs(7_200),
    }
}

/// An MQTT packet: the first byte and the body.
async fn read(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let kind = stream.read_u8().await.expect("header");
    let (mut length, mut shift) = (0, 0);
    loop {
        let byte = stream.read_u8().await.expect("length");
        length |= usize::from(byte & 0x7f) << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.expect("body");
    (kind, body)
}

/// A QoS 1 publication. Returns when the client has acknowledged it: it is already in the
/// provider's channel.
async fn publish(stream: &mut TcpStream, payload: &str) {
    let mut body = vec![0, 1, b't', 0, 7];
    body.extend(payload.as_bytes());
    let mut packet = vec![0x32];
    let mut length = body.len();
    while length >= 0x80 {
        packet.push((length % 0x80) as u8 | 0x80);
        length /= 0x80;
    }
    packet.push(length as u8);
    packet.extend(body);
    stream.write_all(&packet).await.expect("PUBLISH");
    let (kind, _) = read(stream).await;
    assert_eq!(kind >> 4, 4, "PUBACK");
}

#[tokio::test]
async fn poll_takes_what_has_arrived_since_the_last_one() {
    let (broker, mut provider) = Broker::start().await;
    let (first, (mut stream, subscription)) = tokio::join!(provider.poll(), broker.accept(1));
    // Stations send once an hour: an empty poll right after subscribing is not a failure.
    assert!(first.expect("poll").is_empty());
    let topics = String::from_utf8_lossy(&subscription);
    assert!(topics.contains("cache/a/wis2/at-geosphere/data/core/"));
    assert!(topics.contains("cache/a/wis2/rs-rhmz/data/core/"));

    // Several WMO caches send each report.
    let at = hour(0);
    for _ in 0..3 {
        publish(&mut stream, &report_for(at)).await;
    }
    publish(&mut stream, "not json").await;
    let batch = provider.poll().await.expect("poll");
    let [observation] = &batch.observations[..] else {
        panic!("one observation expected: {:?}", batch.observations);
    };
    assert_eq!(observation.station.as_str(), "wis2-11274");
    assert_eq!(observation.source, Source::Wis2);
    assert_eq!(observation.observed_at, at);
    assert!(Utc::now() - observation.fetched_at < TimeDelta::minutes(1));
    assert_eq!(batch.stations.len(), 1);

    assert!(provider.poll().await.expect("poll").is_empty());
}

/// The connection is lost: what was collected is returned, and after that there is an error until
/// the subscription is back.
#[tokio::test]
async fn lost_connection_is_an_error_until_it_is_back() {
    let (broker, mut provider) = Broker::start().await;
    let (first, (mut stream, _)) = tokio::join!(provider.poll(), broker.accept(1));
    assert!(first.expect("poll").is_empty());
    publish(&mut stream, &report_for(hour(1))).await;
    let port = broker.0.local_addr().expect("address").port();
    drop((stream, broker));
    // There will be no packet after the break, but what came before it is not lost.
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 1);
    // The break is not noticed in the same second.
    let lost = async {
        loop {
            let polled = provider.poll().await;
            if !matches!(&polled, Ok(batch) if batch.is_empty()) {
                break polled;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let lost = tokio::time::timeout(Duration::from_secs(30), lost).await;
    let lost = lost.expect("the loss is noticed");
    assert!(
        matches!(lost, Err(ProviderError::Disconnected(_))),
        "{lost:?}"
    );

    let listener = TcpListener::bind(("127.0.0.1", port)).await.expect("binds");
    let broker = Broker(listener);
    let at = hour(0);
    let reconnected = async {
        let (mut stream, _) = broker.accept(1).await;
        publish(&mut stream, &report_for(at)).await;
        stream
    };
    let _stream = tokio::time::timeout(Duration::from_secs(30), reconnected);
    let _stream = _stream.await.expect("reconnects");
    let batch = provider.poll().await.expect("poll");
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(batch.observations[0].observed_at, at);
}

/// The broker refused the subscription: there will be no data, and that must be visible.
#[tokio::test]
async fn refused_subscription_is_an_error() {
    let (broker, mut provider) = Broker::start().await;
    let refuse = async {
        loop {
            let _ = broker.accept(0x80).await;
        }
    };
    let polled = tokio::select! {
        polled = provider.poll() => polled,
        () = refuse => unreachable!("loops forever"),
    };
    assert!(
        matches!(polled, Err(ProviderError::Disconnected(_))),
        "{polled:?}"
    );
}

#[test]
fn centre_ids_cannot_widen_the_subscription() {
    for centres in [&[][..], &["#"], &["+"], &["at-geosphere/#"], &[""]] {
        let config = Wis2Config {
            centres: centres.iter().map(|c| (*c).to_owned()).collect(),
            ..config(1)
        };
        assert!(Wis2::new(config).is_err(), "{centres:?}");
    }
}

/// There is a subscription, but no reports for longer than the window (or all are from the future):
/// the source is down.
#[tokio::test]
async fn silence_longer_than_the_window_is_no_data() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
    let port = listener.local_addr().expect("address").port();
    let broker = Broker(listener);
    let mut provider = Wis2::new(Wis2Config {
        window: Duration::from_millis(200),
        ..config(port)
    })
    .expect("valid config");
    let (first, (mut stream, _)) = tokio::join!(provider.poll(), broker.accept(1));
    assert!(first.expect("poll").is_empty());
    publish(&mut stream, &report_for(hour(-3))).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let polled = provider.poll().await;
    assert!(matches!(polled, Err(ProviderError::NoData)), "{polled:?}");
}
