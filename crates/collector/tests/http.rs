//! SWOB, SHMU, E-SOH, SYNOP and METAR against a fake HTTP server: invalid files, failures, empty
//! responses. No calls to the real APIs.

// Test code: `clippy.toml` allows expect only inside `#[test]`, not in helper functions.
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, SecondsFormat, TimeDelta, Timelike, Utc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use ventus_collector::dwd_synop::{DwdSynop, DwdSynopConfig};
use ventus_collector::esoh::{ESoh, ESohConfig};
use ventus_collector::metar::{Metar, MetarConfig};
use ventus_collector::msc_swob::{MscSwob, MscSwobConfig};
use ventus_collector::networks::{Network, NetworkConfig};
use ventus_collector::shmu::{Shmu, ShmuConfig};
use ventus_collector::{Provider, ProviderError, Span};
use ventus_core::{Batch, Observation, Source};

type Reply = (u16, String);
type Handler = Box<dyn Fn(&str) -> (u16, Vec<u8>) + Send>;

/// A response body: text or bytes.
fn boxed<B: Into<Vec<u8>>>(handler: impl Fn(&str) -> (u16, B) + Send + 'static) -> Handler {
    Box::new(move |path| {
        let (status, body) = handler(path);
        (status, body.into())
    })
}

/// Responds as `healthy` does, but refuses addresses with `part` in them: `status` and an empty body.
fn except<B: Default>(
    part: &'static str,
    status: u16,
    healthy: impl Fn(&str) -> (u16, B),
) -> impl Fn(&str) -> (u16, B) {
    move |path| {
        if path.contains(part) {
            (status, B::default())
        } else {
            healthy(path)
        }
    }
}

/// A server that responds with whatever the handler returns and remembers the requested addresses.
#[derive(Clone)]
struct Server {
    url: String,
    handler: Arc<Mutex<Handler>>,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Server {
    async fn start<B: Into<Vec<u8>>>(handler: impl Fn(&str) -> (u16, B) + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let server = Self {
            url: format!("http://{}/", listener.local_addr().expect("address")),
            handler: Arc::new(Mutex::new(boxed(handler))),
            requests: Arc::default(),
        };
        let accepting = server.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                accepting.answer(stream).await;
            }
        });
        server
    }

    async fn answer(&self, mut stream: TcpStream) {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            if stream.read_exact(&mut byte).await.is_err() {
                return;
            }
            request.push(byte[0]);
        }
        let request = String::from_utf8_lossy(&request);
        let path = request.split(' ').nth(1).expect("path").to_owned();
        let (status, body) = (self.handler.lock().expect("lock"))(&path);
        self.requests.lock().expect("lock").push(path);
        let head = format!(
            "HTTP/1.1 {status} x\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(&[head.as_bytes(), &body].concat()).await;
    }

    fn respond<B: Into<Vec<u8>>>(&self, handler: impl Fn(&str) -> (u16, B) + Send + 'static) {
        *self.handler.lock().expect("lock") = boxed(handler);
    }

    /// How many requests with `part` in the address have come since the previous call.
    fn count(&self, part: &str) -> usize {
        let requests = std::mem::take(&mut *self.requests.lock().expect("lock"));
        requests.iter().filter(|r| r.contains(part)).count()
    }
}

fn ago(minutes: i64) -> DateTime<Utc> {
    let now = Utc::now() - TimeDelta::minutes(minutes);
    now.with_second(0)
        .and_then(|t| t.with_nanosecond(0))
        .expect("valid time")
}

fn last_half_hour() -> Span {
    Span::new(ago(30), Utc::now()).expect("not empty")
}

// --- SWOB

/// A report: the station, how many minutes ago it was measured and how many minutes ago it was
/// processed.
type Report = (&'static str, i64, i64);

/// Responds like the API: `datetime` is by measurement time, the order is by `sortby`, pages are by
/// `limit`.
fn swob(reports: Vec<Report>) -> impl Fn(&str) -> Reply + Send + 'static {
    let now = Utc::now();
    move |path| {
        let url = reqwest::Url::parse(&format!("http://x{path}")).expect("url");
        let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
        let time = |t: &str| t.parse::<DateTime<Utc>>().expect("time");
        let (from, to) = query["datetime"].split_once('/').expect("period");
        let (from, to) = (time(from), if to == ".." { now } else { time(to) });
        let before = |minutes| now - TimeDelta::minutes(minutes);
        let mut found: Vec<_> = reports
            .iter()
            .filter(|(_, observed, _)| (from..=to).contains(&before(*observed)))
            .collect();
        match query["sortby"].as_str() {
            "date_tm-value" => found.sort_by_key(|(_, observed, _)| -observed),
            "-processed_date_tm" => found.sort_by_key(|(_, _, processed)| *processed),
            other => return (400, other.to_owned()),
        }
        let limit: usize = query["limit"].parse().expect("limit");
        let offset: usize = query
            .get("offset")
            .map_or(0, |o| o.parse().expect("offset"));
        let features: Vec<_> = found
            .iter()
            .skip(offset)
            .take(limit)
            .map(|(station, observed, processed)| {
                serde_json::json!({
                    "id": format!("{station}-{observed}"),
                    "geometry": {"type": "Point", "coordinates": [-75.0, 45.0, 100.0]},
                    "properties": {
                        "msc_id-value": station, "stn_nam-value": station,
                        "date_tm-value": before(*observed), "processed_date_tm": before(*processed),
                        "air_temp": 1.0, "air_temp-uom": "°C", "air_temp-qa": 100,
                    }
                })
            })
            .collect();
        let mut links = Vec::new();
        if offset + limit < found.len() {
            let mut next = url.clone();
            let kept = query.iter().filter(|(k, _)| *k != "offset");
            next.query_pairs_mut()
                .clear()
                .extend_pairs(kept)
                .append_pair("offset", &(offset + limit).to_string());
            links.push(serde_json::json!({"rel": "next", "href": next.as_str()}));
        }
        let body = serde_json::json!({"features": features, "links": links});
        (200, body.to_string())
    }
}

fn swob_provider(server: &Server, late_interval: Duration) -> MscSwob {
    MscSwob::new(MscSwobConfig {
        base_url: server.url.clone(),
        window: Duration::from_secs(12 * 60),
        late_interval,
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    })
    .expect("provider")
}

fn swob_stations(batch: &Batch) -> Vec<&str> {
    let ids = batch.observations.iter().map(|o| o.station.as_str());
    let mut ids: Vec<_> = ids.collect();
    ids.sort_unstable();
    ids
}

/// An hourly report processed 40 minutes after its time: the polling window does not see it any
/// more.
#[tokio::test]
async fn swob_late_report_is_collected_once() {
    let server = Server::start(swob(vec![("minute", 1, 0), ("ontime", 30, 29)])).await;
    let mut provider = swob_provider(&server, Duration::ZERO);
    let batch = provider.poll().await.expect("polls");
    assert_eq!(swob_stations(&batch), ["msc-minute"], "on time: not ours");

    let reports = vec![("late", 40, 0), ("minute", 1, 0), ("ontime", 30, 29)];
    server.respond(swob(reports));
    let batch = provider.poll().await.expect("polls");
    assert_eq!(swob_stations(&batch), ["msc-late"]);
    let batch = provider.poll().await.expect("polls");
    assert!(batch.is_empty(), "the same report again");
}

/// A poll collected the report, then it left the polling window: that does not make it a late one.
#[tokio::test]
async fn swob_report_seen_by_the_poll_is_not_late() {
    let server = Server::start(swob(vec![("slow", 11, 1)])).await;
    let mut provider = swob_provider(&server, Duration::ZERO);
    let batch = provider.poll().await.expect("polls");
    assert_eq!(swob_stations(&batch), ["msc-slow"]);
    // The same id, but its time is already outside the window.
    server.respond(move |path| {
        let (status, body) = swob(vec![("slow", 14, 4)])(path);
        (status, body.replace("slow-14", "slow-11"))
    });
    assert!(provider.poll().await.expect("polls").is_empty());
    assert_eq!(server.count("sortby=-processed_date_tm"), 2);
}

#[tokio::test]
async fn swob_late_reports_are_asked_for_once_in_a_while() {
    let server = Server::start(swob(vec![("minute", 1, 0)])).await;
    let mut provider = swob_provider(&server, Duration::from_secs(300));
    for _ in 0..3 {
        provider.poll().await.expect("polls");
    }
    assert_eq!(server.count("sortby=-processed_date_tm"), 1);
}

/// A failure of the late report request does not spoil the poll, and no reports are lost.
#[tokio::test]
async fn swob_failed_late_request_is_repeated_from_the_same_time() {
    let reports = || swob(vec![("late", 40, 0), ("minute", 1, 0)]);
    let server = Server::start(except("sortby=-processed", 500, reports())).await;
    let mut provider = swob_provider(&server, Duration::ZERO);
    let batch = provider.poll().await.expect("late reports are optional");
    assert_eq!(swob_stations(&batch), ["msc-minute"]);
    server.respond(reports());
    let batch = provider.poll().await.expect("polls");
    assert_eq!(swob_stations(&batch), ["msc-late"]);
}

/// weatherd was down from three hours ago until one hour ago. Catching up collects the minutes of
/// the downtime, but it does not see a report whose time was before the shutdown and which was
/// processed during the downtime.
#[tokio::test]
async fn swob_reports_processed_during_a_downtime_are_collected() {
    let reports = vec![
        ("before", 200, 170),
        ("collected", 200, 199),
        ("during", 120, 90),
        ("minute", 1, 0),
    ];
    let server = Server::start(swob(reports)).await;
    let mut provider = swob_provider(&server, Duration::ZERO);
    provider.resume(ago(180));
    // Before catching up: it will bring the rest itself.
    let batch = provider.fetch_late().await.expect("fetches");
    assert_eq!(swob_stations(&batch), ["msc-before"]);
    let batch = provider.poll().await.expect("polls");
    assert_eq!(swob_stations(&batch), ["msc-minute"]);
    // The downtime has been passed: we ask only for the recent.
    server.count("");
    provider.poll().await.expect("polls");
    assert_eq!(server.count("sortby=-processed_date_tm"), 1);
}

/// Downtime longer than a day: what was late for its beginning is collected nevertheless.
#[tokio::test]
async fn swob_reports_late_before_a_long_downtime_are_collected() {
    let days = 3 * 24 * 60;
    let reports = vec![("before", days + 20, days - 20), ("during", days / 2, 90)];
    let server = Server::start(swob(reports)).await;
    let mut provider = swob_provider(&server, Duration::from_secs(300));
    provider.resume(ago(days));
    let batch = provider.fetch_late().await.expect("fetches");
    assert_eq!(swob_stations(&batch), ["msc-before"]);
}

/// The late report request failed for three hours although polls worked: catching up does not help
/// here, and everything since then is collected in pieces, poll by poll.
#[tokio::test]
async fn swob_long_failure_of_late_requests_loses_nothing() {
    let reports = || {
        swob(vec![
            ("first", 200, 170),
            ("second", 140, 100),
            ("third", 60, 20),
            ("minute", 1, 0),
        ])
    };
    let server = Server::start(except("sortby=-processed", 500, reports())).await;
    // The interval is long: it does not hinder catching up.
    let mut provider = swob_provider(&server, Duration::from_secs(60));
    provider.resume(ago(180));
    assert!(provider.fetch_late().await.is_err());
    server.respond(reports());
    let mut found = Vec::new();
    for _ in 0..15 {
        let batch = provider.poll().await.expect("polls");
        found.extend(swob_stations(&batch).into_iter().map(str::to_owned));
    }
    found.sort_unstable();
    assert_eq!(
        found,
        ["msc-first", "msc-minute", "msc-second", "msc-third"]
    );
    // Caught up: from now on once per interval.
    server.count("");
    provider.poll().await.expect("polls");
    assert_eq!(server.count("sortby=-processed_date_tm"), 0);
}

/// Without the processing time there is no way to know what came late: that is a failure and not
/// "nothing new".
#[tokio::test]
async fn swob_late_reports_without_processing_time_are_an_error() {
    let server = Server::start(|path: &str| {
        let (status, body) = swob(vec![("late", 40, 0)])(path);
        (status, body.replace("processed_date_tm", "renamed"))
    })
    .await;
    let mut provider = swob_provider(&server, Duration::ZERO);
    provider.resume(ago(30));
    let error = provider.fetch_late().await.expect_err("must fail");
    assert!(matches!(error, ProviderError::Format(_)), "{error}");
}

/// Pages are requested while they have reports processed after the previous time.
#[tokio::test]
async fn swob_late_pages_stop_at_what_is_already_known() {
    let stations: Vec<&'static str> = (0..2500)
        .map(|i| &*Box::leak(format!("s{i}").into_boxed_str()))
        .collect();
    let mut reports: Vec<Report> = stations[..1500].iter().map(|s| (*s, 40, 0)).collect();
    reports.extend(stations[1500..].iter().map(|s| (*s, 40, 38)));
    reports.extend(stations.iter().map(|s| (*s, 50, 48)));
    let answer = swob(reports);
    let address = Arc::new(Mutex::new(String::new()));
    let host = address.clone();
    let server = Server::start(move |path: &str| {
        let (status, body) = answer(path);
        let host = host.lock().expect("lock").clone();
        (status, body.replace("http://x/", &host))
    })
    .await;
    *address.lock().expect("lock") = server.url.clone();
    let mut provider = swob_provider(&server, Duration::ZERO);
    let batch = provider.poll().await.expect("polls");
    assert_eq!(batch.observations.len(), 1500);
    assert_eq!(server.count("sortby=-processed_date_tm"), 2, "of five");
}

// --- SHMU

/// What the server responds with for a file published this many minutes ago.
#[derive(Clone)]
enum Content {
    /// Five minutes of one station before the publication.
    Rows,
    /// The same plus a row of a station whose clock is half an hour fast.
    FastClock,
    /// Rows from an hour ago: this is how the source publishes what has accumulated after an
    /// outage.
    Late,
    Refused,
    Malformed,
}

fn shmu_files(files: &[(i64, Content)]) -> impl Fn(&str) -> Reply + Send + 'static {
    let files: HashMap<String, (DateTime<Utc>, Content)> = files
        .iter()
        .map(|(age, content)| (format!("aws1min-{age}.json"), (ago(*age), content.clone())))
        .collect();
    move |path| {
        let (folder, name) = path[1..].split_once('/').expect("folder/file");
        if name.is_empty() {
            let row = |name: &str, at: DateTime<Utc>| {
                format!(
                    "<a href=\"{name}\">x</a></td><td align=\"right\">{}  </td>\n",
                    at.format("%Y-%m-%d %H:%M")
                )
            };
            // An old file, so that the folder is not empty. A folder is a day in local time.
            let mut html = row("aws1min-old.json", ago(3 * 24 * 60));
            for (name, (at, _)) in &files {
                if (*at + TimeDelta::hours(1)).format("%Y%m%d").to_string() == folder {
                    html += &row(name, *at);
                }
            }
            return (200, html);
        }
        let (at, content) = &files[name];
        let row = |station: u32, at: DateTime<Utc>| {
            format!(
                r#"{{"ind_kli": {station}, "minuta": "{}", "t": 1.5}}"#,
                at.format("%Y-%m-%dT%H:%M:%S")
            )
        };
        let delay = if matches!(content, Content::Late) {
            60
        } else {
            0
        };
        let mut rows: Vec<_> = (2..7)
            .map(|m| row(11816, *at - TimeDelta::minutes(m + delay)))
            .collect();
        match content {
            Content::Rows | Content::Late => {}
            Content::FastClock => {
                rows.push(row(11800, *at - TimeDelta::minutes(2)));
                rows.push(row(11930, *at + TimeDelta::minutes(30)));
            }
            Content::Refused => return (500, String::new()),
            Content::Malformed => return (200, "{\"data\": [".to_owned()),
        }
        (200, format!(r#"{{"data": [{}]}}"#, rows.join(",")))
    }
}

fn shmu(server: &Server) -> Shmu {
    Shmu::new(ShmuConfig {
        base_url: server.url.clone(),
        window: Duration::from_secs(1_800),
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    })
    .expect("provider")
}

async fn fetched(provider: &mut impl Provider) -> Result<Vec<Observation>, ProviderError> {
    let batch = provider.fetch(last_half_hour()).await;
    batch.map(|b| b.observations)
}

#[tokio::test]
async fn refused_file_costs_only_its_own_rows() {
    use Content::{Refused, Rows};
    let server = Server::start(shmu_files(&[(5, Rows), (15, Refused), (22, Rows)])).await;
    let mut provider = shmu(&server);
    // Retries first: a failure may be accidental.
    for _ in 0..2 {
        let error = fetched(&mut provider).await.expect_err("not yet");
        assert!(matches!(error, ProviderError::Status { status: 500, .. }));
    }
    assert_eq!(fetched(&mut provider).await.expect("skipped").len(), 10);
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 10);
    // The file is not forgotten: once it is available, its rows come.
    server.respond(shmu_files(&[(5, Rows), (15, Rows), (22, Rows)]));
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 5);
}

#[tokio::test]
async fn source_that_refuses_all_files_is_an_error() {
    use Content::Refused;
    let files = [(5, Refused), (15, Refused), (25, Refused), (35, Refused)];
    let server = Server::start(shmu_files(&files)).await;
    let mut provider = shmu(&server);
    for _ in 0..5 {
        assert!(fetched(&mut provider).await.is_err());
    }
    // After the third failure the others are not requested any more.
    assert_eq!(server.count(".json"), 15);
}

#[tokio::test]
async fn settled_malformed_file_is_read_once() {
    use Content::{Malformed, Rows};
    let server = Server::start(shmu_files(&[(5, Rows), (20, Malformed)])).await;
    let mut provider = shmu(&server);
    assert_eq!(fetched(&mut provider).await.expect("skipped").len(), 5);
    assert_eq!(server.count(".json"), 2);
    fetched(&mut provider).await.expect("from the cache");
    assert_eq!(server.count(".json"), 0);
}

#[tokio::test]
async fn unfinished_file_is_read_again() {
    use Content::{Malformed, Rows};
    let server = Server::start(shmu_files(&[(0, Malformed), (5, Rows)])).await;
    let mut provider = shmu(&server);
    let error = provider.poll().await.expect_err("still being written");
    assert!(matches!(error, ProviderError::Decode(_)));
    server.respond(shmu_files(&[(0, Rows), (5, Rows)]));
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 10);
}

#[tokio::test]
async fn fast_clock_of_one_station_does_not_cost_the_network() {
    let server = Server::start(shmu_files(&[(5, Content::FastClock)])).await;
    let found = fetched(&mut shmu(&server)).await.expect("fetched");
    assert_eq!(found.len(), 6);
    assert!(found.iter().all(|o| o.station.as_str() != "shmu-11930"));
}

#[tokio::test]
async fn rows_published_an_hour_late_are_collected() {
    // Rows from 162–166 minutes ago; the file came an hour after them.
    let server = Server::start(shmu_files(&[(100, Content::Late)])).await;
    let span = Span::new(ago(180), ago(150)).expect("not empty");
    let batch = shmu(&server).fetch(span).await.expect("fetched");
    assert_eq!(batch.observations.len(), 5);
}

/// The source is down: a successful empty poll would hide the gap from catching up.
#[tokio::test]
async fn poll_without_a_single_row_is_an_error() {
    let server = Server::start(shmu_files(&[(80, Content::Rows)])).await;
    let mut provider = shmu(&server);
    let error = provider.poll().await.expect_err("nothing in the window");
    assert!(matches!(error, ProviderError::NoData));
    assert_eq!(fetched(&mut provider).await.expect("archive"), []);
}

// --- E-SOH

const NOTHING: &str = r#"{"detail": "Requested data not found."}"#;
const STATION: &str = "0-578-0-1";

fn locations() -> Reply {
    let feature = format!(
        r#"{{"id": "{STATION}", "geometry": {{"coordinates": [10.5, 60.5]}},
            "properties": {{"name": "HEK\u0000NI"}}}}"#
    );
    (200, format!(r#"{{"features": [{feature}]}}"#))
}

/// One station with one parameter: values every 10 minutes, the last one at `last`.
fn coverage(parameter: &str, unit: &str, last: DateTime<Utc>, values: &[f64]) -> String {
    let times: Vec<_> = (0..values.len())
        .rev()
        .map(|i| last - TimeDelta::minutes(10 * i as i64))
        .map(|t| format!("\"{}\"", t.to_rfc3339_opts(SecondsFormat::Secs, true)))
        .collect();
    format!(
        r#"{{"type": "Coverage", "metocean:wigosId": "{STATION}",
            "domain": {{"axes": {{"x": {{"values": [10.5]}}, "y": {{"values": [60.5]}},
                                  "t": {{"values": [{}]}}}}}},
            "parameters": {{"{parameter}": {{"unit": {{"symbol": {{"value": "{unit}"}}}}}}}},
            "ranges": {{"{parameter}": {{"values": {values:?}}}}}}}"#,
        times.join(",")
    )
}

fn rain(last: DateTime<Utc>, values: &[f64]) -> String {
    coverage("precipitation_amount:0.0:sum:PT10M", "mm", last, values)
}

/// A request for precipitation before the start of the window, not for all parameters.
fn only_rain(path: &str) -> bool {
    path.contains("duration=PT10M&")
}

fn esoh(server: &Server) -> ESoh {
    ESoh::new(ESohConfig {
        base_url: server.url.clone(),
        window: Duration::from_secs(2_400),
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    })
    .expect("provider")
}

#[tokio::test]
async fn period_without_data_is_empty_but_poll_is_an_error() {
    let server = Server::start(|path: &str| match path.contains("/locations") {
        true => locations(),
        false => (404, NOTHING.to_owned()),
    })
    .await;
    let mut provider = esoh(&server);
    assert_eq!(fetched(&mut provider).await.expect("empty"), []);
    let error = provider.poll().await.expect_err("source is down");
    assert!(matches!(error, ProviderError::NoData));

    // A different 404 is a wrong address and not an empty period.
    server.respond(|_| (404, r#"{"detail": "Not Found"}"#.to_owned()));
    let error = fetched(&mut provider).await.expect_err("wrong address");
    assert!(matches!(error, ProviderError::Status { status: 404, .. }));
}

#[tokio::test]
async fn hourly_rain_reaches_back_before_the_poll_window() {
    let last = ago(5);
    let before = rain(last - TimeDelta::minutes(40), &[0.1, 0.2]);
    let inside = rain(last, &[0.3, 0.0, 0.0, 0.4]);
    let server = Server::start(move |path: &str| match path {
        p if p.contains("/locations") => locations(),
        p if only_rain(p) => (200, before.clone()),
        _ => (200, inside.clone()),
    })
    .await;
    let mut provider = esoh(&server);
    let batch = provider.poll().await.expect("poll");
    // The name is from the directory and without a zero byte: the database would not accept one.
    assert_eq!(batch.stations[0].name, "HEK NI");
    let observations = batch.observations;
    let hour = observations.iter().find(|o| o.observed_at == last);
    let hour = hour.expect("last ten minutes").metrics.precipitation_1h;
    assert_eq!(hour, Some(1.0));
    assert_eq!(server.count("duration=PT10M&"), 1);

    // From here on the hour accumulates by itself; repeats are not new observations.
    assert_eq!(provider.poll().await.expect("poll").observations, []);
    assert_eq!(server.count("duration=PT10M&"), 0);
}

#[tokio::test]
async fn failed_poll_loses_nothing() {
    let last = ago(5);
    let area = move |path: &str| match path {
        p if p.contains("/locations") => locations(),
        p if only_rain(p) => (404, NOTHING.to_owned()),
        _ => {
            let key = "air_temperature:2.0:point:PT0S";
            (200, coverage(key, "°C", last, &[1.0, 2.0]))
        }
    };
    // Without the directory stations would be written without names, so the data waits for it.
    let server = Server::start(move |path: &str| match path.contains("/locations") {
        true => (503, String::new()),
        false => area(path),
    })
    .await;
    let mut provider = esoh(&server);
    assert!(provider.poll().await.is_err());
    server.respond(
        move |path: &str| match path.contains("/locations") || only_rain(path) {
            true => area(path),
            false => (200, "{\"coverages\": [".to_owned()),
        },
    );
    assert!(provider.poll().await.is_err());
    server.respond(area);
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 2);
}

// --- SYNOP

/// What is in the `international` folder: the name, how many minutes ago it was published, the body
/// (`None`: a failure).
type SynopFile = (&'static str, i64, Option<Vec<u8>>);

const BUFR: &str = "Z__C_EDZW_1_bda01%2Csynop_bufr_999999_999999__MW_1.bin";
const SYNOP: &[u8] = include_bytes!("fixtures/dwd_synop.bufr");

/// Reports of one station for the times `hours` hours ago.
fn synop_text(hours: &[i64]) -> Vec<u8> {
    let bulletins = hours.iter().map(|hours| {
        let at = Utc::now() - TimeDelta::hours(*hours);
        let time = at.format("%d%H");
        format!("SMSQ01 LZIB\r\r\nAAXX {time}1\r\r\n11816 41598 73206 10021=\r\r\n\u{3}")
    });
    bulletins.collect::<String>().into_bytes()
}

fn synop_files(files: Vec<SynopFile>) -> impl Fn(&str) -> (u16, Vec<u8>) + Send + 'static {
    move |path| {
        let (folder, name) = path[1..].split_once('/').expect("folder/file");
        if name.is_empty() {
            let row = |name: &str, age: i64| {
                let at = ago(age).format("%d-%b-%Y %H:%M:%S");
                format!("<a href=\"{name}\">x</a>   {at}   100\n")
            };
            // An old file, so that the folder is not empty.
            let mut html = row("gda01-synop-old.txt", 3 * 24 * 60);
            if folder == "international" {
                html.extend(files.iter().map(|(name, age, _)| row(name, *age)));
            }
            return (200, html.into_bytes());
        }
        let (_, _, body) = files.iter().find(|f| f.0 == name).expect("listed");
        body.clone().map_or((500, Vec::new()), |body| (200, body))
    }
}

fn synop(server: &Server) -> DwdSynop {
    DwdSynop::new(DwdSynopConfig {
        base_url: server.url.clone(),
        window: Duration::from_secs(5_400),
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    })
    .expect("provider")
}

fn hours_ago(hours: i64) -> DateTime<Utc> {
    let at = Utc::now() - TimeDelta::hours(hours);
    at.with_minute(0)
        .and_then(|t| t.with_second(0)?.with_nanosecond(0))
        .expect("valid time")
}

#[tokio::test]
async fn synop_poll_gives_only_news_and_rereads_nothing() {
    let first = ("gda01-synop-1.txt", 20, Some(synop_text(&[0, 1, 5])));
    let server = Server::start(synop_files(vec![first.clone()])).await;
    let mut provider = synop(&server);
    let batch = provider.poll().await.expect("poll");
    let times: Vec<_> = batch.observations.iter().map(|o| o.observed_at).collect();
    // An hour ago means 60 to 120 minutes: it is not always inside the window of 90 minutes.
    assert_eq!(times.last(), Some(&hours_ago(0)), "{times:?}");
    assert!(!times.contains(&hours_ago(5)), "older than the window");
    assert_eq!(batch.stations.len(), 1);
    assert_eq!(server.count("synop-1"), 1);

    // The same report was repeated in a new file.
    let second = ("gda01-synop-2.txt", 10, Some(synop_text(&[0])));
    server.respond(synop_files(vec![first, second]));
    let batch = provider.poll().await.expect("poll");
    assert!(batch.is_empty(), "{:?}", batch.observations);
    assert_eq!(server.count("synop-1"), 0, "cached");
}

#[tokio::test]
async fn unfinished_synop_file_is_read_again_but_a_settled_one_is_not() {
    let cut = SYNOP[..SYNOP.len() - 30].to_vec();
    let server = Server::start(synop_files(vec![(BUFR, 2, Some(cut.clone()))])).await;
    let mut provider = synop(&server);
    let span = Span::new(ago(120), Utc::now()).expect("not empty");
    let error = provider.fetch(span).await.expect_err("unfinished");
    assert!(matches!(error, ProviderError::Format(_)), "{error}");
    server.respond(synop_files(vec![(BUFR, 2, Some(SYNOP.to_vec()))]));
    provider.fetch(span).await.expect("finished by now");

    // The old one will not change any more: we take what it has.
    let server = Server::start(synop_files(vec![(BUFR, 30, Some(cut))])).await;
    synop(&server).fetch(span).await.expect("settled");
}

#[tokio::test]
async fn synop_without_reports_is_an_error_only_for_the_poll() {
    let server = Server::start(synop_files(Vec::new())).await;
    let mut provider = synop(&server);
    let error = provider.poll().await.expect_err("no data");
    assert!(matches!(error, ProviderError::NoData), "{error}");
    let span = Span::new(ago(120), Utc::now()).expect("not empty");
    assert!(provider.fetch(span).await.expect("empty").is_empty());

    server.respond(|_| (200, "<html>maintenance</html>"));
    let error = provider.fetch(span).await.expect_err("not a listing");
    assert!(matches!(error, ProviderError::Format(_)), "{error}");
}

// --- METAR

fn gzip(text: &str) -> Vec<u8> {
    let mut packed = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    packed.write_all(text.as_bytes()).expect("packs");
    packed.finish().expect("packs")
}

/// Airports `EA00…`: one report each in the file, `per_station` reports each in the archive, up to
/// 400 per response, and the last of them is invalid.
fn metar_site(stations: usize, per_station: usize) -> impl Fn(&str) -> (u16, Vec<u8>) + Send {
    let code = |i: usize| format!("EA{i:02}");
    move |path| {
        let at = ago(10);
        let time = at.to_rfc3339_opts(SecondsFormat::Millis, true);
        if path.contains("stations.cache") {
            let list: Vec<_> = (0..stations)
                .map(|i| {
                    let code = code(i);
                    format!(
                        r#"{{"icaoId": "{code}", "site": "Airport {i}", "lat": 50, "lon": 10,
                            "elev": 100, "siteType": ["METAR"]}}"#
                    )
                })
                .collect();
            return (200, gzip(&format!("[{}]", list.join(","))));
        }
        if path.contains("metars.cache") {
            let mut csv =
                "raw_text,station_id,observation_time,latitude,longitude,elevation_m\n".to_owned();
            for code in (0..stations).map(code) {
                csv += &format!("METAR {code} 010101Z 01005KT 05/04,{code},{time},50,10,100\n");
            }
            return (200, gzip(&csv));
        }
        let ids = path.split("ids=").nth(1).expect("ids");
        let ids = ids.split('&').next().expect("ids");
        let reports: Vec<_> = ids
            .split("%2C")
            .flat_map(|code| (0..per_station).map(move |i| (code, i)))
            .take(400)
            .map(|(code, i)| {
                let at = (at - TimeDelta::minutes(i as i64)).timestamp();
                format!(
                    r#"{{"icaoId": "{code}", "obsTime": {at}, "rawOb": "METAR {code} 010101Z 01005KT"}}"#
                )
            })
            .collect();
        let mut reports = reports;
        if reports.len() == 400 {
            reports[399] = r#"{"icaoId": "EA00", "rawOb": null}"#.to_owned();
        }
        (200, format!("[{}]", reports.join(",")).into_bytes())
    }
}

fn metar(server: &Server) -> Metar {
    Metar::new(MetarConfig {
        base_url: server.url.clone(),
        window: Duration::from_secs(1_200),
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    })
    .expect("provider")
}

#[tokio::test]
async fn metar_poll_gives_only_news() {
    let server = Server::start(metar_site(3, 1)).await;
    let mut provider = metar(&server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(batch.observations.len(), 3);
    assert_eq!(batch.stations[0].elevation, Some(100.0));
    assert!(batch.stations[0].name.starts_with("Airport"));
    assert!(provider.poll().await.expect("poll").is_empty());
    assert_eq!(server.count("stations.cache"), 1, "read once");

    server.respond(metar_site(0, 0));
    let error = provider.poll().await.expect_err("no data");
    assert!(matches!(error, ProviderError::NoData), "{error}");
}

/// The file has one report per station: what was replaced in it during a break is only in the
/// archive. If the archive did not respond, live reports do not wait for it, but the next poll goes
/// back for what was missed.
#[tokio::test]
async fn metar_poll_after_a_break_takes_the_missed_from_the_archive() {
    let server = Server::start(except("api/", 404, metar_site(1, 3))).await;
    let mut provider = metar(&server);
    let batch = provider.poll().await.expect("the file is enough");
    assert_eq!(batch.observations.len(), 1);

    server.respond(metar_site(1, 3));
    let batch = provider.poll().await.expect("poll");
    let times: Vec<_> = batch.observations.iter().map(|o| o.observed_at).collect();
    assert_eq!(times.len(), 2, "{times:?}");
    assert_eq!(server.count("api/"), 2);
    assert!(provider.poll().await.expect("poll").is_empty());
    assert_eq!(server.count("api/"), 0, "nothing is missed between polls");
}

/// Of the reports older than the window the file has only a part: if the poll returned them, those
/// minutes would count as collected.
#[tokio::test]
async fn first_metar_poll_leaves_the_older_to_the_archive() {
    let old = metar_site(2, 1);
    let time = |minutes| ago(minutes).to_rfc3339_opts(SecondsFormat::Millis, true);
    let (fresh, stale) = (time(10), time(50));
    let server = Server::start(move |path: &str| {
        if path.contains("metars.cache") {
            let csv = format!(
                "raw_text,station_id,observation_time,latitude,longitude,elevation_m\n\
                 METAR EA00 010101Z 01005KT,EA00,{fresh},50,10,100\n\
                 METAR EA01 010101Z 01005KT,EA01,{stale},50,10,100\n"
            );
            (200, gzip(&csv))
        } else if path.contains("api/") {
            (204, Vec::new())
        } else {
            old(path)
        }
    })
    .await;
    let mut provider = metar(&server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(batch.observations[0].station.as_str(), "metar-EA00");
    assert!(provider.poll().await.expect("poll").is_empty());
}

/// The file is empty or does not have all stations: the archive is asked about all of them
/// nevertheless.
#[tokio::test]
async fn metar_archive_does_not_depend_on_the_file() {
    let server = Server::start(except("metars.cache", 500, metar_site(3, 1))).await;
    assert_eq!(fetched(&mut metar(&server)).await.expect("fetch").len(), 3);
}

/// A response of the archive is limited to 400 reports: a cut one is requested in parts.
#[tokio::test]
async fn cut_metar_answer_is_asked_again_in_parts() {
    let server = Server::start(metar_site(99, 5)).await;
    let mut provider = metar(&server);
    let rows = fetched(&mut provider).await.expect("fetch");
    assert_eq!(rows.len(), 99 * 5);
    assert_eq!(server.count("api/data/metar"), 3);
}

#[tokio::test]
async fn metar_archive_without_data_is_empty_and_refusal_is_an_error() {
    let server = Server::start(except("api/", 204, metar_site(2, 0))).await;
    let mut provider = metar(&server);
    assert!(fetched(&mut provider).await.expect("no data").is_empty());
    server.respond(|_| (504, "<html>"));
    let error = fetched(&mut provider).await.expect_err("refused");
    assert!(matches!(error, ProviderError::Status { status: 504, .. }));
    assert_eq!(server.count("api/data/metar"), 1 + 3, "asked three times");

    // A single failed request must not cost the whole period.
    let site = metar_site(2, 1);
    let refused = std::sync::atomic::AtomicBool::new(false);
    server.respond(move |path: &str| {
        let first = !refused.swap(true, std::sync::atomic::Ordering::Relaxed);
        if first { (502, Vec::new()) } else { site(path) }
    });
    assert_eq!(fetched(&mut provider).await.expect("retried").len(), 2);
}

// --- National networks

fn network(source: Source, server: &Server) -> Network {
    Network::new(network_config(source, server)).expect("valid config")
}

fn network_config(source: Source, server: &Server) -> NetworkConfig {
    NetworkConfig {
        source,
        base_url: server.url.clone(),
        window: Duration::from_secs(3_600),
        user_agent: "test".to_owned(),
        request_timeout: Duration::from_secs(5),
    }
}

/// A time that is a multiple of ten minutes, this many ten-minute periods ago.
fn slot(ago: i64) -> DateTime<Utc> {
    let seconds = Utc::now().timestamp();
    DateTime::from_timestamp(seconds - seconds % 600 - ago * 600, 0).expect("valid time")
}

const SWISS_STATIONS: &str = "Station;Abbr.;WIGOS-ID;Station height m a. sea level;\
    Latitude;Longitude\nAadorf;TAE;0-20000-0-06679;539;47.5;8.9\n";

/// Switzerland: the last ten-minute period was this many ten-minute periods ago.
fn swiss(ago: i64) -> impl Fn(&str) -> Reply + Send + 'static {
    move |path| {
        let time = slot(ago).format("%Y%m%d%H%M");
        let body = if path.contains("messnetz") {
            SWISS_STATIONS.to_owned()
        } else if path.contains("VQHA98") {
            "Station/Location;Date;rre150z0\n".to_owned()
        } else {
            format!(
                "Station/Location;Date;tre200s0;rre150z0\nTAE;{time};1.5;0.20\n\
                 NEW;{time};1.5;0.20\n"
            )
        };
        (200, body)
    }
}

/// For a source without an archive hourly precipitation accumulates from the polls; a repeat is not
/// news, a station without coordinates is not accepted.
#[tokio::test]
async fn snapshot_network_sums_the_rain_of_its_polls() {
    let server = Server::start(swiss(5)).await;
    let mut provider = network(Source::MeteoSwiss, &server);
    let mut hours = Vec::new();
    for ago in (0..=5).rev() {
        server.respond(swiss(ago));
        let batch = provider.poll().await.expect("poll");
        assert_eq!(batch.observations.len(), 1, "only the known station");
        assert_eq!(batch.stations.len(), 1);
        hours.push(batch.observations[0].metrics.precipitation_1h);
        assert!(provider.poll().await.expect("poll").is_empty(), "a repeat");
    }
    assert_eq!(hours, [None, None, None, None, None, Some(1.2)]);
    assert_eq!(server.count("messnetz"), 1, "the station list is read once");
    assert!(provider.archive_depth().is_zero());
}

/// The feed has frozen: the source is down, which is not the same as "nothing new".
#[tokio::test]
async fn frozen_snapshot_is_no_data() {
    let server = Server::start(swiss(8)).await;
    let polled = network(Source::MeteoSwiss, &server).poll().await;
    assert!(matches!(polled, Err(ProviderError::NoData)), "{polled:?}");
}

/// Without the directory stations have no coordinates: we wait for the data together with it.
#[tokio::test]
async fn network_without_the_station_list_waits_for_it() {
    let server = Server::start(except("messnetz", 503, swiss(1))).await;
    let mut provider = network(Source::MeteoSwiss, &server);
    let polled = provider.poll().await;
    assert!(
        matches!(polled, Err(ProviderError::Status { status: 503, .. })),
        "{polled:?}"
    );
    server.respond(swiss(1));
    assert_eq!(provider.poll().await.expect("poll").observations.len(), 1);
}

/// Denmark: 10 mm/h from ten-minute values. The first minute of the period also needs those before
/// it.
#[tokio::test]
async fn network_with_archive_asks_for_the_hour_before() {
    let server = Server::start(|path: &str| {
        if path.contains("station/") {
            let station = r#"{"features":[{"geometry":{"coordinates":[10.3,55.5]},
                "properties":{"stationId":"05408","name":"Airport","status":"Active","validTo":null}}]}"#;
            return (200, station.to_owned());
        }
        let from = path.split("datetime=").nth(1).expect("period");
        let from = from[..from.find("%2F").expect("two bounds")].replace("%3A", ":");
        let from: DateTime<Utc> = from.parse().expect("time");
        let records: Vec<_> = (0..40)
            .map(slot)
            .filter(|at| *at >= from)
            .map(|at| {
                format!(
                    r#"{{"properties":{{"parameterId":"precip_past10min","stationId":"05408",
                    "observed":"{}","value":0.5}}}}"#,
                    at.to_rfc3339_opts(SecondsFormat::Secs, true)
                )
            })
            .collect();
        (200, format!("{{\"features\":[{}]}}", records.join(",")))
    })
    .await;
    let mut provider = network(Source::Dmi, &server);
    let span = Span::new(slot(12), slot(9)).expect("not empty");
    let observations = provider.fetch(span).await.expect("fetch").observations;
    let rain: Vec<_> = observations
        .iter()
        .map(|o| (o.observed_at, o.metrics.precipitation_1h))
        .collect();
    assert_eq!(rain, [12, 11, 10].map(|ago| (slot(ago), Some(3.0))));
}

/// Iceland: there are more stations than the API accepts at a time.
#[tokio::test]
async fn iceland_is_asked_in_parts() {
    let server = Server::start(|path: &str| {
        let body = if path.contains("/stations") {
            let stations: Vec<_> = (1..=230)
                .map(|n| format!(r#"{{"station":{n},"name":"S","type":"sj","lat":64,"lon":-20}}"#))
                .collect();
            stations.join(",")
        } else {
            let rows: Vec<_> = path
                .split("station_id=")
                .skip(1)
                .map(|rest| rest.split('&').next().expect("code"))
                .map(|code| {
                    let time = slot(1).format("%Y-%m-%dT%H:%M:%S");
                    format!(r#"{{"station":{code},"time":"{time}","t":1.0}}"#)
                })
                .collect();
            rows.join(",")
        };
        (200, format!("[{body}]"))
    })
    .await;
    let batch = network(Source::Imo, &server).poll().await.expect("poll");
    assert_eq!((batch.observations.len(), batch.stations.len()), (230, 230));
    assert_eq!(server.count("observations/"), 3);
}

/// Italy: one-minute sums need a whole hour before the period, and the request asks for open data
/// only.
#[tokio::test]
async fn italy_is_asked_for_the_whole_hour_before() {
    let server = Server::start(|path: &str| {
        let url = format!("http://localhost{path}");
        let url = reqwest::Url::parse(&url).expect("url");
        let (_, query) = url.query_pairs().next().expect("query");
        assert!(query.contains(";license:CCBY_COMPLIANT;product:B12101 or "));
        let from = query.strip_prefix("reftime:>=").expect("period");
        let (from, _) = from.split_once(",<=").expect("two bounds");
        let from = NaiveDateTime::parse_from_str(from, "%Y-%m-%d %H:%M").expect("time");
        let values: Vec<_> = (0..200)
            .map(|minute| (slot(1) - TimeDelta::minutes(minute)).naive_utc())
            .filter(|at| *at >= from)
            .map(|at| {
                format!(
                    r#"{{"val":0.1,"ref":"{}"}}"#,
                    at.format("%Y-%m-%dT%H:%M:%S")
                )
            })
            .collect();
        let body = format!(
            r#"{{"data":[{{"stat":{{"lat":44.5,"lon":11.0,"net":"boa","details":[]}},"prod":[
            {{"var":"B13011","lev":"1,0,0,0","trange":"1,0,60","val":[{}]}}]}}]}}"#,
            values.join(",")
        );
        (200, body)
    })
    .await;
    let span = Span::new(slot(2), slot(0)).expect("span");
    let batch = network(Source::MeteoHub, &server).fetch(span).await;
    let batch = batch.expect("fetch");
    let rain = batch
        .observations
        .iter()
        .map(|o| o.metrics.precipitation_1h);
    assert_eq!(rain.collect::<Vec<_>>(), [Some(6.0), Some(6.0)]);
    assert_eq!(batch.stations.len(), 1);
}

/// The rain gauges of Switzerland are in a separate file: without it the full stations are not
/// lost.
#[tokio::test]
async fn swiss_stations_do_not_depend_on_the_rain_gauges() {
    let server = Server::start(except("VQHA98", 404, swiss(1))).await;
    let batch = network(Source::MeteoSwiss, &server).poll().await;
    assert_eq!(batch.expect("poll").observations.len(), 1);
}

/// The Estonian file is still being updated: there is no data, but the source is fine.
#[tokio::test]
async fn estonian_file_being_updated_is_not_a_failure() {
    let hour = Utc::now().timestamp() / 3_600 * 3_600;
    let server = Server::start(move |_: &str| {
        let body = format!(
            "<observations timestamp=\"{}\"><station><name>Harku</name>\
             <longitude>24.6</longitude><latitude>59.4</latitude>\
             <airtemperature>4.5</airtemperature><windspeed>1</windspeed>\
             </station></observations>",
            hour + 60
        );
        (200, body)
    })
    .await;
    let polled = network(Source::Ilmateenistus, &server).poll().await;
    assert!(polled.expect("poll").is_empty());
}

/// A measurement time of an hourly network, this many hours ago.
fn hour(ago: i64) -> DateTime<Utc> {
    let seconds = Utc::now().timestamp();
    DateTime::from_timestamp(seconds - seconds % 3_600 - ago * 3_600, 0).expect("valid time")
}

/// Sweden: a request per parameter. If one does not respond, the others are not lost.
#[tokio::test]
async fn swedish_parameters_do_not_depend_on_each_other() {
    let answer = |path: &str| {
        let value = if path.contains("parameter/1/") {
            "4.5"
        } else {
            "50"
        };
        let body = format!(
            r#"{{"station":[{{"key":"1","name":"A","latitude":60.0,"longitude":15.0,
            "height":10.0,"value":[{{"date":{},"value":"{value}","quality":"G"}}]}}]}}"#,
            hour(0).timestamp_millis()
        );
        (200, body)
    };
    let server = Server::start(except("parameter/6/", 500, answer)).await;
    let mut provider = network(Source::Smhi, &server);
    let batch = provider.poll().await.expect("poll");
    let metrics = &batch.observations[0].metrics;
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(metrics.temperature, Some(4.5));
    assert_eq!(metrics.relative_humidity, None);

    // The parameter is back: what was missing comes with the next poll.
    server.respond(answer);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(batch.observations[0].metrics.relative_humidity, Some(50.0));

    server.respond(|_: &str| (500, String::new()));
    let polled = provider.poll().await;
    assert!(
        matches!(polled, Err(ProviderError::Status { status: 500, .. })),
        "{polled:?}"
    );
}

/// Lithuania: the last measurement time of the stations `a`, `b`, … was this many hours ago.
fn lithuania<const N: usize>(latest: [i64; N]) -> impl Fn(&str) -> Reply + Send + 'static {
    move |path| {
        let station = |code: char| {
            format!(
                r#"{{"code":"{code}","name":"{code}",
                "coordinates":{{"latitude":55.0,"longitude":24.0}}}}"#
            )
        };
        let mut stations = ('a'..).zip(latest);
        if path.ends_with("/stations") {
            let all: Vec<_> = stations.map(|(code, _)| station(code)).collect();
            return (200, format!("[{}]", all.join(",")));
        }
        let asked = stations.find(|(code, _)| path.contains(&format!("/{code}/")));
        let (code, latest) = asked.expect("known station");
        let hours = (latest..latest + 24).map(|ago| {
            let at = hour(ago).format("%Y-%m-%d %H:%M:%S");
            format!(r#"{{"observationTimeUtc":"{at}","airTemperature":4.5}}"#)
        });
        let hours = hours.collect::<Vec<_>>().join(",");
        let station = station(code);
        (
            200,
            format!(r#"{{"station":{station},"observations":[{hours}]}}"#),
        )
    }
}

/// The same, but requests about the `refused` stations are answered with `status`.
fn refusing<const N: usize>(
    latest: [i64; N],
    refused: &'static [&str],
    status: u16,
) -> impl Fn(&str) -> Reply + Send + 'static {
    let healthy = lithuania(latest);
    move |path| {
        if refused
            .iter()
            .any(|code| path.contains(&format!("/{code}/")))
        {
            (status, String::new())
        } else {
            healthy(path)
        }
    }
}

/// There is no such status in HTTP: for the client this is a broken connection and not a response.
const BROKEN: u16 = 10_000;

fn ids(batch: &Batch) -> Vec<&str> {
    let mut ids: Vec<_> = batch
        .observations
        .iter()
        .map(|o| o.station.as_str())
        .collect();
    ids.dedup();
    ids
}

/// The request limit is per address: we do not ask about those that already have the last hour.
#[tokio::test]
async fn lithuanian_poll_asks_only_for_what_is_missing() {
    // The window of the test is an hour: only the last measurement time of the day falls into it.
    let server = Server::start(lithuania([0, 0])).await;
    let mut provider = network(Source::Lhmt, &server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["lhmt-a", "lhmt-b"]);
    assert_eq!(server.count("latest"), 2);

    // Everything is collected: the poll asks for nothing, and that is not a failure.
    let batch = provider.poll().await.expect("poll");
    assert!(batch.is_empty());
    assert_eq!(server.count("latest"), 0);
}

/// The whole network is down: this is "no data" and not a successful empty poll.
#[tokio::test]
async fn silent_lithuania_is_no_data() {
    let server = Server::start(lithuania([5, 5])).await;
    let mut provider = network(Source::Lhmt, &server);
    for asked in [2, 0] {
        let polled = provider.poll().await;
        assert!(matches!(polled, Err(ProviderError::NoData)), "{polled:?}");
        assert_eq!(server.count("latest"), asked);
    }
}

/// A station on which the connection breaks does not hide those after it.
#[tokio::test]
async fn broken_lithuanian_station_does_not_hide_the_next_ones() {
    for status in [500, BROKEN] {
        let server = Server::start(refusing([0, 0, 0], &["b"], status)).await;
        let mut provider = network(Source::Lhmt, &server);
        let batch = provider.poll().await.expect("poll");
        assert_eq!(ids(&batch), ["lhmt-a", "lhmt-c"], "{status}");
        // We do not ask about it again at once, and the others are collected.
        assert!(provider.poll().await.expect("poll").is_empty());
        assert_eq!(server.count("/b/"), 1);
    }
}

/// The source is down: there is no reason to ask about all of them. The next poll begins with those
/// that were not reached.
#[tokio::test]
async fn lithuanian_poll_gives_up_after_failures_in_a_row() {
    let server = Server::start(refusing([0; 5], &["a", "b", "c"], BROKEN)).await;
    let mut provider = network(Source::Lhmt, &server);
    let polled = provider.poll().await;
    assert!(matches!(polled, Err(ProviderError::Http(_))), "{polled:?}");
    assert_eq!(server.count("latest"), 3);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["lhmt-d", "lhmt-e"]);
}

/// The past without one station is still the past: otherwise it would stop both the catching up and
/// the fresh values of the whole network. But if many do not respond, the past is not collected.
#[tokio::test]
async fn refused_lithuanian_station_does_not_stop_the_archive() {
    let server = Server::start(refusing([0; 5], &["b"], 500)).await;
    let mut provider = network(Source::Lhmt, &server);
    // This is how the runner takes both the past and the fresh values in the middle of catching up.
    let span = Span::new(hour(1), Utc::now()).expect("span");
    let batch = provider.fetch(span).await.expect("fetch");
    assert_eq!(ids(&batch), ["lhmt-a", "lhmt-c", "lhmt-d", "lhmt-e"]);

    // 404: the station has nothing for this day.
    server.respond(refusing([0; 5], &["a", "b", "c"], 404));
    let batch = provider.fetch(span).await.expect("fetch");
    assert_eq!(ids(&batch), ["lhmt-d", "lhmt-e"]);

    server.respond(refusing([0; 5], &["a", "c", "e"], 500));
    let fetched = provider.fetch(span).await;
    assert!(
        matches!(fetched, Err(ProviderError::Status { status: 500, .. })),
        "{fetched:?}"
    );
}

/// We are asked to stop: we do not ask about the others and do not lose what has been collected.
#[tokio::test]
async fn lithuanian_poll_stops_at_the_limit() {
    let server = Server::start(refusing([0, 0, 0], &["b"], 429)).await;
    let mut provider = network(Source::Lhmt, &server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["lhmt-a"]);
    assert_eq!(server.count("latest"), 2);
}

/// Latvia: whole hours of the period are requested, its end is not included.
#[tokio::test]
async fn latvia_is_asked_for_whole_hours() {
    let server = Server::start(|path: &str| {
        let records = if path.contains("c32c7afd") {
            r#"{"STATION_ID":"A","NAME":"A","WMO_ID":" ","GEOGR1":24.0,"GEOGR2":57.0,"ELEVATION":1}"#
                .to_owned()
        } else {
            let asked = |ago| path.contains(&hour(ago).format("%Y-%m-%dT%H%%3A00%%3A00").to_string());
            assert_eq!([0, 1, 2, 3].map(asked), [false, true, true, false], "{path}");
            format!(
                r#"["A","TDRY","{}",4.5]"#,
                hour(1).format("%Y-%m-%dT%H:%M:%S")
            )
        };
        (
            200,
            format!(r#"{{"result":{{"total":1,"records":[{records}]}}}}"#),
        )
    })
    .await;
    let span = Span::new(hour(2), hour(0)).expect("span");
    let batch = network(Source::Lvgmc, &server).fetch(span).await;
    let batch = batch.expect("fetch");
    assert_eq!(batch.observations[0].metrics.temperature, Some(4.5));
}

/// For an hourly network the interval between measurement times is not a gap, and a break of an
/// hour is not a loss yet.
#[tokio::test]
async fn hourly_networks_have_an_hourly_step() {
    let server = Server::start(|_: &str| (200, String::new())).await;
    for (source, step, window) in [
        (Source::Ipma, 60, 60),
        (Source::Dhmz, 60, 60),
        (Source::Arso, 10, 20),
        (Source::Dmi, 10, 60),
    ] {
        let provider = network(source, &server);
        assert_eq!(provider.step(), TimeDelta::minutes(step), "{source}");
        assert_eq!(
            provider.poll_window(),
            TimeDelta::minutes(window),
            "{source}"
        );
    }
}

/// Czechia: the files were issued at `published` and hold the last ten-minute period of the hour
/// that ended at `end`. The moments are fixed: otherwise a change of the minute in the middle of
/// the test would be a new issue.
fn czechia(
    end: DateTime<Utc>,
    published: DateTime<Utc>,
    codes: &'static [&str],
    refused: &'static [&str],
) -> impl Fn(&str) -> Reply + Send + 'static {
    move |path| {
        let at = end - TimeDelta::minutes(10);
        let table = |header: &str, rows: Vec<String>| {
            let rows = rows.join(",");
            let body =
                format!(r#"{{"data":{{"data":{{"header":"{header}","values":[{rows}]}}}}}}"#);
            (200, body)
        };
        if path.contains("meta1") {
            let row = |c| format!(r#"["{c}","X","{c}",15.0,50.0,300.0,"2000-01-01T00:00:00Z"]"#);
            let header = "WSI,GH_ID,FULL_NAME,GEOGR1,GEOGR2,ELEVATION,BEGIN_DATE";
            return table(header, codes.iter().map(row).collect());
        }
        if path.ends_with("data/") {
            let row = |code| {
                let name = format!("10m-{code}-{}.json", at.format("%Y%m%d"));
                let published = published.format("%d-%b-%Y %H:%M");
                format!("<a href=\"{name}\">{name}</a>   {published}   1000\n")
            };
            return (200, codes.iter().map(row).collect());
        }
        assert!(!path.contains('#'), "the edition is only our cache key");
        let code = path.split("10m-").nth(1).and_then(|p| p.split('-').next());
        let code = code.expect("station file");
        if refused.contains(&code) {
            return (500, String::new());
        }
        let at = at.to_rfc3339_opts(SecondsFormat::Secs, true);
        let row = format!(r#"["{code}","T","{at}",4.5,"",5.0]"#);
        table("STATION,ELEMENT,DT,VAL,FLAG,QUALITY", vec![row])
    }
}

fn chmi(server: &Server) -> Network {
    let config = NetworkConfig {
        window: Duration::from_secs(3 * 3_600),
        ..network_config(Source::Chmi, server)
    };
    Network::new(config).expect("valid config")
}

/// The Czech files are rewritten once an hour: between the issues we do not download them.
#[tokio::test]
async fn czech_files_are_downloaded_once_per_edition() {
    let end = hour(0);
    let old = end - TimeDelta::minutes(58);
    let server = Server::start(czechia(end, old, &["a", "b", "c"], &[])).await;
    let mut provider = chmi(&server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["chmi-a", "chmi-b", "chmi-c"]);
    assert_eq!(server.count("10m-"), 3);

    // The issue of the past hour: a new one may appear at any minute, so we read the list.
    assert!(provider.poll().await.expect("poll").is_empty());
    let requests = std::mem::take(&mut *server.requests.lock().expect("lock"));
    assert!(
        requests.len() == 1 && requests[0].ends_with("data/"),
        "{requests:?}"
    );

    // A new one is out: the files are downloaded again.
    server.respond(czechia(
        end,
        end + TimeDelta::minutes(1),
        &["a", "b", "c"],
        &[],
    ));
    assert!(provider.poll().await.expect("poll").is_empty());
    assert_eq!(server.count("10m-"), 3);
}

/// Stations whose files cannot be downloaded do not stop the network, in the next issue either. If
/// there are many of them, that is a failure of the source.
#[tokio::test]
async fn refused_czech_files_cost_only_their_stations() {
    let end = hour(0);
    let old = end - TimeDelta::minutes(58);
    let server = Server::start(czechia(end, old, &["a", "b", "c"], &["b"])).await;
    let mut provider = chmi(&server);
    for _ in 0..2 {
        let polled = provider.poll().await;
        assert!(
            matches!(polled, Err(ProviderError::Status { status: 500, .. })),
            "{polled:?}"
        );
    }
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["chmi-a", "chmi-c"]);
    // A new issue: there are no more retries because of this station.
    let new = end + TimeDelta::minutes(1);
    server.respond(czechia(end, new, &["a", "b", "c"], &["b"]));
    assert!(provider.poll().await.expect("poll").is_empty());

    server.respond(czechia(end, old, &["a", "b", "c"], &["a", "b", "c"]));
    let mut provider = chmi(&server);
    for _ in 0..4 {
        assert!(provider.poll().await.is_err());
    }
}

/// Belgium: without a condition on time the server does not respond.
#[tokio::test]
async fn belgium_is_asked_for_the_period() {
    let server = Server::start(|path: &str| {
        let body = if path.contains("aws_station") {
            r#"{"features":[{"geometry":{"coordinates":[3.1,50.9]},"properties":{"code":6414,
                "name":"BEITEM","altitude":24.8,"wigos_id":"0-20000-0-06414"}}]}"#
        } else {
            // With a margin for precipitation: fifty minutes before the start.
            assert!(path.contains("CQL_FILTER=timestamp+BETWEEN+2026-12-22T09%3A10%3A00Z+AND+2026-12-22T12%3A00%3A00Z"), "{path}");
            r#"{"numberMatched":2,"features":[
                {"geometry":null,"properties":{"code":6414,"timestamp":"2026-12-22T10:00:00Z","pressure":1010.0}},
                {"geometry":null,"properties":{"code":6414,"timestamp":"2026-12-22T12:00:00Z","pressure":1011.0}}]}"#
        };
        (200, body.to_owned())
    })
    .await;
    let mut provider = network(Source::Rmi, &server);
    let time = |t: &str| format!("2026-12-22T{t}:00Z").parse().expect("time");
    let span = Span::new(time("10:00"), time("12:00")).expect("span");
    let batch = provider.fetch(span).await.expect("fetch");
    // The end of the period is not included.
    assert_eq!(batch.observations.len(), 1);
    assert_eq!(batch.observations[0].observed_at, time("10:00"));
}

/// Austria: the whole network in one request with the list of active stations.
#[tokio::test]
async fn austria_is_asked_for_all_listed_stations() {
    let server = Server::start(|path: &str| {
        let body = if path.contains("metadata") {
            r#"{"stations":[
                {"id":"11035","name":"WIEN","lat":48.2,"lon":16.4,"altitude":198.0,"is_active":true},
                {"id":"11101","name":"BREGENZ","lat":47.5,"lon":9.7,"altitude":424.0,"is_active":true},
                {"id":"11384","name":"CLOSED","lat":47.6,"lon":15.8,"altitude":1318.0,"is_active":false}]}"#
        } else {
            assert!(path.contains("station_ids=11035%2C11101&start=2026-12-22T09%3A10&end=2026-12-22T12%3A00"), "{path}");
            r#"{"timestamps":["2026-12-22T10:00+00:00","2026-12-22T12:00+00:00"],"features":[
                {"properties":{"station":"11035","parameters":{"TL":{"data":[1.0,2.0]}}}},
                {"properties":{"station":"11101","parameters":{"TL":{"data":[null,3.0]}}}}]}"#
        };
        (200, body.to_owned())
    })
    .await;
    let mut provider = network(Source::GeoSphere, &server);
    let time = |t: &str| format!("2026-12-22T{t}:00Z").parse().expect("time");
    let span = Span::new(time("10:00"), time("12:00")).expect("span");
    let batch = provider.fetch(span).await.expect("fetch");
    // The end of the period is not included, and an empty value is not an observation.
    let got: Vec<_> = batch
        .observations
        .iter()
        .map(|o| o.station.as_str())
        .collect();
    assert_eq!(got, ["geosphere-11035"]);
}

/// Austria rejects a request for all stations because of a single one that it no longer has: the
/// directory is reread at once, but only once, as there may be another reason for the refusal.
#[tokio::test]
async fn station_removed_from_the_austrian_list_does_not_stop_the_network() {
    fn austria(stations: &'static [&str], known: &'static [&str]) -> impl Fn(&str) -> Reply + Send {
        move |path| {
            if path.contains("metadata") {
                let row = |id| {
                    format!(
                        r#"{{"id":"{id}","name":"X","lat":48.2,"lon":16.4,"altitude":198.0,"is_active":true}}"#
                    )
                };
                let rows = stations.iter().map(row).collect::<Vec<_>>().join(",");
                return (200, format!(r#"{{"stations":[{rows}]}}"#));
            }
            let asked = path.split("station_ids=").nth(1).expect("list");
            let asked = asked.split('&').next().expect("list");
            if !asked.split("%2C").all(|id| known.contains(&id)) {
                return (
                    400,
                    r#"{"detail":"Station ids are not allowed"}"#.to_owned(),
                );
            }
            let at = (Utc::now() - TimeDelta::minutes(5)).format("%Y-%m-%dT%H:%M+00:00");
            let row = |id| {
                format!(
                    r#"{{"properties":{{"station":"{id}","parameters":{{"TL":{{"data":[1.0]}}}}}}}}"#
                )
            };
            let rows = asked.split("%2C").map(row).collect::<Vec<_>>().join(",");
            (
                200,
                format!(r#"{{"timestamps":["{at}"],"features":[{rows}]}}"#),
            )
        }
    }
    let rejected = |polled: Result<_, ProviderError>| {
        assert!(matches!(
            polled,
            Err(ProviderError::Status { status: 400, .. })
        ));
    };
    let server = Server::start(austria(&["11035", "11101"], &["11035", "11101"])).await;
    let mut provider = network(Source::GeoSphere, &server);
    let batch = provider.poll().await.expect("poll");
    assert_eq!(ids(&batch), ["geosphere-11035", "geosphere-11101"]);

    server.respond(austria(&["11035"], &["11035"]));
    rejected(provider.poll().await);
    provider.poll().await.expect("the list is read again");

    // The directory is not the reason: it is the same, and the request is rejected.
    server.respond(austria(&["11035"], &[]));
    server.requests.lock().expect("lock").clear();
    for _ in 0..4 {
        rejected(provider.poll().await);
    }
    assert_eq!(server.count("metadata"), 1);
}
