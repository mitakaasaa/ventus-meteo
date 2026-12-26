//! Listening to the broker: subscriptions and what each message means.

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Timelike, Utc};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS, SubscribeFilter};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::Options;

/// Subscriptions in one SUBSCRIBE: the client's request queue is 1024, while there can be thousands
/// of subscriptions.
const FILTERS_PER_SUBSCRIBE: usize = 100;

/// What the broker listener reports.
#[derive(Debug)]
pub enum Heard {
    /// The broker confirmed the subscription (the first one after connecting).
    Subscribed,
    /// The connection to the broker was lost: the observer may have missed what happened in the
    /// meantime.
    Lost(String),
    Weather {
        station: String,
        observed_at: DateTime<Utc>,
        fetched_at: DateTime<Utc>,
        arrived: DateTime<Utc>,
        /// Retained on subscription: not news, but the value is already known.
        retained: bool,
    },
    Event {
        id: Uuid,
        /// `rule_disabled` has no measurement: there is nothing to count the delay from.
        latency_ms: Option<f64>,
        /// This `id` has already come (QoS 1 delivers repeats too).
        repeated: bool,
        topic: String,
    },
    Status(String),
}

/// Connection of the observer. The client id is its own and does not kick out the service. The
/// session is persistent: the broker delivers events (QoS 1) of a short break in the observer's
/// connection after it reconnects.
pub fn connection(options: &Options) -> MqttOptions {
    let id = format!("loadtest-observe-{}", std::process::id());
    let mut mqtt = MqttOptions::new(id, options.mqtt_host.clone(), options.mqtt_port);
    mqtt.set_keep_alive(Duration::from_secs(30));
    mqtt.set_max_packet_size(1 << 20, 1 << 20);
    mqtt.set_clean_session(false);
    mqtt.set_credentials(options.mqtt_user.clone(), options.mqtt_password.clone());
    mqtt
}

/// Listens to the broker until cancelled.
pub async fn listen(
    options: MqttOptions,
    stations: Vec<String>,
    heard: mpsc::UnboundedSender<Heard>,
) {
    let (client, mut eventloop) = AsyncClient::new(options, 1024);
    let mut filters = vec![
        SubscribeFilter::new("events/#".to_owned(), QoS::AtLeastOnce),
        SubscribeFilter::new("users/+/events/#".to_owned(), QoS::AtLeastOnce),
        // The name of the service is set by `WEATHERD_MQTT_CLIENT_ID`; it is the only one at the
        // test broker.
        SubscribeFilter::new("status/+".to_owned(), QoS::AtLeastOnce),
    ];
    filters.extend(
        stations
            .iter()
            .map(|s| SubscribeFilter::new(format!("weather/{s}"), QoS::AtMostOnce)),
    );
    let mut seen: HashSet<Uuid> = HashSet::new();
    let mut acked = false;
    loop {
        let sent = match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                acked = false;
                // Subscribes after every connection: the broker may have lost the session.
                for chunk in filters.chunks(FILTERS_PER_SUBSCRIBE) {
                    if let Err(error) = client.subscribe_many(chunk.iter().cloned()).await {
                        tracing::warn!(%error, "cannot subscribe");
                    }
                }
                true
            }
            Ok(Event::Incoming(Packet::SubAck(_))) if !acked => {
                acked = true;
                heard.send(Heard::Subscribed).is_ok()
            }
            Ok(Event::Incoming(Packet::Publish(publish))) => {
                let arrived = Utc::now();
                let message = heard_from(
                    &publish.topic,
                    &publish.payload,
                    publish.retain,
                    arrived,
                    &mut seen,
                );
                message.is_none_or(|message| heard.send(message).is_ok())
            }
            Ok(_) => true,
            Err(error) => {
                tracing::warn!(%error, "mqtt connection lost, reconnecting");
                let sent = heard.send(Heard::Lost(error.to_string())).is_ok();
                tokio::time::sleep(Duration::from_secs(1)).await;
                sent
            }
        };
        if !sent {
            return;
        }
    }
}

/// What a message means. Retained on subscription is not news, no delay is computed from it (for
/// `weather/...` it only tells the value that is already known).
fn heard_from(
    topic: &str,
    payload: &[u8],
    retained: bool,
    arrived: DateTime<Utc>,
    seen: &mut HashSet<Uuid>,
) -> Option<Heard> {
    if topic.starts_with("status/") {
        let status = String::from_utf8_lossy(payload);
        return Some(Heard::Status(format!("{topic} {status}")));
    }
    let json: serde_json::Value = serde_json::from_slice(payload).ok()?;
    let time = |field: &serde_json::Value| -> Option<DateTime<Utc>> {
        let t = DateTime::parse_from_rfc3339(field.as_str()?).ok()?;
        Some(t.with_timezone(&Utc))
    };
    if topic.starts_with("weather/") {
        // A message has all metrics of a station; we watch one of them: each has its own time.
        let temperature = &json["metrics"]["temperature"];
        // The database has microseconds, the payload nanoseconds: otherwise a poll in the database
        // would be "earlier" than itself.
        let fetched_at = time(&temperature["fetched_at"])?;
        let fetched_at = fetched_at
            .with_nanosecond(fetched_at.nanosecond() / 1000 * 1000)
            .unwrap_or(fetched_at);
        return Some(Heard::Weather {
            station: json["station"].as_str()?.to_owned(),
            observed_at: time(&temperature["observed_at"])?,
            fetched_at,
            arrived,
            retained,
        });
    }
    if retained {
        return None;
    }
    // events/... and users/<name>/events/...
    let id: Uuid = json["id"].as_str()?.parse().ok()?;
    let repeated = !seen.insert(id);
    let latency_ms =
        time(&json["data"]["fetched_at"]).map(|t| (arrived - t).num_milliseconds() as f64);
    Some(Heard::Event {
        id,
        latency_ms,
        repeated,
        topic: topic.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::testing::at;

    #[test]
    fn messages_are_read_with_the_database_precision() {
        let arrived = at("2026-12-18T10:00:02.500Z");
        let mut seen = HashSet::new();
        let weather = br#"{"station":"syn-1","metrics":{
            "pressure_msl":{"observed_at":"2026-12-18T09:00:00Z","fetched_at":"2026-12-18T09:01:00Z"},
            "temperature":{"observed_at":"2026-12-18T09:59:00Z",
                "fetched_at":"2026-12-18T10:00:00.123456789Z"}}}"#;
        match heard_from("weather/syn-1", weather, false, arrived, &mut seen) {
            Some(Heard::Weather {
                station,
                observed_at,
                fetched_at,
                arrived: at_arrival,
                retained: false,
            }) => {
                assert_eq!(station, "syn-1");
                assert_eq!(observed_at, at("2026-12-18T09:59:00Z"));
                assert_eq!(
                    fetched_at,
                    at("2026-12-18T10:00:00.123456Z"),
                    "as in the database"
                );
                assert_eq!(at_arrival, arrived);
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            heard_from("weather/syn-1", weather, true, arrived, &mut seen),
            Some(Heard::Weather { retained: true, .. })
        ));
        assert!(heard_from("events/syn-1/frost", b"{}", true, arrived, &mut seen).is_none());

        let event = br#"{"id":"019b3a52-0000-7000-8000-000000000001",
            "data":{"fetched_at":"2026-12-18T10:00:01Z"}}"#;
        let first = heard_from("events/syn-1/frost", event, false, arrived, &mut seen);
        assert!(
            matches!(first, Some(Heard::Event { repeated: false, latency_ms: Some(ms), .. }) if ms == 1500.0)
        );
        let again = heard_from(
            "users/load1/events/syn-1/load1-r00",
            event,
            false,
            arrived,
            &mut seen,
        );
        assert!(matches!(again, Some(Heard::Event { repeated: true, .. })));

        let closed = br#"{"id":"019b3a52-0000-7000-8000-000000000002","data":{"fetched_at":null}}"#;
        let closed = heard_from("events/syn-1/frost", closed, false, arrived, &mut seen);
        assert!(matches!(
            closed,
            Some(Heard::Event {
                latency_ms: None,
                ..
            })
        ));

        assert!(matches!(
            heard_from("status/weatherd-load", b"online", true, arrived, &mut seen),
            Some(Heard::Status(s)) if s == "status/weatherd-load online"
        ));
        assert!(heard_from("weather/syn-1", b"not json", false, arrived, &mut seen).is_none());
    }
}
