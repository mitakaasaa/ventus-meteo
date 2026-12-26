//! What came over MQTT during the run, and which polls have not reached the database yet.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;

use super::broker::Heard;
use super::stamp;

/// The write lag is computed only from values not older than this: the database query looks at the
/// last 15 minutes (cheaper), and it would not find an older row. Older values come from history on
/// the first start (MQTT publishes them too); those of a poll are not older than its window, 12
/// min.
const POLL_AGE: TimeDelta = TimeDelta::minutes(13);

/// A poll that came over MQTT: we wait until the rows of its watched stations appear in the
/// database.
#[derive(Debug)]
pub struct Poll {
    /// When the first message of the poll came.
    pub arrived: DateTime<Utc>,
    /// Stations whose rows from this poll are not in the database yet.
    pub stations: HashSet<String>,
}

/// Everything that accumulates over the run from the broker's messages.
pub struct Received {
    /// `latency.csv`.
    pub latency: BufWriter<File>,
    /// Delay of every new value in `weather/...`.
    pub weather_ms: Vec<f64>,
    /// Delay of every event that has a measurement.
    pub event_ms: Vec<f64>,
    /// Events that came again.
    pub repeats: u64,
    /// Values that weatherd sent again (the snapshot after reconnecting to the broker).
    pub resent: u64,
    last_observed: HashMap<String, DateTime<Utc>>,
    /// Events without repeats.
    pub event_ids: HashSet<Uuid>,
    pub statuses: Vec<String>,
    pub lost: Vec<String>,
    pub subscribed_at: Option<DateTime<Utc>>,
    pub polls: BTreeMap<DateTime<Utc>, Poll>,
    /// weatherd is catching up now: fresh values go to MQTT but not to the database.
    pub catching_up: bool,
}

impl Received {
    pub fn new(latency: BufWriter<File>) -> Self {
        Self {
            latency,
            weather_ms: Vec::new(),
            event_ms: Vec::new(),
            repeats: 0,
            resent: 0,
            last_observed: HashMap::new(),
            event_ids: HashSet::new(),
            statuses: Vec::new(),
            lost: Vec::new(),
            subscribed_at: None,
            polls: BTreeMap::new(),
            // Until `/healthz` answers, we assume that it is catching up: a poll that will never be
            // in the database would spoil the write lag more than a missed one.
            catching_up: true,
        }
    }

    pub fn take(&mut self, message: Heard) -> Result<()> {
        let now = stamp(Utc::now());
        match message {
            Heard::Subscribed => {
                self.subscribed_at.get_or_insert_with(Utc::now);
            }
            Heard::Lost(error) => self.lost.push(format!("{now} {error}")),
            Heard::Weather {
                station,
                observed_at,
                fetched_at,
                arrived,
                retained,
            } => {
                // Retained: only remember it, otherwise the snapshot after weatherd reconnects (it
                // reaches a live subscription without the retain flag) would look like news.
                let repeated = resent(&mut self.last_observed, &station, observed_at);
                if retained {
                    return Ok(());
                }
                if repeated {
                    self.resent += 1;
                    return Ok(());
                }
                let latency_ms = (arrived - fetched_at).num_milliseconds() as f64;
                self.weather_ms.push(latency_ms);
                writeln!(self.latency, "{now},weather,{station},{latency_ms:.0}")?;
                if tracks_write(self.catching_up, observed_at, arrived) {
                    let poll = self.polls.entry(fetched_at).or_insert_with(|| Poll {
                        arrived,
                        stations: HashSet::new(),
                    });
                    poll.stations.insert(station);
                }
            }
            Heard::Event {
                id,
                latency_ms,
                repeated,
                topic,
            } => {
                if repeated {
                    self.repeats += 1;
                    return Ok(());
                }
                self.event_ids.insert(id);
                if let Some(latency_ms) = latency_ms {
                    self.event_ms.push(latency_ms);
                    writeln!(self.latency, "{now},event,{topic},{latency_ms:.0}")?;
                }
            }
            Heard::Status(status) => {
                tracing::info!(status, "weatherd status");
                self.statuses.push(format!("{now} {status}"));
            }
        }
        Ok(())
    }
}

/// Whether to watch for the value to appear in the database. Fresh values of catching up are not
/// written to the database (their rows come with catching up), and values older than [`POLL_AGE`]
/// will not be seen by the database query.
fn tracks_write(catching_up: bool, observed_at: DateTime<Utc>, arrived: DateTime<Utc>) -> bool {
    !catching_up && arrived - observed_at < POLL_AGE
}

/// A value that is not newer than the one already received is a repeat: after its own reconnection
/// to the broker weatherd sends a snapshot, and a live subscription gets it without the retain
/// flag. It is not news and has no delay (hours would have passed since the `fetched_at` of an old
/// value).
fn resent(
    last: &mut HashMap<String, DateTime<Utc>>,
    station: &str,
    observed_at: DateTime<Utc>,
) -> bool {
    match last.get_mut(station) {
        Some(seen) if observed_at <= *seen => true,
        Some(seen) => {
            *seen = observed_at;
            false
        }
        None => {
            last.insert(station.to_owned(), observed_at);
            false
        }
    }
}

/// Polls for which the rows of all watched stations are already in the database (`written` is the
/// last `fetched_at` of a station in the database): removes them from the waiting ones and returns
/// how long each waited (ms), from the arrival of the first message over MQTT to the moment `asked`
/// when the database showed the last of the stations. By the rows of the stations themselves and
/// not by the last `fetched_at` of the whole network: the writer writes a poll in chunks, and the
/// first chunk does not mean that all of it is written. Not less than zero: the database could have
/// written it before the message arrived.
pub fn resolve(
    polls: &mut BTreeMap<DateTime<Utc>, Poll>,
    written: &HashMap<String, DateTime<Utc>>,
    asked: DateTime<Utc>,
) -> Vec<(DateTime<Utc>, f64)> {
    let mut done = Vec::new();
    for (fetched, poll) in polls.iter_mut() {
        poll.stations
            .retain(|station| written.get(station).is_none_or(|t| t < fetched));
        if poll.stations.is_empty() {
            let lag = ((asked - poll.arrived).num_milliseconds() as f64).max(0.0);
            done.push((*fetched, lag));
        }
    }
    for (fetched, _) in &done {
        polls.remove(fetched);
    }
    done
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::testing::at;

    #[test]
    fn polls_are_written_when_all_their_stations_are() {
        let poll = |arrived: &str, stations: &[&str]| Poll {
            arrived: at(arrived),
            stations: stations.iter().map(|s| (*s).to_owned()).collect(),
        };
        let mut polls = BTreeMap::from([
            (
                at("2026-12-18T10:00:00Z"),
                poll("2026-12-18T10:00:01Z", &["a", "b"]),
            ),
            (
                at("2026-12-18T10:01:00Z"),
                poll("2026-12-18T10:01:02Z", &["a"]),
            ),
        ]);
        // The first chunk of the 10:01 poll is written (station a), while the rows of b from the
        // 10:00 poll are not.
        let written = HashMap::from([("a".to_owned(), at("2026-12-18T10:01:00Z"))]);
        let done = resolve(&mut polls, &written, at("2026-12-18T10:01:05Z"));
        assert_eq!(done, [(at("2026-12-18T10:01:00Z"), 3_000.0)]);
        assert_eq!(polls.len(), 1, "10:00 still waits for b");

        let written = HashMap::from([
            ("a".to_owned(), at("2026-12-18T10:01:00Z")),
            ("b".to_owned(), at("2026-12-18T10:00:00Z")),
        ]);
        let done = resolve(&mut polls, &written, at("2026-12-18T10:01:15Z"));
        assert_eq!(done, [(at("2026-12-18T10:00:00Z"), 74_000.0)]);
        assert!(polls.is_empty());
    }

    #[test]
    fn database_ahead_of_mqtt_is_no_lag() {
        let mut polls = BTreeMap::from([(
            at("2026-12-18T10:00:00Z"),
            Poll {
                arrived: at("2026-12-18T10:00:02Z"),
                stations: HashSet::from(["a".to_owned()]),
            },
        )]);
        let written = HashMap::from([("a".to_owned(), at("2026-12-18T10:00:00Z"))]);
        let done = resolve(&mut polls, &written, at("2026-12-18T10:00:01Z"));
        assert_eq!(done, [(at("2026-12-18T10:00:00Z"), 0.0)]);
    }

    #[test]
    fn only_recent_live_values_are_followed_to_the_database() {
        let arrived = at("2026-12-18T21:38:14Z");
        assert!(tracks_write(
            false,
            arrived - TimeDelta::minutes(12),
            arrived
        ));
        assert!(!tracks_write(true, arrived, arrived), "catching up");
        // History of the first start: an hourly report for 21:00 that came over MQTT at 21:38.
        assert!(!tracks_write(false, at("2026-12-18T21:00:00Z"), arrived));
    }

    #[test]
    fn snapshot_repeats_are_not_news() {
        let mut last = HashMap::new();
        let t = at("2026-12-18T10:00:00Z");
        assert!(!resent(&mut last, "a", t), "the first value");
        assert!(resent(&mut last, "a", t), "the same again");
        assert!(
            resent(&mut last, "a", t - TimeDelta::minutes(1)),
            "an older one"
        );
        assert!(!resent(&mut last, "a", t + TimeDelta::minutes(1)));
        assert!(!resent(&mut last, "b", t), "another station");
    }
}
