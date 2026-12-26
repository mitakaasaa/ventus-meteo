//! LHMT (Lithuania): hourly values, a request per station, `https://api.meteo.lt/v1/`.
//!
//! The limit is 180 requests a minute and 20,000 a day, exceeding it gets the address blocked. So
//! requests go one at a time with a pause, and a poll asks only about the stations that do not have
//! the last hour yet. Time is UTC. The archive is by day.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::time::Instant;
use ventus_core::{Metric, Source, StationId, StationInfo};

use super::readings::{Station, number};
use super::{Http, Readings, station_codes};
use crate::{ProviderError, Span};

/// Pause between the starts of requests: 150 a minute.
const PACE: Duration = Duration::from_millis(400);
/// Usually values come within the first 10 minutes of an hour. If they are this late, it is not an
/// ordinary hour, and asking on every poll is no longer possible: we would exceed the daily limit.
const EXPECTED_WITHIN: TimeDelta = TimeDelta::minutes(20);
/// How often to ask about a station that is late or silent.
const LATE_PAUSE: Duration = Duration::from_secs(600);
/// This many failures in a row are the source and not the stations: we do not ask about the others.
const MAX_FAILURES_IN_A_ROW: usize = 3;
/// Without this many stations the past counts as collected: waiting for them would mean stopping
/// the whole network.
const MAX_REFUSED_STATIONS: usize = 2;

/// What is known about a station from previous polls.
#[derive(Debug, Clone, Copy)]
struct Seen {
    latest: Option<DateTime<Utc>>,
    asked: Instant,
}

#[derive(Debug, Default)]
pub(super) struct Turns {
    seen: HashMap<String, Seen>,
    last_request: Option<Instant>,
}

impl Turns {
    /// Measurements for `span`; a period that reaches into the future is a poll.
    pub async fn read(
        &mut self,
        http: &Http,
        stations: &HashMap<StationId, StationInfo>,
        span: Span,
    ) -> Result<Readings, ProviderError> {
        let codes = station_codes(Source::Lhmt, stations);
        let now = Utc::now();
        if span.to > now {
            self.poll(http, codes, now).await
        } else {
            self.archive(http, codes, span).await
        }
    }

    async fn poll(
        &mut self,
        http: &Http,
        codes: Vec<&str>,
        now: DateTime<Utc>,
    ) -> Result<Readings, ProviderError> {
        let mut readings = Readings::new(Source::Lhmt);
        let (mut due, others): (Vec<_>, Vec<_>) =
            codes.into_iter().partition(|code| self.is_due(code, now));
        // One that went silent is not awaited: if the whole network is down, that is "no data".
        let waiting = others.iter().filter(|code| !self.is_behind(code, now, 1));
        readings.pending = waiting.count();
        // Those not asked about for the longest come first: if the poll is interrupted, the next
        // one begins with the rest.
        due.sort_by_key(|code| self.seen.get(*code).map(|seen| seen.asked));

        let mut answered = 0;
        let mut failures = Failures::default();
        for code in due {
            let answer = self.request(http, code, "latest").await;
            let mut latest = self.seen.get(code).and_then(|seen| seen.latest);
            let stop = match answer {
                Ok(part) => {
                    answered += 1;
                    failures.in_a_row = 0;
                    latest = part.latest(now).max(latest);
                    readings.merge(part);
                    false
                }
                Err(error) => failures.add(code, error),
            };
            let asked = Instant::now();
            self.seen.insert(code.to_owned(), Seen { latest, asked });
            if stop {
                break;
            }
        }
        match failures.last {
            None => Ok(readings),
            // The others already have the last hour: the station is the problem and not the source.
            Some(error) if answered > 0 || readings.pending > 0 => {
                tracing::warn!(provider = "lhmt", answered, %error, "some stations did not answer");
                Ok(readings)
            }
            Some(error) => Err(error),
        }
    }

    /// Whether it is time to ask about the station: it has not sent the last hour yet.
    fn is_due(&self, code: &str, now: DateTime<Utc>) -> bool {
        let Some(seen) = self.seen.get(code) else {
            return true;
        };
        let late = now - start_of_hour(now) > EXPECTED_WITHIN || self.is_behind(code, now, 1);
        self.is_behind(code, now, 0) && (!late || seen.asked.elapsed() >= LATE_PAUSE)
    }

    /// Whether the station has neither the last hour nor the `hours` before it.
    fn is_behind(&self, code: &str, now: DateTime<Utc>, hours: i64) -> bool {
        let expected = start_of_hour(now) - TimeDelta::hours(hours);
        let latest = self.seen.get(code).and_then(|seen| seen.latest);
        latest.is_none_or(|latest| latest < expected)
    }

    /// The past. A station that did not respond on the second attempt either is skipped if there
    /// are few of those: its hours will be lost, but that is no reason to stop the whole network.
    async fn archive(
        &mut self,
        http: &Http,
        codes: Vec<&str>,
        span: Span,
    ) -> Result<Readings, ProviderError> {
        let mut readings = Readings::new(Source::Lhmt);
        // The end of the period is not included.
        let last = (span.to - TimeDelta::milliseconds(1)).date_naive();
        let days = span.from.date_naive().iter_days();
        let days: Vec<_> = days
            .take_while(|day| *day <= last)
            .map(|day| day.to_string())
            .collect();
        let total = codes.len();
        let mut left = codes;
        let mut failures = Failures::default();
        for _attempt in 0..2 {
            let mut refused = Vec::new();
            for code in left {
                match self.station_archive(http, code, &days).await {
                    Ok(part) => {
                        failures.in_a_row = 0;
                        readings.merge(part);
                    }
                    Err(error) => {
                        refused.push(code);
                        if failures.add(code, error) {
                            return Err(failures.into_error());
                        }
                    }
                }
            }
            left = refused;
        }
        if left.len() > MAX_REFUSED_STATIONS || (left.len() == total && total > 0) {
            return Err(failures.into_error());
        }
        for station in left {
            tracing::warn!(
                provider = "lhmt",
                station,
                from = %span.from,
                to = %span.to,
                "station skipped: its history for this period is not collected"
            );
        }
        Ok(readings)
    }

    async fn station_archive(
        &mut self,
        http: &Http,
        code: &str,
        days: &[String],
    ) -> Result<Readings, ProviderError> {
        let mut readings = Readings::new(Source::Lhmt);
        for day in days {
            match self.request(http, code, day).await {
                Ok(part) => readings.merge(part),
                // The station has nothing for this day.
                Err(ProviderError::Status { status: 404, .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(readings)
    }

    async fn request(
        &mut self,
        http: &Http,
        code: &str,
        period: &str,
    ) -> Result<Readings, ProviderError> {
        if let Some(last) = self.last_request {
            tokio::time::sleep_until(last + PACE).await;
        }
        self.last_request = Some(Instant::now());
        let url = http.url(&format!("v1/stations/{code}/observations/{period}"))?;
        Ok(parse(&http.get(url).await?)?)
    }
}

/// Failures of one round over the stations.
#[derive(Default)]
struct Failures {
    in_a_row: usize,
    last: Option<ProviderError>,
}

impl Failures {
    /// `true`: there is no point in asking further, the source is unavailable or asks us to stop.
    fn add(&mut self, station: &str, error: ProviderError) -> bool {
        tracing::debug!(provider = "lhmt", station, %error, "station did not answer");
        self.in_a_row += 1;
        let refused = matches!(error, ProviderError::Status { status: 429, .. });
        self.last = Some(error);
        refused || self.in_a_row >= MAX_FAILURES_IN_A_ROW
    }

    fn into_error(self) -> ProviderError {
        self.last.unwrap_or(ProviderError::NoData)
    }
}

fn start_of_hour(now: DateTime<Utc>) -> DateTime<Utc> {
    let since = now.timestamp().rem_euclid(3_600);
    let nanos = now.timestamp_subsec_nanos();
    now - TimeDelta::seconds(since) - TimeDelta::nanoseconds(nanos.into())
}

pub(super) async fn stations(http: &Http) -> Result<Vec<StationInfo>, ProviderError> {
    Ok(parse_stations(&http.get(http.url("v1/stations")?).await?)?)
}

#[derive(Deserialize)]
struct Answer<'a> {
    station: StationRecord,
    #[serde(borrow)]
    observations: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
struct StationRecord {
    code: String,
    name: String,
    coordinates: Coordinates,
}

#[derive(Deserialize)]
struct Coordinates {
    latitude: f64,
    longitude: f64,
}

/// Half of the stations have only temperature, humidity and precipitation, the rest is `null`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Values {
    observation_time_utc: String,
    #[serde(default, deserialize_with = "number")]
    air_temperature: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    relative_humidity: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    wind_speed: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    wind_direction: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    sea_level_pressure: Option<f64>,
    #[serde(default, deserialize_with = "number")]
    precipitation: Option<f64>,
}

/// The response about one station.
pub fn parse(body: &[u8]) -> Result<Readings, serde_json::Error> {
    let answer: Answer<'_> = serde_json::from_slice(body)?;
    let mut readings = Readings::new(Source::Lhmt);
    let Some(station) = readings.listed(&answer.station.code) else {
        return Ok(readings);
    };
    for values in answer.observations {
        let values = serde_json::from_str::<Values>(values.get()).ok();
        let values = values.and_then(|v| {
            let time = &v.observation_time_utc;
            let time = NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S").ok()?;
            Some((time.and_utc(), v))
        });
        let Some((at, values)) = values else {
            readings.malformed += 1;
            continue;
        };
        for (metric, value, unit) in [
            (Metric::Temperature, values.air_temperature, "°C"),
            (Metric::RelativeHumidity, values.relative_humidity, "%"),
            (Metric::WindSpeed, values.wind_speed, "m/s"),
            (Metric::WindDirection, values.wind_direction, "°"),
            (Metric::PressureMsl, values.sea_level_pressure, "hPa"),
            (Metric::Precipitation1h, values.precipitation, "mm"),
        ] {
            if let Some(value) = value {
                readings.set(&station, at, metric, value, unit);
            }
        }
    }
    Ok(readings)
}

pub fn parse_stations(body: &[u8]) -> Result<Vec<StationInfo>, serde_json::Error> {
    let records: Vec<&RawValue> = serde_json::from_slice(body)?;
    let stations = records.into_iter().filter_map(|record| {
        let record: StationRecord = serde_json::from_str(record.get()).ok()?;
        let station = Station {
            code: &record.code,
            name: &record.name,
            lat: record.coordinates.latitude,
            lon: record.coordinates.longitude,
            ..Station::default()
        };
        station.info(Source::Lhmt)
    });
    Ok(stations.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn asks_only_for_what_is_missing() {
        let utc = |s: &str| s.parse::<DateTime<Utc>>().expect("valid time");
        let mut turns = Turns::default();
        let early = utc("2026-12-23T16:12:30.5Z");
        assert!(turns.is_due("new", early), "never asked");

        let codes = ["fresh", "late", "silent", "empty"];
        let latest = [Some(16), Some(15), Some(14), None];
        for (code, hour) in codes.into_iter().zip(latest) {
            let latest = hour.map(|hour| utc(&format!("2026-12-23T{hour}:00:00Z")));
            let asked = Instant::now();
            turns.seen.insert(code.to_owned(), Seen { latest, asked });
        }
        let due = |turns: &Turns, now| codes.map(|code| turns.is_due(code, now));
        // Values are later than usual: we ask less often.
        let later = utc("2026-12-23T16:25:00Z");
        tokio::time::advance(Duration::from_secs(120)).await;
        assert_eq!(due(&turns, early), [false, true, false, false]);
        assert_eq!(due(&turns, later), [false; 4]);
        tokio::time::advance(LATE_PAUSE).await;
        assert_eq!(due(&turns, early), [false, true, true, true]);
        assert_eq!(due(&turns, later), [false, true, true, true]);
    }
}
