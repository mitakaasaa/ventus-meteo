//! Output of the run: lines of `samples.csv` and the report `summary.md`.

use std::fmt::{Display, Write as _};
use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{SecondsFormat, Utc};

use super::database::EventCheck;
use super::received::Received;
use super::{DB_WRITES_EVERY, EVENTS_SETTLE, Options, SAMPLE_EVERY};
use crate::stats::{self, Summary};

/// A sample every 5 s; the database fields every 10 and 30 s.
#[derive(Debug, Default)]
pub struct Row {
    pub cpu_pct: Option<f64>,
    pub rss_mb: Option<f64>,
    pub hwm_mb: Option<f64>,
    pub threads: Option<u64>,
    pub healthz: Option<u16>,
    /// For a failed request too: a timeout is a response time as well.
    pub healthz_ms: Option<f64>,
    pub catching_up: Option<bool>,
    pub db_size_mb: Option<f64>,
    /// Now minus the last `observed_at` in the database.
    pub observed_lag_s: Option<f64>,
    /// The database has not a single observation over 15 minutes (it was asked, but there is
    /// nothing).
    pub no_recent_data: bool,
    /// The longest wait for a write among the polls that had reached the database by this sample.
    pub write_lag_s: Option<f64>,
    pub db_events: Option<i64>,
}

/// Columns of `samples.csv`, in the order of [`write_row`].
pub const SAMPLES_HEADER: &str = "time,elapsed_s,cpu_pct,rss_mb,hwm_mb,threads,healthz,healthz_ms,\
     catching_up,db_size_mb,observed_lag_s,write_lag_s,db_events,mqtt_events,mqtt_weather";

pub fn write_row(
    out: &mut impl Write,
    started: Instant,
    row: &Row,
    events: usize,
    weather: usize,
) -> Result<()> {
    fn opt<T: Display>(v: Option<T>) -> String {
        v.map(|v| v.to_string()).unwrap_or_default()
    }
    writeln!(
        out,
        "{},{:.0},{},{},{},{},{},{},{},{},{},{},{},{events},{weather}",
        Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        started.elapsed().as_secs_f64(),
        f1(row.cpu_pct),
        f1(row.rss_mb),
        f1(row.hwm_mb),
        opt(row.threads),
        opt(row.healthz),
        f1(row.healthz_ms),
        opt(row.catching_up),
        f1(row.db_size_mb),
        f1(row.observed_lag_s),
        f1(row.write_lag_s),
        opt(row.db_events),
    )?;
    Ok(())
}

/// Everything `summary.md` is made of.
pub struct Report<'a> {
    pub options: &'a Options,
    pub elapsed: Duration,
    pub rows: &'a [Row],
    /// Mean over the run: all CPU time between the first and the last sample.
    pub weatherd_cpu: Option<f64>,
    /// The observer itself: it runs on the same machine.
    pub own_cpu: Option<f64>,
    pub weather: Option<Summary>,
    pub events: Option<Summary>,
    /// From the arrival of a poll over MQTT until the rows of all its watched stations appear in
    /// the database.
    pub writes: Option<Summary>,
    pub received: &'a Received,
    /// Polls that came over MQTT more than a minute ago and were never found in the database.
    pub unwritten: usize,
    /// `None`: there was no subscription or database.
    pub event_check: Option<EventCheck>,
}

impl Report<'_> {
    pub fn to_markdown(&self) -> String {
        let mut md = String::new();
        let _ = writeln!(md, "# loadtest observe: pid {}\n", self.options.pid);
        let _ = writeln!(
            md,
            "Run of {:.0} s, {} samples (every {} s), {} stations in the network, {} watched.\n",
            self.elapsed.as_secs_f64(),
            self.rows.len(),
            SAMPLE_EVERY.as_secs(),
            self.options.stations,
            self.options.watch.min(self.options.stations),
        );
        let _ = writeln!(md, "| What | Value |\n|---|---|");
        self.add_samples(&mut md);
        self.add_messages(&mut md);
        self.add_delays(&mut md);
        self.add_broker_log(&mut md);
        md
    }

    /// Lines of the table made of the samples: the process, `/healthz`, the database.
    fn add_samples(&self, md: &mut String) {
        let rows = self.rows;
        let column =
            |f: fn(&Row) -> Option<f64>| -> Vec<f64> { rows.iter().filter_map(f).collect() };
        let percentiles =
            |f: fn(&Row) -> Option<f64>| -> String { triple(stats::summarize(&mut column(f))) };
        let count = |f: fn(&Row) -> bool| -> usize { rows.iter().filter(|r| f(r)).count() };

        let rss_max = column(|r| r.rss_mb).into_iter().reduce(f64::max);
        let hwm = rows.iter().rev().find_map(|r| r.hwm_mb);
        let threads = rows.iter().filter_map(|r| r.threads).max();
        let unhealthy = count(|r| r.healthz != Some(200));
        let catching_up = count(|r| r.catching_up == Some(true));
        let without_data = count(|r| r.no_recent_data);
        let first_size = rows.iter().find_map(|r| r.db_size_mb);
        let last_size = rows.iter().rev().find_map(|r| r.db_size_mb);

        table_line(
            md,
            "CPU, % of one core: mean over the run / p50 / p99 / max by samples",
            format!("{} / {}", f1(self.weatherd_cpu), percentiles(|r| r.cpu_pct)),
        );
        table_line(md, "CPU of observe itself, % of a core", f1(self.own_cpu));
        table_line(md, "RSS max, MB", f1(rss_max));
        table_line(md, "Peak RSS (VmHWM), MB", f1(hwm));
        table_line(
            md,
            "Threads, max",
            threads.map_or_else(String::new, |t| t.to_string()),
        );
        table_line(
            md,
            "`/healthz` not 200 (or no response), samples",
            format!("{unhealthy} of {}", rows.len()),
        );
        table_line(md, "`/healthz` with `catching_up`, samples", catching_up);
        table_line(
            md,
            "`/healthz`, ms (failed ones too): p50 / p99 / max",
            percentiles(|r| r.healthz_ms),
        );
        table_line(
            md,
            "Database size, MB: start → end",
            format!("{} → {}", f1(first_size), f1(last_size)),
        );
        table_line(
            md,
            "Database freshness (now − the last `observed_at`), s: p50 / p99 / max",
            percentiles(|r| r.observed_lag_s),
        );
        table_line(
            md,
            "Samples when the database had no observations over 15 min",
            without_data,
        );
    }

    /// Lines of the same table made of the messages: how many came and what the database has.
    fn add_messages(&self, md: &mut String) {
        let received = self.received;
        table_line(
            md,
            "Polls that came over MQTT and were not found in the database after a minute",
            self.unwritten,
        );
        table_line(
            md,
            "Events over MQTT: unique / repeats",
            format!("{} / {}", received.event_ids.len(), received.repeats),
        );
        match &self.event_check {
            Some(c) => {
                table_line(
                    md,
                    &format!(
                        "Events created from the first subscription to the end (without the last {} s): \
                         MQTT / database / only in MQTT / only in the database",
                        EVENTS_SETTLE.num_seconds()
                    ),
                    format!("{} / {} / {} / {}", c.mqtt, c.db, c.only_mqtt, c.only_db),
                );
                table_line(
                    md,
                    "Last transition of a pair over the same period: pairs / missing in MQTT (only it \
                     is sent from catching up)",
                    format!("{} / {}", c.pairs, c.last_only_db),
                );
            }
            None => table_line(
                md,
                "Events compared with the database",
                "there was no subscription or database",
            ),
        }
        table_line(
            md,
            "Temperature in `weather/...`: new values / repeats (a snapshot, or another \
             metric changed)",
            format!("{} / {}", received.weather_ms.len(), received.resent),
        );
    }

    fn add_delays(&self, md: &mut String) {
        let _ = writeln!(
            md,
            "\nDelays, ms: over MQTT, from `fetched_at` to the arrival; writing, from the arrival of a poll \
             over MQTT until the rows of all its watched stations appear in the database (accurate to {} s, without \
             fresh values of catching up):\n",
            SAMPLE_EVERY.as_secs() * u64::from(DB_WRITES_EVERY)
        );
        let _ = writeln!(
            md,
            "| What | Count | p50 | p99 | max |\n|---|---|---|---|---|"
        );
        for (name, summary) in [
            ("weather/... (temperature)", self.weather),
            ("events (with a measurement)", self.events),
            ("writing a poll to the database", self.writes),
        ] {
            match summary {
                Some(s) => {
                    let _ = writeln!(
                        md,
                        "| {name} | {} | {:.0} | {:.0} | {:.0} |",
                        s.count, s.p50, s.p99, s.max
                    );
                }
                None => {
                    let _ = writeln!(md, "| {name} | 0 | | | |");
                }
            }
        }
    }

    fn add_broker_log(&self, md: &mut String) {
        let Received { statuses, lost, .. } = self.received;
        if !statuses.is_empty() {
            let _ = writeln!(md, "\n`status/+`:\n");
            for status in statuses {
                let _ = writeln!(md, "- {status}");
            }
        }
        if !lost.is_empty() {
            let _ = writeln!(
                md,
                "\nThe observer lost its connection to the broker ({} times): messages of that time may not \
                 have reached the observer, which says nothing about consumers:\n",
                lost.len()
            );
            for line in lost.iter().take(20) {
                let _ = writeln!(md, "- {line}");
            }
        }
    }
}

/// A line of the table "What | Value".
fn table_line(md: &mut String, what: &str, value: impl Display) {
    let _ = writeln!(md, "| {what} | {value} |");
}

fn f1(v: Option<f64>) -> String {
    v.map(|v| format!("{v:.1}")).unwrap_or_default()
}

/// "p50 / p99 / max".
fn triple(summary: Option<Summary>) -> String {
    summary.map_or_else(String::new, |s| {
        format!("{:.1} / {:.1} / {:.1}", s.p50, s.p99, s.max)
    })
}
