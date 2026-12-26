//! `loadtest api`: load on the REST API with a mix of requests like that of consumers.
//!
//! `--concurrency` clients send requests one after another, without pauses. The mix follows the
//! weights [`MIX`]: mostly current values of one station and of a hundred stations, less often
//! history and events (with a user's key and the cursor `after`, as when catching up after a
//! break), now and then a page of 1,000 stations (`/v1/current?limit=1000`, from a random place)
//! and a walk over the whole network in such pages (the same amount of data that `/v1/current`
//! without parameters used to return, for comparison; the report has the time of the whole walk).
//! The result is `api.csv` (every request) and `api.md` (p50/p99/errors for each kind).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use chrono::{SecondsFormat, Utc};

use crate::args::{self, Args};
use crate::{proc, stats};

/// Kinds of requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    CurrentOne,
    CurrentHundred,
    CurrentPage,
    CurrentWalk,
    HistoryRaw,
    History1h,
    Events,
}

/// Weights of the mix, 100 in total.
pub const MIX: [(Kind, u32); 7] = [
    (Kind::CurrentOne, 39),
    (Kind::CurrentHundred, 20),
    (Kind::CurrentPage, 1),
    (Kind::CurrentWalk, 1),
    (Kind::HistoryRaw, 15),
    (Kind::History1h, 15),
    (Kind::Events, 9),
];

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::CurrentOne => "GET /v1/current/{s}",
            Self::CurrentHundred => "GET /v1/current?stations= (100)",
            Self::CurrentPage => "GET /v1/current?limit=1000&after=",
            Self::CurrentWalk => "GET /v1/current whole network in pages of 1000",
            Self::HistoryRaw => "GET /v1/history/{s} raw 24 h",
            Self::History1h => "GET /v1/history/{s} 1h 7 days",
            Self::Events => "GET /v1/events?after= (with a key)",
        }
    }
}

#[derive(Debug)]
pub struct Options {
    pub base_url: String,
    pub duration: Duration,
    pub concurrency: u32,
    pub stations: u32,
    pub keys: PathBuf,
    pub out: PathBuf,
}

impl Options {
    pub fn from_args(mut args: Args) -> Result<Self> {
        let options = Self {
            base_url: args.get_or("base-url", args::BASE_URL.to_owned())?,
            duration: args.duration("duration")?,
            concurrency: args.get_or("concurrency", 8)?,
            stations: args.get_or("stations", 10_000)?,
            keys: args.get_or("keys", PathBuf::from(args::KEYS_FILE))?,
            out: args.get_or("out", PathBuf::from(args::OUT_DIR))?,
        };
        ensure!(options.concurrency > 0, "--concurrency must be positive");
        ensure!(options.stations > 0, "--stations must be positive");
        args.finish()?;
        Ok(options)
    }
}

/// One request.
#[derive(Debug, Clone, Copy)]
struct Done {
    /// Since the start of the run, s.
    at: f64,
    kind: Kind,
    /// `None`: no response (connection, timeout).
    status: Option<u16>,
    ms: f64,
    bytes: usize,
}

pub async fn run(options: Options) -> Result<()> {
    args::refuse_overwrite(&options.out, &["api.csv", "api.md"])?;
    std::fs::create_dir_all(&options.out)?;
    let users = read_keys(&options.keys)?;
    let own_first = proc::sample(std::process::id())?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let started = Instant::now();
    let deadline = started + options.duration;
    let mut workers = tokio::task::JoinSet::new();
    for n in 0..options.concurrency {
        let worker = Worker {
            http: http.clone(),
            base_url: options.base_url.clone(),
            stations: options.stations,
            users: users.clone(),
            cursors: HashMap::new(),
            random: Random(u64::from(n) + 1),
        };
        workers.spawn(worker.run(started, deadline));
    }
    let mut done = Vec::new();
    while let Some(result) = workers.join_next().await {
        done.extend(result.context("api worker failed")?);
    }
    done.sort_by(|a, b| a.at.total_cmp(&b.at));

    write_csv(&options.out.join("api.csv"), &done)?;
    let own = proc::sample(std::process::id())?;
    // `--duration` is at least a second, so there is always a value.
    let own_cpu = proc::cpu_pct(&own_first, &own, started.elapsed()).unwrap_or_default();
    let report = report(&options, started.elapsed(), &done, own_cpu);
    std::fs::write(options.out.join("api.md"), &report)?;
    write!(std::io::stdout(), "{report}")?;
    Ok(())
}

fn write_csv(path: &Path, done: &[Done]) -> Result<()> {
    let mut csv = BufWriter::new(File::create(path)?);
    writeln!(csv, "at_s,kind,status,ms,bytes")?;
    for d in done {
        let status = d.status.map_or_else(String::new, |s| s.to_string());
        writeln!(
            csv,
            "{:.3},{:?},{status},{:.1},{}",
            d.at, d.kind, d.ms, d.bytes
        )?;
    }
    csv.flush()?;
    Ok(())
}

/// A user created by `loadtest setup`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct User {
    name: String,
    key: String,
}

/// Keys from `loadtest setup`: lines "name key".
fn read_keys(path: &Path) -> Result<Vec<User>> {
    let text = std::fs::read_to_string(path).with_context(|| {
        format!(
            "cannot read keys from {} (run loadtest setup)",
            path.display()
        )
    })?;
    let users: Vec<User> = text
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(name, key)| User {
            name: name.to_owned(),
            key: key.trim().to_owned(),
        })
        .collect();
    ensure!(!users.is_empty(), "no keys in {}", path.display());
    Ok(users)
}

/// Only the cursor of a `/v1/current` page: `data` (375 KB for 1,000 stations) is skipped without
/// parsing into a `Value`, otherwise the client would spend on it the cores that weatherd needs on
/// the same machine.
#[derive(serde::Deserialize)]
struct PageCursor {
    next_after: Option<String>,
    #[serde(default)]
    has_more: bool,
}

struct Worker {
    http: reqwest::Client,
    base_url: String,
    stations: u32,
    users: Vec<User>,
    /// The `/v1/events` cursor of each user.
    cursors: HashMap<String, String>,
    random: Random,
}

impl Worker {
    async fn run(mut self, started: Instant, deadline: Instant) -> Vec<Done> {
        let mut done = Vec::new();
        while Instant::now() < deadline {
            let kind = pick(self.random.below(100));
            let begun = Instant::now();
            let (status, bytes) = self.request(kind).await;
            done.push(Done {
                at: (begun - started).as_secs_f64(),
                kind,
                status,
                ms: begun.elapsed().as_secs_f64() * 1000.0,
                bytes,
            });
        }
        done
    }

    fn station(&mut self) -> String {
        format!("syn-{}", self.random.below(u64::from(self.stations)) + 1)
    }

    async fn request(&mut self, kind: Kind) -> (Option<u16>, usize) {
        let base = self.base_url.clone();
        // Index in `users`: only `/v1/events` needs a key.
        let mut user = None;
        let url = match kind {
            Kind::CurrentWalk => return self.walk(&base).await,
            Kind::CurrentOne => format!("{base}/v1/current/{}", self.station()),
            Kind::CurrentHundred => {
                let ids: Vec<String> = (0..100).map(|_| self.station()).collect();
                format!("{base}/v1/current?stations={}", ids.join(","))
            }
            Kind::CurrentPage => {
                let after = self.station();
                format!("{base}/v1/current?limit=1000&after={after}")
            }
            Kind::HistoryRaw => format!("{base}/v1/history/{}?resolution=raw", self.station()),
            Kind::History1h => format!("{base}/v1/history/{}?resolution=1h", self.station()),
            Kind::Events => {
                let i = self.random.below(self.users.len() as u64) as usize;
                let after = self
                    .cursors
                    .get(&self.users[i].name)
                    .map_or_else(String::new, |id| format!("&after={id}"));
                user = Some(i);
                format!("{base}/v1/events?limit=100{after}")
            }
        };
        let mut request = self.http.get(url);
        if let Some(i) = user {
            request = request.bearer_auth(&self.users[i].key);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                tracing::debug!(%error, ?kind, "request failed");
                return (None, 0);
            }
        };
        let status = response.status().as_u16();
        // The body broke off or was not read within the timeout: there is no response although
        // there was a status.
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(error) => {
                tracing::debug!(%error, ?kind, "response body failed");
                return (None, 0);
            }
        };
        if let Some(i) = user
            && status == 200
        {
            self.remember_cursor(i, &body);
        }
        (Some(status), body.len())
    }

    /// The next request for events of `users[i]` continues from where this response ended.
    fn remember_cursor(&mut self, i: usize, body: &[u8]) {
        let json: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        if let Some(next) = json["next_after"].as_str() {
            let user = self.users[i].name.clone();
            self.cursors.insert(user, next.to_owned());
        }
    }

    /// The whole network in pages of 1,000: `after = next_after` while `has_more`. The status is
    /// that of the last page (or of the first failed one), the size is the sum.
    async fn walk(&self, base: &str) -> (Option<u16>, usize) {
        let mut after = String::new();
        let mut bytes = 0;
        loop {
            let url = format!("{base}/v1/current?limit=1000{after}");
            let Ok(response) = self.http.get(url).send().await else {
                return (None, bytes);
            };
            let status = response.status().as_u16();
            let Ok(body) = response.bytes().await else {
                return (None, bytes);
            };
            bytes += body.len();
            match serde_json::from_slice(&body) {
                Ok(PageCursor {
                    next_after: Some(next),
                    has_more: true,
                }) if status == 200 => after = format!("&after={next}"),
                _ => return (Some(status), bytes),
            }
        }
    }
}

/// Kind of request by a number 0..100, by the weights [`MIX`].
fn pick(roll: u64) -> Kind {
    let mut left = roll;
    for (kind, weight) in MIX {
        if left < u64::from(weight) {
            return kind;
        }
        left -= u64::from(weight);
    }
    Kind::CurrentOne
}

/// SplitMix64: randomness without the `rand` dependency, each client has its own.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// Line of the report's table for one kind of request.
fn kind_line(kind: Kind, done: &[Done]) -> String {
    let of_kind: Vec<&Done> = done.iter().filter(|d| d.kind == kind).collect();
    let ok: Vec<&Done> = of_kind
        .iter()
        .copied()
        .filter(|d| d.status.is_some_and(|s| (200..300).contains(&s)))
        .collect();
    let name = kind.name();
    let count = of_kind.len();
    let errors = count - ok.len();
    let mut ms: Vec<f64> = ok.iter().map(|d| d.ms).collect();
    let kb: Vec<f64> = ok.iter().map(|d| d.bytes as f64 / 1024.0).collect();
    match (stats::summarize(&mut ms), stats::mean(&kb)) {
        (Some(ms), Some(kb)) => format!(
            "| {name} | {count} | {errors} | {:.1} | {:.1} | {:.1} | {kb:.1} |",
            ms.p50, ms.p99, ms.max
        ),
        // Not a single successful response.
        _ => format!("| {name} | {count} | {errors} | | | | |"),
    }
}

fn report(options: &Options, elapsed: Duration, done: &[Done], own_cpu: f64) -> String {
    let mut md = String::new();
    let secs = elapsed.as_secs_f64();
    let _ = writeln!(
        md,
        "# loadtest api\n\n{} clients, {:.0} s, {} requests ({:.1} per second), {} stations. \
         CPU of `loadtest api` itself: {own_cpu:.1} % of a core (the same machine as weatherd).\n",
        options.concurrency,
        secs,
        done.len(),
        done.len() as f64 / secs,
        options.stations,
    );
    let _ = writeln!(
        md,
        "Time and size are of successful (2xx) responses: quick refusals would lower the percentiles.\n"
    );
    let _ = writeln!(
        md,
        "| Request | Count | Errors | p50, ms | p99, ms | max, ms | Response, KB (mean) |\n\
         |---|---|---|---|---|---|---|"
    );
    for (kind, _) in MIX {
        let _ = writeln!(md, "{}", kind_line(kind, done));
    }
    let mut statuses: HashMap<String, usize> = HashMap::new();
    for d in done {
        let status = d
            .status
            .map_or_else(|| "no response".to_owned(), |s| s.to_string());
        *statuses.entry(status).or_default() += 1;
    }
    let mut statuses: Vec<_> = statuses.into_iter().collect();
    statuses.sort();
    let _ = writeln!(md, "\nResponse statuses: {statuses:?}");
    let _ = writeln!(
        md,
        "\nTaken at {}.",
        Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
    );
    md
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mix_weights_add_up_and_pick_follows_them() {
        assert_eq!(MIX.iter().map(|(_, w)| w).sum::<u32>(), 100);
        let mut counts: HashMap<Kind, u32> = HashMap::new();
        for roll in 0..100 {
            *counts.entry(pick(roll)).or_default() += 1;
        }
        for (kind, weight) in MIX {
            assert_eq!(counts.get(&kind).copied().unwrap_or(0), weight, "{kind:?}");
        }
    }

    #[test]
    fn random_stays_below_the_bound() {
        let mut random = Random(1);
        let rolls: Vec<u64> = (0..10_000).map(|_| random.below(7)).collect();
        assert!(rolls.iter().all(|&r| r < 7));
        for value in 0..7 {
            assert!(rolls.contains(&value), "{value}");
        }
    }

    #[test]
    fn keys_file_is_read_by_lines() {
        let dir = std::env::temp_dir().join(format!("loadtest-keys-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("keys.txt");
        std::fs::write(&path, "load1 ventus_aa\nload2 ventus_bb\n\n").expect("write");
        let user = |name: &str, key: &str| User {
            name: name.to_owned(),
            key: key.to_owned(),
        };
        let users = read_keys(&path).expect("keys");
        assert_eq!(
            users,
            [user("load1", "ventus_aa"), user("load2", "ventus_bb")]
        );
        std::fs::write(&path, "").expect("write");
        assert!(read_keys(&path).is_err());
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }
}
