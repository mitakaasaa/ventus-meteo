//! Environment Canada MSC SWOB through the OGC API `swob-realtime`.
//!
//! Specifics of the source (more in `docs/develop/source-notes/msc-swob.md`):
//! - the `datetime` filter works by the observation time, while records are published with a delay
//!   (p99 ≈ 4–5 min for one-minute ones), so each poll takes an overlapping window and drops the
//!   records already seen by `id`;
//! - a quarter of the hourly reports are later than the window, usually by 14–48 min and sometimes
//!   by hours. Every 5 minutes a separate request brings them, by the processing time ([`Late`]);
//! - `limit` is at most 10,000, so pagination by the `next` link is needed; the last page does not
//!   have it, and we tell the end of the response only by that and not by the number of records;
//! - the past is returned by the same request, for 29 days (measured on 14 Dec 2026); 20 minutes of
//!   the network are 7.5–9.5 thousand reports, ~3–5 s;
//! - the `next` link does not contain `f=json`, we set the format with the `Accept` header.

mod parse;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use reqwest::{Url, header};
use ventus_core::{Batch, Source, StationId, StationInfo};

pub use parse::{
    Dedup, ELEMENTS, Feature, Normalized, Page, Rejection, Stats, ValueDrop, normalize, parse_page,
};

use crate::{Provider, ProviderError, Span, config_delta, http};

const ITEMS_PATH: &str = "collections/swob-realtime/items";
/// The maximum that the API accepts.
const PAGE_LIMIT: usize = 10_000;
/// Protection against endless pagination. A window of ~12 minutes is ~5,000 records, one page.
const MAX_PAGES: usize = 10;
/// How much of the past to take per request: so that one page is usually enough.
const FETCH_SPAN: TimeDelta = TimeDelta::minutes(20);

/// A margin for clock skew and for the fact that a processed record does not appear in the API at
/// once.
const LATE_MARGIN: TimeDelta = TimeDelta::minutes(5);
/// How old late reports may be: on 24 Dec 2026 the network of British Columbia was 11 hours late.
const LATE_DEPTH: TimeDelta = TimeDelta::hours(24);
/// What span of processing time to take per request if we have not asked for long: it has ~6,000
/// ordinary reports, one page.
const LATE_SPAN: TimeDelta = TimeDelta::minutes(15);
/// How many such pieces to take in a row before catching up: polls pick up the rest, one at a time.
const LATE_PIECES: usize = 4;
/// Usually one such page is enough: there are up to a hundred new late reports in 5 minutes.
const LATE_PAGE_LIMIT: usize = 1_000;
/// Live data that has already been downloaded waits for the response. An ordinary one comes in a
/// second.
const LATE_TIMEOUT: Duration = Duration::from_secs(10);
/// The same for a page of [`PAGE_LIMIT`] records.
const LATE_LONG_TIMEOUT: Duration = Duration::from_secs(30);

/// Provider settings. `weatherd` builds them from the config.
#[derive(Debug, Clone)]
pub struct MscSwobConfig {
    /// For example, `https://api.weather.gc.ca/`.
    pub base_url: String,
    /// Length of the polling window back from the current moment. Must cover the delay of
    /// one-minute reports.
    pub window: Duration,
    /// How often to ask for reports that are late by more than `window`.
    pub late_interval: Duration,
    pub user_agent: String,
    pub request_timeout: Duration,
}

pub struct MscSwob {
    client: reqwest::Client,
    items_url: Url,
    window: TimeDelta,
    late_interval: TimeDelta,
    dedup: Dedup,
    late: Late,
}

/// Late reports: their time is before the polling window, but they were processed only just now.
/// The API has no filter by processing time but can sort by it, so records are taken from the last
/// processed ones back to those that we had the previous time.
struct Late {
    /// Late reports processed before this are already collected. Moved only by a successful
    /// request.
    since: DateTime<Utc>,
    /// The last successful poll (after a restart, the last data of the previous run): catching up
    /// will collect the minutes after it.
    polled_at: DateTime<Utc>,
    asked: Option<Instant>,
    /// We asked long ago, and one request cannot take everything since then.
    behind: bool,
    dedup: Dedup,
}

impl Late {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            since: now,
            polled_at: now,
            asked: None,
            behind: false,
            dedup: Dedup::default(),
        }
    }

    /// Up to what measurement time to ask now in order to reach `until`.
    fn next_until(&self, until: DateTime<Utc>) -> DateTime<Utc> {
        until.min(self.since + LATE_SPAN)
    }

    /// Reports processed by `now` with a time before `to` are collected. What remains has times
    /// from `to` on, and those were processed no earlier than their time.
    fn collected(&mut self, to: DateTime<Utc>, until: DateTime<Utc>, now: DateTime<Utc>) {
        self.behind = to < until;
        self.since = if self.behind { to } else { now };
    }
}

impl MscSwob {
    pub fn new(config: MscSwobConfig) -> Result<Self, ProviderError> {
        let items_url = http::join(&http::base_url(&config.base_url)?, ITEMS_PATH)?;
        let window = config_delta("window", config.window)?;
        let late_interval = config_delta("late_interval", config.late_interval)?;
        let client = http::client(config.user_agent, config.request_timeout)?;
        Ok(Self {
            client,
            items_url,
            window,
            late_interval,
            dedup: Dedup::default(),
            late: Late::new(Utc::now()),
        })
    }

    /// Observations since `from`; `to` is until when, exclusive (`None`: up to the latest).
    fn first_page_url(&self, from: DateTime<Utc>, to: Option<DateTime<Utc>>) -> Url {
        // The `next` link is an offset, so a constant order is needed (measured on 18 Dec 2026: 10
        // minutes of the network in pages of 1000 are the same 4166 records as in one page, with
        // hundreds of records per minute). A late record takes its place by its own time, including
        // before pages already returned: the next ones move ahead, and a record at the boundary
        // comes twice, which deduplication drops. The late one itself will not get into this
        // response: for a poll the next window will return it (they overlap), and a response of the
        // archive is usually one page (20 minutes of the network < 10,000 records).
        self.items_url(from, to, "date_tm-value", PAGE_LIMIT, &request_properties())
    }

    /// Reports for the day before `to`, starting from the last processed ones. A new record moves
    /// the next pages back: a record at the boundary will come twice but will not be lost.
    fn late_page_url(&self, to: DateTime<Utc>, limit: usize) -> Url {
        let properties = format!("{},processed_date_tm", request_properties());
        let from = to - LATE_DEPTH;
        self.items_url(from, Some(to), "-processed_date_tm", limit, &properties)
    }

    fn items_url(
        &self,
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
        sort_by: &str,
        limit: usize,
        properties: &str,
    ) -> Url {
        let time = |t: DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Secs, true);
        // Both boundaries are inclusive in the API.
        let to = to.map_or_else(|| "..".to_owned(), |to| time(to - TimeDelta::seconds(1)));
        let mut url = self.items_url.clone();
        url.query_pairs_mut()
            .append_pair("f", "json")
            .append_pair("limit", &limit.to_string())
            .append_pair("sortby", sort_by)
            .append_pair("datetime", &format!("{}/{to}", time(from)))
            .append_pair("properties", properties);
        url
    }

    /// Adds late reports to `batch` if it is time. If that fails, the poll is not spoiled: the next
    /// time we will ask from the same place.
    async fn poll_late(&mut self, now: DateTime<Utc>, batch: &mut Batch) {
        let interval = self.late_interval.to_std().unwrap_or_default();
        let waits = self.late.asked.is_some_and(|at| at.elapsed() < interval);
        if waits && !self.late.behind {
            return;
        }
        self.late.asked = Some(Instant::now());
        if let Err(error) = self.advance_late(now - self.window, now, batch).await {
            self.late.behind = false;
            tracing::warn!(
                provider = self.name(),
                %error,
                since = %self.late.since,
                "cannot fetch late reports"
            );
        }
    }

    /// One request for late reports with a time before `until`.
    async fn advance_late(
        &mut self,
        until: DateTime<Utc>,
        now: DateTime<Utc>,
        batch: &mut Batch,
    ) -> Result<(), ProviderError> {
        let started = Instant::now();
        // From `until` and not from "now": what is from before a long downtime is collected after
        // it too.
        let oldest = until - LATE_DEPTH;
        if self.late.since < oldest {
            tracing::warn!(
                provider = self.name(),
                from = %self.late.since,
                to = %oldest,
                "late reports were not available for too long: those processed in this period are lost"
            );
            self.late.since = oldest;
        }
        let to = self.late.next_until(until);
        // The longer we have not asked, the more ordinary reports there are before `to` that were
        // processed since `since`.
        let (limit, timeout) = if to > self.late.since {
            (PAGE_LIMIT, LATE_LONG_TIMEOUT)
        } else {
            (LATE_PAGE_LIMIT, LATE_TIMEOUT)
        };
        let since = self.late.since - LATE_MARGIN;
        let pages = self.fetch_pages(self.late_page_url(to, limit), Some(since));
        let pages = tokio::time::timeout(timeout, pages)
            .await
            .map_err(|_| ProviderError::TimedOut(timeout))??;
        // Otherwise we would drop everything and decide that there are no late reports.
        let mut records = pages.iter().flat_map(|(page, _)| &page.features).peekable();
        if records.peek().is_some() && records.all(|f| f.processed_at().is_none()) {
            return Err(ProviderError::Format("no processing time".to_owned()));
        }

        let page_count = pages.len();
        let mut stats = Stats::default();
        for (mut page, fetched_at) in pages {
            // The others came in time: a poll collected them.
            page.features.retain(|f| {
                f.processed_at().is_some_and(|at| at >= since) && !self.dedup.contains(&f.id)
            });
            stats.add(self.late.dedup.ingest(page, fetched_at, now, batch));
        }
        self.late.dedup.prune(now - LATE_DEPTH);
        self.late.collected(to, until, now);
        tracing::info!(
            provider = self.name(),
            before = %to,
            processed_since = %since,
            pages = page_count,
            new = stats.new_observations,
            duplicates = stats.duplicates,
            rejected = stats.rejected,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "late reports fetched"
        );
        Ok(())
    }

    async fn fetch_page(&self, url: Url) -> Result<(Page, DateTime<Utc>), ProviderError> {
        let response = self
            .client
            .get(url.clone())
            .header(header::ACCEPT, "application/geo+json")
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(http::status_error(status, &url));
        }
        let body = response.bytes().await?;
        let fetched_at = Utc::now();
        Ok((parse_page(&body)?, fetched_at))
    }

    /// All pages starting from `url`, by the `next` links. An error of any page is an error of the
    /// whole poll: we do not return a partial result. With `processed_since` the pages go from the
    /// last processed ones, and nothing before that time is needed.
    async fn fetch_pages(
        &self,
        mut url: Url,
        processed_since: Option<DateTime<Utc>>,
    ) -> Result<Vec<(Page, DateTime<Utc>)>, ProviderError> {
        let mut pages = Vec::with_capacity(1);
        loop {
            if pages.len() == MAX_PAGES {
                return Err(ProviderError::TooManyPages(MAX_PAGES));
            }
            let (page, fetched_at) = self.fetch_page(url).await?;
            // The last page does not have the link. We do not check the number of records: the
            // server may return fewer than we asked for, and then the freshest ones would be lost.
            let next = page
                .next_url()
                .map(|next| {
                    Url::parse(next).map_err(|e| ProviderError::InvalidUrl(format!("{next}: {e}")))
                })
                .transpose()?;
            let last = page.features.last().and_then(Feature::processed_at);
            let enough = processed_since.is_some_and(|since| last.is_none_or(|at| at < since));
            pages.push((page, fetched_at));
            if enough {
                return Ok(pages);
            }
            match next {
                Some(next) => url = next,
                None => return Ok(pages),
            }
        }
    }
}

impl Provider for MscSwob {
    fn name(&self) -> &'static str {
        "msc-swob"
    }

    fn source(&self) -> Source {
        Source::MscSwob
    }

    async fn poll(&mut self) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        let now = Utc::now();
        let from = now - self.window;

        // First all pages, then deduplication: if a page other than the first one fails, `seen`
        // must not remember records that never got into the batch, otherwise the next poll would
        // take them for duplicates and they would be lost.
        let pages = self
            .fetch_pages(self.first_page_url(from, None), None)
            .await?;
        let page_count = pages.len();

        let mut batch = Batch::new(Source::MscSwob);
        let mut stats = Stats::default();
        for (page, fetched_at) in pages {
            stats.add(self.dedup.ingest(page, fetched_at, now, &mut batch));
        }

        self.poll_late(now, &mut batch).await;
        self.late.polled_at = now;

        // The polling window will not return records older than this, but by their ids the late
        // report request recognises what was collected in time. If it fails for hours, we do
        // without that: repeats are harmless.
        let known = (self.late.since - LATE_MARGIN).max(now - LATE_SPAN * 8);
        self.dedup
            .prune(known.min(now) - self.window - TimeDelta::minutes(1));
        batch.stations = unique_stations(std::mem::take(&mut batch.stations));

        tracing::info!(
            provider = self.name(),
            pages = page_count,
            rows = stats.rows,
            new = stats.new_observations,
            duplicates = stats.duplicates,
            rejected = stats.rejected,
            deferred = stats.deferred,
            dropped_values = stats.dropped_values,
            stations = batch.stations.len(),
            remembered_ids = self.dedup.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "poll done"
        );
        Ok(batch)
    }

    fn poll_window(&self) -> TimeDelta {
        self.window
    }

    fn resume(&mut self, last_data: DateTime<Utc>) {
        self.late.polled_at = last_data;
        // The last time before the shutdown late reports were asked for no earlier than an interval
        // ago.
        self.late.since = last_data - self.late_interval;
    }

    async fn fetch_late(&mut self) -> Result<Batch, ProviderError> {
        let now = Utc::now();
        let until = self.late.polled_at;
        let mut batch = Batch::new(Source::MscSwob);
        // One request; more if they were failing before the break.
        for _ in 0..LATE_PIECES {
            if self.late.since > until {
                break;
            }
            if let Err(error) = self.advance_late(until, now, &mut batch).await {
                if batch.is_empty() {
                    return Err(error);
                }
                tracing::warn!(provider = self.name(), %error, "cannot fetch all late reports");
                break;
            }
        }
        batch.stations = unique_stations(std::mem::take(&mut batch.stations));
        Ok(batch)
    }

    async fn fetch(&mut self, span: Span) -> Result<Batch, ProviderError> {
        let started = Instant::now();
        let url = self.first_page_url(span.from, Some(span.to));
        let pages = self.fetch_pages(url, None).await?;
        let page_count = pages.len();

        // Deduplication of its own, only for this request: the memory of the polls (`self.dedup`)
        // is for the last minutes, there is no reason to clutter it with the past.
        let mut dedup = Dedup::default();
        let mut batch = Batch::new(Source::MscSwob);
        let mut stats = Stats::default();
        for (page, fetched_at) in pages {
            stats.add(dedup.ingest(page, fetched_at, Utc::now(), &mut batch));
        }
        batch.stations = unique_stations(std::mem::take(&mut batch.stations));

        tracing::debug!(
            provider = self.name(),
            from = %span.from,
            to = %span.to,
            pages = page_count,
            rows = stats.rows,
            observations = stats.new_observations,
            rejected = stats.rejected,
            deferred = stats.deferred,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "archive fetched"
        );
        Ok(batch)
    }

    fn fetch_span(&self) -> TimeDelta {
        FETCH_SPAN
    }

    /// Hundreds of stations send reports every minute.
    fn step(&self) -> TimeDelta {
        TimeDelta::minutes(1)
    }
}

/// The fields we request: station identification, time and the triples `name`/`-uom`/`-qa` for each
/// element of [`ELEMENTS`]. Without this filter the response is ~10 times larger.
fn request_properties() -> String {
    let mut props = vec![
        "msc_id-value".to_owned(),
        "stn_nam-value".to_owned(),
        "tc_id-value".to_owned(),
        "icao_stn_id-value".to_owned(),
        "wmo_synop_id-value".to_owned(),
        "date_tm-value".to_owned(),
    ];
    for (name, _) in ELEMENTS {
        props.push(name.to_owned());
        props.push(format!("{name}-uom"));
        props.push(format!("{name}-qa"));
    }
    props.join(",")
}

/// One metadata record per station (the window has ~12 reports of a one-minute station).
fn unique_stations(stations: Vec<StationInfo>) -> Vec<StationInfo> {
    let mut by_id: HashMap<StationId, StationInfo> = HashMap::with_capacity(stations.len());
    for s in stations {
        by_id.insert(s.id.clone(), s);
    }
    by_id.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> MscSwobConfig {
        MscSwobConfig {
            base_url: "https://api.weather.gc.ca".to_owned(),
            window: Duration::from_secs(12 * 60),
            late_interval: Duration::from_secs(5 * 60),
            user_agent: "test".to_owned(),
            request_timeout: Duration::from_secs(5),
        }
    }

    fn time(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s)
            .expect("valid time")
            .with_timezone(&Utc)
    }

    fn query(url: &Url) -> HashMap<String, String> {
        url.query_pairs().into_owned().collect()
    }

    #[test]
    fn first_page_url_has_window_and_properties() {
        let p = MscSwob::new(config()).expect("provider must build");
        let url = p.first_page_url(time("2026-12-06T18:00:00Z"), None);
        assert_eq!(url.path(), "/collections/swob-realtime/items");
        let q = query(&url);
        assert_eq!(
            q.get("datetime").map(String::as_str),
            Some("2026-12-06T18:00:00Z/..")
        );
        assert_eq!(q.get("limit").map(String::as_str), Some("10000"));
        let props = q.get("properties").cloned().unwrap_or_default();
        assert!(props.contains("air_temp-qa"));
        assert!(props.contains("avg_wnd_spd_10m_pst2mts-uom"));
        // `data_flag` is not needed: each one adds 5 % to the response.
        assert!(!props.contains("data_flag"));
    }

    /// The request failed for a long time: we catch up in pieces, and no measurement time is
    /// skipped.
    #[test]
    fn late_reports_are_caught_up_piece_by_piece() {
        let start = time("2026-12-24T00:00:00Z");
        let mut late = Late::new(start);
        let mut now = start + TimeDelta::hours(3);
        let mut pieces = Vec::new();
        loop {
            let until = now - TimeDelta::minutes(12);
            let to = late.next_until(until);
            // A report with its time in `[since, to)` was processed no earlier than `since` and
            // gets into this request.
            pieces.push((late.since, to));
            late.collected(to, until, now);
            if !late.behind {
                break;
            }
            now += TimeDelta::minutes(1);
        }
        assert_eq!(late.since, now);
        assert_eq!(pieces[0].0, start);
        assert!(pieces.windows(2).all(|p| p[0].1 == p[1].0), "{pieces:?}");
        let end = pieces.last().map(|p| p.1);
        assert_eq!(end, Some(now - TimeDelta::minutes(12)));
    }

    #[test]
    fn past_period_excludes_its_end() {
        let p = MscSwob::new(config()).expect("provider must build");
        let url = p.first_page_url(
            time("2026-12-06T18:00:00Z"),
            Some(time("2026-12-06T18:20:00Z")),
        );
        assert_eq!(
            query(&url).get("datetime").map(String::as_str),
            Some("2026-12-06T18:00:00Z/2026-12-06T18:19:59Z")
        );
    }

    #[test]
    fn unique_stations_keeps_one_per_id() {
        let s = |id: &str| StationInfo {
            id: StationId::new("msc", id),
            source: Source::MscSwob,
            name: id.to_owned(),
            lat: 0.0,
            lon: 0.0,
            elevation: None,
            aliases: Default::default(),
        };
        let out = unique_stations(vec![s("a"), s("b"), s("a")]);
        assert_eq!(out.len(), 2);
    }
}
