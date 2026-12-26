//! Rule events: writing, the last transition of each rule (rule states at startup) and pages for
//! `/v1/events`.

use chrono::{DateTime, Utc};
use sqlx::PgExecutor;
use uuid::Uuid;
use ventus_core::{
    Cause, Event, Metric, RuleId, Source, StationId, Transition, Trigger, UserName, Window,
    WindowAggregate,
};

use crate::retention::first_id_at;
use crate::{EVENT_RETENTION, StationRange, Storage, StorageError, WRITE_LOCK_TIMEOUT};

/// Event filter. `None`: no restriction on that field, except `viewer`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EventFilter {
    /// Who is asking: events of system rules are visible to everyone, events of one's own rules
    /// only to their owner. `None`: anonymous, system ones only.
    pub viewer: Option<UserName>,
    pub station: Option<StationId>,
    pub rule: Option<RuleId>,
    /// Start of the period by `observed_at` (inclusive).
    pub from: Option<DateTime<Utc>>,
    /// End of the period by `observed_at` (exclusive).
    pub to: Option<DateTime<Utc>>,
}

/// A page of events. The cursor and the continuation flag are taken from database rows and not from
/// parsed events: a row that cannot be parsed (for example, a metric was renamed) is skipped, but
/// the cursor passes through it, otherwise a page of such rows would stop a client forever.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EventPage {
    /// Events of the page by ascending id.
    pub events: Vec<Event>,
    /// id of the last row read for the page; `None`: there are no rows.
    pub last_id: Option<Uuid>,
    /// There are more rows for this filter after the page.
    pub has_more: bool,
    /// Some of the requested events may have been deleted by retention ([`EVENT_RETENTION`]).
    pub expired: bool,
}

impl EventFilter {
    /// Whether a request may have missed events deleted by retention. `first` is the first row of
    /// the page.
    ///
    /// A request begins at the later of `after` and `from`. If the beginning is older than the
    /// retention period and there are no rows, nothing was deleted: the last transition of a pair
    /// is never deleted and is newer than any deleted one. Otherwise every empty page over a summer
    /// would tell a subscriber of a rare rule about a loss. With `to` this does not hold: the last
    /// transition could have happened after the end of the period. The first event after a long
    /// silence still gives `true`: whether there was anything between it and the old cursor can no
    /// longer be known.
    ///
    /// If the beginning is not given ("everything there is"), the rows themselves decide: otherwise
    /// the first page would answer one thing and the second, which already has a cursor, another.
    fn may_miss_deleted(
        &self,
        after: Option<Uuid>,
        first: Option<Uuid>,
        now: DateTime<Utc>,
    ) -> bool {
        let kept_from = now - EVENT_RETENTION;
        let is_old = |id: Uuid| id < first_id_at(kept_from);
        if after.is_none() && self.from.is_none() {
            return first.is_some_and(is_old) || self.to.is_some_and(|to| to <= kept_from);
        }
        after.is_none_or(is_old)
            && self.from.is_none_or(|from| from < kept_from)
            && (first.is_some() || self.to.is_some())
    }
}

impl Storage {
    /// Writes events with one query. Writing an event with the same id again changes nothing: an
    /// event is immutable, and a repeat is possible after a write error.
    pub async fn write_events(&self, events: &[Event]) -> Result<(), StorageError> {
        let mut tx = self.begin(WRITE_LOCK_TIMEOUT).await?;
        insert_events(&mut *tx, events).await?;
        tx.commit().await?;
        Ok(())
    }

    /// The last transition of each rule at each station of one part of the stations: at startup the
    /// rule states (`alerts/...`) are restored from it. The last one is by the order of creation
    /// (id) and not by `observed_at`: a rule that was disabled and enabled at once may start on a
    /// measurement slightly earlier than the closing time.
    ///
    /// Parts are read in parallel: a single query takes 1.3 s with 30k stations. The plan varies,
    /// skipping over the index (TimescaleDB SkipScan) or scanning it, and parts divide the work
    /// with either.
    pub async fn last_transitions_in(
        &self,
        range: &StationRange,
    ) -> Result<Vec<Event>, StorageError> {
        let from = range.lower_bound();
        let rows = match &range.until {
            Some(until) => {
                sqlx::query_as!(
                    EventRow,
                    r#"
                    SELECT DISTINCT ON (station_id, rule)
                        id, station_id, rule, transition, reason, observed_at, fetched_at,
                        source, metric, aggregate, window_secs, value, previous_value, threshold
                    FROM event
                    WHERE station_id >= $1 AND station_id < $2
                    ORDER BY station_id, rule, id DESC
                    "#,
                    from,
                    until.as_str(),
                )
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query_as!(
                    EventRow,
                    r#"
                    SELECT DISTINCT ON (station_id, rule)
                        id, station_id, rule, transition, reason, observed_at, fetched_at,
                        source, metric, aggregate, window_secs, value, previous_value, threshold
                    FROM event
                    WHERE station_id >= $1
                    ORDER BY station_id, rule, id DESC
                    "#,
                    from,
                )
                .fetch_all(&self.pool)
                .await?
            }
        };
        Ok(rows.into_iter().filter_map(EventRow::into_event).collect())
    }

    /// A page of events by the filter in the order of creation (by ascending id), strictly after
    /// `after`, at most `limit` rows.
    ///
    /// Other users' events are cut off right here, in SQL: otherwise the cursor and `has_more`
    /// would reveal them. And a request with someone else's `rule` does not reach the database: the
    /// response time would show whether such a rule has events. Only the text of the id decides,
    /// whether the rule exists or not.
    pub async fn events_after(
        &self,
        filter: &EventFilter,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<EventPage, StorageError> {
        let owner = filter.rule.as_ref().and_then(RuleId::owner);
        let foreign = owner.is_some() && owner != filter.viewer.as_ref().map(UserName::as_str);
        let rows = if foreign {
            Vec::new()
        } else {
            self.event_rows(filter, after, limit).await?
        };
        let first = rows.first().map(|r| r.id);
        let mut page = EventPage::from_rows(rows, limit);
        // After reading: a cleanup that got there first counted the retention from an earlier time.
        page.expired = filter.may_miss_deleted(after, first, Utc::now());
        Ok(page)
    }

    /// Rows of the page and one more: the extra one tells that there is a continuation.
    async fn event_rows(
        &self,
        filter: &EventFilter,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<EventRow>, StorageError> {
        let rows = sqlx::query_as!(
            EventRow,
            r#"
            SELECT id, station_id, rule, transition, reason, observed_at, fetched_at, source,
                   metric, aggregate, window_secs, value, previous_value, threshold
            FROM event
            WHERE ($1::uuid IS NULL OR id > $1)
              AND ($2::text IS NULL OR station_id = $2)
              AND ($3::text IS NULL OR rule = $3)
              AND ($4::timestamptz IS NULL OR observed_at >= $4)
              AND ($5::timestamptz IS NULL OR observed_at < $5)
              -- The owner is the part of the rule id before the first hyphen, system rules
              -- have no hyphen (`RuleId::owner`; guaranteed by a CHECK in the `rule` table).
              AND (position('-' IN rule) = 0 OR split_part(rule, '-', 1) = $6)
            ORDER BY id
            LIMIT $7
            "#,
            after,
            filter.station.as_ref().map(StationId::as_str),
            filter.rule.as_ref().map(RuleId::as_str),
            filter.from,
            filter.to,
            filter.viewer.as_ref().map(UserName::as_str),
            i64::from(limit) + 1,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }
}

/// Writes events, on its own or inside a transaction (`Storage::commit_rule_changes`).
pub(crate) async fn insert_events(
    db: impl PgExecutor<'_>,
    events: &[Event],
) -> Result<(), StorageError> {
    if events.is_empty() {
        return Ok(());
    }
    let n = events.len();
    let mut id = Vec::with_capacity(n);
    let mut station_id = Vec::with_capacity(n);
    let mut rule = Vec::with_capacity(n);
    let mut transition = Vec::with_capacity(n);
    let mut reason = Vec::with_capacity(n);
    let mut observed_at = Vec::with_capacity(n);
    let mut fetched_at = Vec::with_capacity(n);
    let mut source = Vec::with_capacity(n);
    let mut metric = Vec::with_capacity(n);
    let mut aggregate = Vec::with_capacity(n);
    let mut window_secs = Vec::with_capacity(n);
    let mut value = Vec::with_capacity(n);
    let mut previous_value = Vec::with_capacity(n);
    let mut threshold = Vec::with_capacity(n);
    for e in events {
        let trigger = e.cause.trigger();
        id.push(e.id);
        station_id.push(e.station.as_str().to_owned());
        rule.push(e.rule.as_str().to_owned());
        transition.push(e.transition.as_str().to_owned());
        reason.push(e.cause.reason().to_owned());
        observed_at.push(e.observed_at);
        fetched_at.push(trigger.map(|t| t.fetched_at));
        source.push(trigger.map(|t| t.source.as_str().to_owned()));
        metric.push(e.metric.name().to_owned());
        aggregate.push(e.window.map(|w| w.aggregate.name().to_owned()));
        // No longer than a day (`MAX_WINDOW_SECS`), fits into `i32`.
        window_secs.push(e.window.map(|w| i32::try_from(w.secs).unwrap_or(i32::MAX)));
        value.push(trigger.map(|t| t.value));
        previous_value.push(trigger.and_then(|t| t.previous_value));
        threshold.push(trigger.map(|t| t.threshold));
    }
    sqlx::query!(
        r#"
        INSERT INTO event (
            id, station_id, rule, transition, reason, observed_at, fetched_at, source, metric,
            aggregate, window_secs, value, previous_value, threshold
        )
        SELECT * FROM UNNEST(
            $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::timestamptz[],
            $7::timestamptz[], $8::text[], $9::text[], $10::text[], $11::int[], $12::real[],
            $13::real[], $14::real[]
        )
        ON CONFLICT (id) DO NOTHING
        "#,
        &id,
        &station_id,
        &rule,
        &transition,
        &reason,
        &observed_at,
        &fetched_at as &[Option<DateTime<Utc>>],
        &source as &[Option<String>],
        &metric,
        &aggregate as &[Option<String>],
        &window_secs as &[Option<i32>],
        &value as &[Option<f32>],
        &previous_value as &[Option<f32>],
        &threshold as &[Option<f32>],
    )
    .execute(db)
    .await?;
    Ok(())
}

impl EventPage {
    /// A page from the `limit + 1` (or fewer) rows read.
    fn from_rows(mut rows: Vec<EventRow>, limit: u32) -> Self {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        Self {
            last_id: rows.last().map(|r| r.id),
            events: rows.into_iter().filter_map(EventRow::into_event).collect(),
            has_more,
            expired: false,
        }
    }
}

/// A row of the `event` table as it is in the database.
struct EventRow {
    id: Uuid,
    station_id: String,
    rule: String,
    transition: String,
    reason: String,
    observed_at: DateTime<Utc>,
    fetched_at: Option<DateTime<Utc>>,
    source: Option<String>,
    metric: String,
    aggregate: Option<String>,
    window_secs: Option<i32>,
    value: Option<f32>,
    previous_value: Option<f32>,
    threshold: Option<f32>,
}

impl EventRow {
    /// `None`: the row cannot be parsed (for example, a metric was renamed); we skip it with a
    /// warning instead of failing the whole response.
    fn into_event(self) -> Option<Event> {
        let rule = RuleId::new(self.rule);
        let transition = self.transition.parse::<Transition>();
        let metric = Metric::from_name(&self.metric);
        let source = self.source.and_then(|s| s.parse::<Source>().ok());
        let trigger = match (self.value, self.threshold, self.fetched_at, source) {
            (Some(value), Some(threshold), Some(fetched_at), Some(source)) => Some(Trigger {
                value,
                previous_value: self.previous_value,
                threshold,
                fetched_at,
                source,
            }),
            _ => None,
        };
        let cause = Cause::from_parts(&self.reason, trigger);
        // The outer `Option` tells whether it could be parsed, the inner one whether the rule has a
        // window.
        let window = match (self.aggregate, self.window_secs) {
            (None, None) => Some(None),
            (Some(aggregate), Some(secs)) => WindowAggregate::from_name(&aggregate)
                .zip(u32::try_from(secs).ok())
                .map(|(aggregate, secs)| Some(Window { aggregate, secs })),
            _ => None,
        };
        let (Ok(rule), Ok(transition), Some(metric), Some(window), Some(cause)) =
            (rule, transition, metric, window, cause)
        else {
            tracing::warn!(id = %self.id, station = %self.station_id, "cannot parse event from db, skipped");
            return None;
        };
        Some(Event {
            id: self.id,
            rule,
            station: StationId::from(self.station_id),
            transition,
            observed_at: self.observed_at,
            metric,
            window,
            cause,
        })
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};

    use super::*;

    fn row(metric: &str) -> EventRow {
        let at = Utc
            .with_ymd_and_hms(2026, 12, 10, 6, 0, 0)
            .single()
            .expect("valid time");
        EventRow {
            id: Uuid::now_v7(),
            station_id: "msc-a".into(),
            rule: "frost".into(),
            transition: "started".into(),
            reason: "threshold".into(),
            observed_at: at,
            fetched_at: Some(at),
            source: Some("msc-swob".into()),
            metric: metric.into(),
            aggregate: None,
            window_secs: None,
            value: Some(-0.4),
            previous_value: None,
            threshold: Some(0.0),
        }
    }

    #[test]
    fn expired_means_that_something_could_be_deleted() {
        let now = Utc::now();
        let (old, recent) = (now - TimeDelta::days(91), now - TimeDelta::days(89));
        let expired = |after: Option<DateTime<Utc>>, from, to, first: Option<DateTime<Utc>>| {
            let filter = EventFilter {
                from,
                to,
                ..EventFilter::default()
            };
            filter.may_miss_deleted(after.map(first_id_at), first.map(first_id_at), now)
        };
        // The beginning is older than the retention period, and there is something after it.
        assert!(expired(Some(old), None, None, Some(recent)));
        assert!(expired(None, Some(old), None, Some(recent)));
        assert!(expired(Some(old), Some(old), None, Some(recent)));
        // The beginning is the later of the two: nothing before it was asked for.
        assert!(!expired(Some(old), Some(recent), None, Some(recent)));
        assert!(!expired(Some(recent), Some(old), None, Some(recent)));
        assert!(!expired(Some(recent), None, None, Some(recent)));
        // There is nothing, so nothing was deleted; but with `to` the last transition could have
        // been later.
        assert!(!expired(Some(old), None, None, None));
        assert!(expired(Some(old), None, Some(recent), None));
        // Without a beginning: by the rows themselves and by the end of the period.
        assert!(expired(None, None, None, Some(old)));
        assert!(!expired(None, None, None, Some(recent)));
        assert!(!expired(None, None, None, None));
        assert!(!expired(None, None, Some(recent), None));
        assert!(expired(None, None, Some(old), None));
    }

    #[test]
    fn unparseable_rows_are_skipped_but_cursor_moves_past_them() {
        // A metric was renamed: rows of the old version cannot be parsed.
        let rows = vec![row("temperature"), row("gone"), row("temperature")];
        let (ok, gone) = (rows[0].id, rows[1].id);

        // The last row of the page cannot be parsed: the cursor is still on it and not on the last
        // event, otherwise the next page would begin with it again.
        let page = EventPage::from_rows(rows, 2);
        assert_eq!(page.events.iter().map(|e| e.id).collect::<Vec<_>>(), [ok]);
        assert_eq!((page.last_id, page.has_more), (Some(gone), true));

        // A page made entirely of rows that cannot be parsed: there are no events, but the cursor
        // has moved and there is a continuation, so a client does not get stuck at the same
        // `after`.
        let rows = vec![row("gone"), row("gone")];
        let first = rows[0].id;
        let page = EventPage::from_rows(rows, 1);
        assert!(page.events.is_empty());
        assert_eq!((page.last_id, page.has_more), (Some(first), true));
    }
}
