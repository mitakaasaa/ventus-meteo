//! Queries to the load database: written rows, size, events of the run.

use std::collections::{HashMap, HashSet};

use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use super::report::Row;

/// The last `observed_at` in the database and the last `fetched_at` of each watched station. Only
/// over 15 minutes: over the whole table the queries would go through all of it, while a fresh poll
/// is never older than the polling window (12 min).
pub async fn writes(
    pool: &PgPool,
    stations: &[String],
) -> Result<(Option<DateTime<Utc>>, HashMap<String, DateTime<Utc>>)> {
    let observed = sqlx::query_scalar!(
        "SELECT max(observed_at) FROM observation WHERE observed_at > now() - INTERVAL '15 minutes'"
    )
    .fetch_one(pool)
    .await?;
    let written = sqlx::query!(
        r#"
        SELECT station_id, max(fetched_at) AS "fetched!"
        FROM observation
        WHERE station_id = ANY($1) AND observed_at > now() - INTERVAL '15 minutes'
        GROUP BY station_id
        "#,
        stations,
    )
    .fetch_all(pool)
    .await?;
    let written = written
        .into_iter()
        .map(|r| (r.station_id, r.fetched))
        .collect();
    Ok((observed, written))
}

/// Size of the database and number of events.
pub async fn size_and_events(pool: &PgPool, row: &mut Row) -> Result<()> {
    let size = sqlx::query_scalar!(r#"SELECT pg_database_size(current_database()) AS "size!""#)
        .fetch_one(pool)
        .await?;
    row.db_size_mb = Some(size as f64 / 1024.0 / 1024.0);
    let events = sqlx::query_scalar!(r#"SELECT count(*) AS "count!" FROM event"#)
        .fetch_one(pool)
        .await?;
    row.db_events = Some(events);
    Ok(())
}

/// Events created in `[from, to)`, over MQTT and in the database. The creation time is in the `id`
/// itself (UUIDv7): this way exactly the same events are compared, however many there were before
/// the run. `from` is the observer's first subscription: it could not receive anything earlier.
///
/// Of the events of catching up only the last transition of a pair goes to MQTT
/// (`docs/develop/internals/catching-up.md`), so `only_db` is not a loss; a loss is `last_only_db`:
/// the last transition of a pair over the period that is missing in MQTT.
#[derive(Debug)]
pub struct EventCheck {
    pub mqtt: usize,
    pub db: usize,
    pub only_mqtt: usize,
    pub only_db: usize,
    /// (station, rule) pairs with events over the period.
    pub pairs: usize,
    pub last_only_db: usize,
}

pub async fn compare_events(
    pool: &PgPool,
    mqtt: &HashSet<Uuid>,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<EventCheck> {
    let (from, to) = (created_at(from), created_at(to));
    let db: HashSet<Uuid> =
        sqlx::query_scalar!("SELECT id FROM event WHERE id >= $1 AND id < $2", from, to)
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect();
    let last: Vec<Uuid> = sqlx::query_scalar!(
        r#"SELECT DISTINCT ON (station_id, rule) id AS "id!"
           FROM event WHERE id >= $1 AND id < $2
           ORDER BY station_id, rule, id DESC"#,
        from,
        to
    )
    .fetch_all(pool)
    .await?;
    let mqtt: HashSet<Uuid> = mqtt
        .iter()
        .copied()
        .filter(|id| (from..to).contains(id))
        .collect();
    Ok(EventCheck {
        mqtt: mqtt.len(),
        db: db.len(),
        only_mqtt: mqtt.difference(&db).count(),
        only_db: db.difference(&mqtt).count(),
        pairs: last.len(),
        last_only_db: last.iter().filter(|id| !mqtt.contains(id)).count(),
    })
}

/// The smallest UUIDv7 of the millisecond `t`: events created no earlier than `t` are not less than
/// it.
fn created_at(t: DateTime<Utc>) -> Uuid {
    let millis = u64::try_from(t.timestamp_millis()).unwrap_or(0);
    uuid::Builder::from_unix_timestamp_millis(millis, &[0; 10]).into_uuid()
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;

    use super::*;
    use crate::observe::testing::at;

    #[test]
    fn event_ids_are_bounded_by_creation_time() {
        let t = at("2026-12-18T10:00:00Z");
        let id = |millis: i64| {
            let millis = u64::try_from(millis).expect("positive");
            uuid::Builder::from_unix_timestamp_millis(millis, &[0xff; 10]).into_uuid()
        };
        let ms = t.timestamp_millis();
        let range = created_at(t)..created_at(t + TimeDelta::seconds(1));
        assert!(range.contains(&id(ms)), "the first millisecond");
        assert!(range.contains(&id(ms + 999)));
        assert!(!range.contains(&id(ms - 1)));
        assert!(!range.contains(&id(ms + 1000)));
    }
}
