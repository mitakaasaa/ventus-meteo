//! Retention of events: of those older than [`EVENT_RETENTION`] only the last transition of each
//! rule at each station remains. Rule states are restored from it at startup: without it a frost
//! that lasts longer than the retention period would start anew after a restart.
//!
//! The age of an event is taken from its `id`: it is a UUIDv7 with the creation time in the high
//! bits. So the retention boundary is an id too, and both deletion (the primary key) and the cursor
//! check of `/v1/events` go by it.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

use crate::{Storage, StorageError, WRITE_LOCK_TIMEOUT};

/// How long events are kept. Part of the contract of `/v1/events`.
pub const EVENT_RETENTION: TimeDelta = TimeDelta::days(90);

/// How many events one transaction examines: 5,000 take ~40 ms (30k stations).
const CHUNK_ROWS: i64 = 5_000;
/// Pause between portions: the cleanup is in no hurry, while the writer and the API need the same
/// database.
const CHUNK_PAUSE: Duration = Duration::from_millis(100);
/// A portion does not wait longer: otherwise the cleanup would hang together with the connection.
const CHUNK_TIMEOUT: Duration = Duration::from_secs(30);

/// When to delete old events.
#[derive(Debug, Clone)]
pub struct RetentionSchedule {
    /// The first cleanup is not right after startup: the database is busy with restoring and
    /// catching up then.
    pub first_after: Duration,
    pub period: Duration,
    /// The cleanup failed (the database is down, the table is locked): the next attempt.
    pub retry_after: Duration,
}

impl Default for RetentionSchedule {
    fn default() -> Self {
        Self {
            first_after: Duration::from_secs(10 * 60),
            period: Duration::from_secs(24 * 60 * 60),
            retry_after: Duration::from_secs(60 * 60),
        }
    }
}

/// Deletes events older than the retention period on schedule until the stop signal comes.
pub async fn run_event_retention(
    storage: Storage,
    schedule: RetentionSchedule,
    mut shutdown: watch::Receiver<bool>,
) {
    let work = async {
        let mut wait = schedule.first_after;
        loop {
            sleep(wait).await;
            let started = Instant::now();
            wait = match storage.delete_old_events(Utc::now()).await {
                Ok(deleted) => {
                    tracing::info!(
                        deleted,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "old events deleted"
                    );
                    schedule.period
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        retry_s = schedule.retry_after.as_secs(),
                        "cannot delete old events, will retry"
                    );
                    schedule.retry_after
                }
            };
        }
    };
    tokio::select! {
        // An error means that the sender is gone, which is a reason to stop too.
        _ = shutdown.wait_for(|stop| *stop) => {}
        // An interrupted portion rolls back, those deleted earlier are already in the database.
        () = work => {}
    }
}

impl Storage {
    /// Deletes events created before `now - EVENT_RETENTION`, except the last transition of each
    /// (station, rule) pair. Returns the number of deleted ones.
    ///
    /// In portions, each in its own transaction: a single large one would hold the rows and keep
    /// Postgres from vacuuming tables until it finished.
    pub async fn delete_old_events(&self, now: DateTime<Utc>) -> Result<u64, StorageError> {
        let before = first_id_at(now - EVENT_RETENTION);
        let mut after = Uuid::nil();
        let mut deleted = 0;
        loop {
            let chunk = timeout(CHUNK_TIMEOUT, self.delete_events_chunk(after, before))
                .await
                .unwrap_or(Err(StorageError::Timeout))?;
            deleted += chunk.deleted;
            // Continue from the last row examined and not from the beginning: the last transitions
            // remained there, and they would be examined again and again.
            let Some(last) = chunk.last else {
                return Ok(deleted);
            };
            after = last;
            sleep(CHUNK_PAUSE).await;
        }
    }

    async fn delete_events_chunk(&self, after: Uuid, before: Uuid) -> Result<Chunk, StorageError> {
        let mut tx = self.begin(WRITE_LOCK_TIMEOUT).await?;
        // The last transition of a pair is by id, as in `last_transitions_in`. A subquery with
        // `LIMIT 1` and not `EXISTS`: this way it is always a single index lookup per row and never
        // a table scan.
        let row = sqlx::query!(
            r#"
            WITH chunk AS (
                SELECT id, station_id, rule
                FROM event
                WHERE id > $1 AND id < $2
                ORDER BY id
                LIMIT $3
            ), gone AS (
                DELETE FROM event
                USING chunk
                WHERE event.id = chunk.id
                  AND chunk.id < (
                      SELECT newer.id
                      FROM event newer
                      WHERE newer.station_id = chunk.station_id AND newer.rule = chunk.rule
                      ORDER BY newer.id DESC
                      LIMIT 1
                  )
                RETURNING event.id
            )
            SELECT (SELECT id FROM chunk ORDER BY id DESC LIMIT 1) AS last,
                   (SELECT count(*) FROM gone) AS "deleted!"
            "#,
            after,
            before,
            CHUNK_ROWS,
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Chunk {
            last: row.last,
            deleted: u64::try_from(row.deleted).unwrap_or(0),
        })
    }
}

/// Result of one portion.
struct Chunk {
    /// The last event examined; `None`: there is nothing left to examine.
    last: Option<Uuid>,
    deleted: u64,
}

/// Boundary by creation time: less than any id created at `at` or later, and greater than any
/// created earlier.
pub(crate) fn first_id_at(at: DateTime<Utc>) -> Uuid {
    let ms = u64::try_from(at.timestamp_millis()).unwrap_or(0);
    // UUIDv7: the high 48 bits out of 128 are milliseconds of Unix time.
    Uuid::from_u128(u128::from(ms) << 80)
}

#[cfg(test)]
mod tests {
    use uuid::{NoContext, Timestamp};

    use super::*;

    #[test]
    fn boundary_splits_ids_by_creation_time() {
        let at = DateTime::from_timestamp_millis(1_797_000_000_123).expect("valid time");
        let id = |at: DateTime<Utc>| {
            let nanos = at.timestamp_subsec_nanos();
            let secs = u64::try_from(at.timestamp()).expect("after 1970");
            Uuid::new_v7(Timestamp::from_unix(NoContext, secs, nanos))
        };
        let boundary = first_id_at(at);
        assert!(id(at - TimeDelta::milliseconds(1)) < boundary);
        assert!(boundary < id(at));
    }
}
