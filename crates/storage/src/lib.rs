//! Postgres + TimescaleDB through sqlx: migrations, writing in batches, restoring the hot state and
//! rule states, rules, access keys, queries of history and events.
//!
//! SQL is checked at compile time (`sqlx::query!`): this needs a database at `DATABASE_URL` or the
//! query cache `.sqlx/` with `SQLX_OFFLINE=true`.

mod aggregate;
mod api_key;
mod event;
mod health;
mod read;
mod retention;
mod rule;
mod user_rule;
mod write;
pub mod writer;

use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;

pub use aggregate::{Aggregate, Resolution, Stat};
pub use api_key::{ApiKeyInfo, KeyHash};
pub use event::{EventFilter, EventPage};
pub use health::{HealthChanges, HealthPoint, ReceivedHealth, SavedHealth};
pub use read::{StationRange, Wanted};
pub use retention::{EVENT_RETENTION, RetentionSchedule, run_event_retention};
pub use user_rule::{CreateOutcome, NewUserRule, UpdateOutcome, UserRule, UserRulePatch};
pub use writer::{AppliedRules, Past, Write, WriterConfig, WriterSink, run_writer};

/// SQLSTATE of an expired `lock_timeout`.
const LOCK_NOT_AVAILABLE: &str = "55P03";
/// SQLSTATE "no such table": the database has no migrations yet.
const UNDEFINED_TABLE: &str = "42P01";
/// How long a background write waits for someone else's lock: after that it is an error and a
/// retry. Without a limit a `LOCK TABLE` forgotten in psql would silently stop the writer, and
/// batches would be lost in its channel.
const WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration failed: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("cannot serialize rule definition: {0}")]
    Json(#[from] serde_json::Error),
    #[error("database did not answer in time")]
    Timeout,
}

impl StorageError {
    /// The database works but rejected this particular query (unlike "unavailable").
    fn is_rejection(&self) -> bool {
        matches!(self, Self::Db(sqlx::Error::Database(_)))
    }

    /// Someone else's transaction holds the row: the database is fine, worth repeating a little
    /// later.
    pub fn is_lock_timeout(&self) -> bool {
        self.has_code(|code| code == LOCK_NOT_AVAILABLE)
    }

    /// The database cannot accept the values themselves (SQLSTATE class 22): a date out of range, a
    /// text with a zero byte. Repeating makes no sense.
    pub fn is_invalid_value(&self) -> bool {
        self.has_code(|code| code.starts_with("22"))
    }

    /// A value or a table constraint (class 23): the database will never accept this row.
    pub fn is_bad_row(&self) -> bool {
        self.is_invalid_value() || self.has_code(|code| code.starts_with("23"))
    }

    pub(crate) fn has_code(&self, test: impl Fn(&str) -> bool) -> bool {
        match self {
            Self::Db(sqlx::Error::Database(e)) => e.code().is_some_and(|code| test(&code)),
            _ => false,
        }
    }
}

/// Access to the database. Cheap to clone (there is a connection pool inside).
#[derive(Clone)]
pub struct Storage {
    pool: PgPool,
}

impl Storage {
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await?;
        Ok(Self { pool })
    }

    /// Closes the connections of the pool (of its clones too) and waits until they are closed.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// For tests (`#[sqlx::test]` gives a ready pool).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Applies the migrations from `migrations/` (embedded into the binary at compile time).
    pub async fn migrate(&self) -> Result<(), StorageError> {
        sqlx::migrate!("../../migrations").run(&self.pool).await?;
        Ok(())
    }

    /// A write transaction. People work in the database by hand too: someone else's unfinished
    /// transaction would hold a row or a table, and with it a background write or an HTTP request.
    /// An error and a retry are better if it has not been released within `lock_timeout`.
    async fn begin(
        &self,
        lock_timeout: Duration,
    ) -> Result<Transaction<'static, Postgres>, StorageError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query!(
            "SELECT set_config('lock_timeout', $1, true)",
            format!("{}ms", lock_timeout.as_millis()),
        )
        .fetch_one(&mut *tx)
        .await?;
        Ok(tx)
    }
}
