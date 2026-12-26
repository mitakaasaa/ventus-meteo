//! Access to the monitor from the API: questions go through a bounded channel, the monitor task
//! answers.

use std::time::Duration;

use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use ventus_core::StationId;

use crate::state::{Monitor, SourceHealth, StationFilter, StationHealth, StationPage};

/// How long to wait for an answer: one batch keeps the monitor busy for a fraction of a second at
/// most.
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
/// How many requests may wait; the others are refused at once.
const QUERY_CAPACITY: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum QueryError {
    #[error("station monitor is busy")]
    Busy,
    /// The monitor has stopped or did not answer in time.
    #[error("station monitor is unavailable")]
    Unavailable,
}

#[derive(Debug)]
pub(crate) enum Query {
    Station {
        id: StationId,
        reply: oneshot::Sender<Option<StationHealth>>,
    },
    Page {
        filter: StationFilter,
        after: Option<StationId>,
        limit: usize,
        reply: oneshot::Sender<StationPage>,
    },
    Sources {
        reply: oneshot::Sender<Vec<SourceHealth>>,
    },
}

impl Query {
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Station { reply, .. } => reply.is_closed(),
            Self::Page { reply, .. } => reply.is_closed(),
            Self::Sources { reply } => reply.is_closed(),
        }
    }

    /// A send error means that the client no longer waits for the answer; if it had already stopped
    /// waiting, we do not compute it.
    pub(crate) fn answer(self, monitor: &Monitor, now: DateTime<Utc>) {
        if self.is_abandoned() {
            return;
        }
        match self {
            Self::Station { id, reply } => {
                let _ = reply.send(monitor.station(&id, now));
            }
            Self::Page {
                filter,
                after,
                limit,
                reply,
            } => {
                let _ = reply.send(monitor.page(filter, after.as_ref(), limit, now));
            }
            Self::Sources { reply } => {
                let _ = reply.send(monitor.sources(now));
            }
        }
    }
}

/// Access to the state of stations. Cheap to clone.
#[derive(Debug, Clone)]
pub struct MonitorHandle {
    tx: mpsc::Sender<Query>,
}

/// The receiving side; passed to [`run`](crate::run).
#[derive(Debug)]
pub struct QueryReceiver(pub(crate) mpsc::Receiver<Query>);

pub fn query_channel() -> (MonitorHandle, QueryReceiver) {
    let (tx, rx) = mpsc::channel(QUERY_CAPACITY);
    (MonitorHandle { tx }, QueryReceiver(rx))
}

impl MonitorHandle {
    pub async fn station(&self, id: StationId) -> Result<Option<StationHealth>, QueryError> {
        self.ask(|reply| Query::Station { id, reply }).await
    }

    /// [`Monitor::page`].
    pub async fn page(
        &self,
        filter: StationFilter,
        after: Option<StationId>,
        limit: usize,
    ) -> Result<StationPage, QueryError> {
        self.ask(|reply| Query::Page {
            filter,
            after,
            limit,
            reply,
        })
        .await
    }

    pub async fn sources(&self) -> Result<Vec<SourceHealth>, QueryError> {
        self.ask(|reply| Query::Sources { reply }).await
    }

    async fn ask<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> Query,
    ) -> Result<T, QueryError> {
        let (reply, answer) = oneshot::channel();
        self.tx.try_send(make(reply)).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => QueryError::Busy,
            mpsc::error::TrySendError::Closed(_) => QueryError::Unavailable,
        })?;
        match timeout(QUERY_TIMEOUT, answer).await {
            Ok(Ok(value)) => Ok(value),
            _ => Err(QueryError::Unavailable),
        }
    }
}
