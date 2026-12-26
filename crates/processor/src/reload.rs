//! Rules without a restart: the database is the desired state, the rule engine is the actual one,
//! and this task periodically brings the second in line with the first. So a failure (the database
//! is down, the processor is busy) needs no special handling: the next pass reads the same set and
//! tries again.
//!
//! This task is the only one that reads the set, otherwise two edits in a row could be applied in
//! reverse order. Whoever has changed a rule and does not want to wait for the next pass asks for
//! an extra one ([`RuleReloader`]).

use std::future::Future;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use ventus_core::RuleSet;
use ventus_storage::{Storage, StorageError};

use crate::{ProcessorHandle, ticker};

/// Where to read the rules from. A separate trait, to test the reconciliation without a database.
/// `Sync`: the future holds `&self` across an `await` and has to be `Send`.
pub trait RuleSource: Send + Sync {
    fn rules(&self) -> impl Future<Output = Result<RuleSet, StorageError>> + Send;
}

impl RuleSource for Storage {
    async fn rules(&self) -> Result<RuleSet, StorageError> {
        Storage::rules(self).await
    }
}

/// How many requests for an extra pass may wait. One pass serves all that have piled up.
const REQUESTS_CAPACITY: usize = 64;

/// Requests to apply the rules without waiting for the next pass.
#[derive(Clone)]
pub struct RuleReloader(mpsc::Sender<oneshot::Sender<()>>);

/// The receiving side of [`RuleReloader`], for [`run_reloader`].
pub struct ReloadRequests(mpsc::Receiver<oneshot::Sender<()>>);

pub fn reload_channel() -> (RuleReloader, ReloadRequests) {
    let (tx, rx) = mpsc::channel(REQUESTS_CAPACITY);
    (RuleReloader(tx), ReloadRequests(rx))
}

impl RuleReloader {
    /// Waits until the engine applies the rules written to the database before the call, but no
    /// longer than `timeout`. `false`: the wait timed out; one of the next passes will apply the
    /// rules.
    pub async fn apply(&self, timeout: Duration) -> bool {
        let (done, applied) = oneshot::channel();
        // The queue is full, there is nothing to wait for: the next pass reads the whole set
        // anyway.
        if self.0.try_send(done).is_err() {
            return false;
        }
        matches!(tokio::time::timeout(timeout, applied).await, Ok(Ok(())))
    }
}

/// Reads the rules every `period` and on a request from `requests`, and if the set has changed,
/// hands it to the processor. `current` is the set the engine already works with. Ends on the stop
/// signal.
pub async fn run_reloader<S: RuleSource>(
    source: S,
    processor: ProcessorHandle,
    current: RuleSet,
    period: Duration,
    mut requests: ReloadRequests,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = ticker(period);
    let mut current = Some(current);
    let mut waiting = Vec::new();
    loop {
        tokio::select! {
            () = async {
                tokio::select! {
                    _ = ticker.tick() => {}
                    // The channel is closed (there is no one to ask): the timer remains.
                    Some(request) = requests.0.recv() => waiting.push(request),
                }
                // Only those who asked before the database was read: their edits are certainly in
                // this set.
                while let Ok(request) = requests.0.try_recv() {
                    waiting.push(request);
                }
                let applied = reload(&source, &processor, &mut current).await;
                for request in waiting.drain(..) {
                    // If it was not applied, the channel is simply dropped, and the waiting side
                    // learns that at once. A send error means that it has already timed out and
                    // left.
                    if applied {
                        let _ = request.send(());
                    }
                }
            } => {}
            _ = shutdown.changed() => {
                tracing::info!("rule reloader stops");
                return;
            }
        }
    }
}

/// One pass. `current` is the set the engine is certain to work with. If the processor did not
/// confirm the new one, it is unknown whether it was applied (there may have been no time to
/// answer), and `current` becomes `None`: the next pass sends the set in any case, even if the edit
/// has been reverted by then. Sending the same set again changes nothing. `true`: the engine works
/// with what is in the database now.
async fn reload<S: RuleSource>(
    source: &S,
    processor: &ProcessorHandle,
    current: &mut Option<RuleSet>,
) -> bool {
    let set = match source.rules().await {
        Ok(set) => set,
        Err(error) => {
            tracing::warn!(%error, "cannot read rules, keeping the current ones");
            return false;
        }
    };
    if current.as_ref() == Some(&set) {
        return true;
    }
    *current = None;
    match processor.reload_rules(set.clone()).await {
        Ok(()) => {
            *current = Some(set);
            true
        }
        Err(error) => {
            tracing::warn!(%error, "cannot apply changed rules, will retry");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::task::JoinHandle;
    use tokio::time::Instant;
    use ventus_core::{Direction, Metric, Rule, RuleId, RuleSpec, ThresholdSpec};

    use super::*;
    use crate::{Query, QueryError, query_channel};

    /// A table of rules that the test changes on the fly; `None`: the database is down.
    #[derive(Clone, Default)]
    struct FakeRules(Arc<Mutex<Option<RuleSet>>>);

    impl FakeRules {
        fn set(&self, rules: Option<RuleSet>) {
            *self.0.lock().expect("not poisoned") = rules;
        }
    }

    impl RuleSource for FakeRules {
        async fn rules(&self) -> Result<RuleSet, StorageError> {
            let rules = self.0.lock().expect("not poisoned").clone();
            rules.ok_or(StorageError::Db(sqlx::Error::PoolTimedOut))
        }
    }

    fn below(threshold: f32) -> RuleSet {
        RuleSet {
            rules: vec![Rule {
                id: RuleId::new("frost").expect("valid rule id"),
                spec: RuleSpec::Threshold(ThresholdSpec {
                    metric: Metric::Temperature,
                    direction: Direction::Below,
                    threshold,
                    hysteresis: 0.0,
                    debounce_secs: 0,
                    cooldown_secs: 0,
                    stations: None,
                }),
            }],
            ..RuleSet::default()
        }
    }

    const PERIOD: Duration = Duration::from_secs(60);
    /// The trial wait is longer than the period: a pass has certainly happened.
    const PASS: Duration = Duration::from_secs(61);

    /// A running reloader, whose engine works with `below(0.0)`, and the other ends of its channels.
    struct Running {
        reloader: RuleReloader,
        /// Requests to the processor: the test answers instead of it.
        queries: mpsc::Receiver<Query>,
        stop: watch::Sender<bool>,
        task: JoinHandle<()>,
    }

    fn start(source: impl RuleSource + 'static) -> Running {
        let (processor, queries) = query_channel(4);
        let (reloader, requests) = reload_channel();
        let (stop, shutdown) = watch::channel(false);
        let current = below(0.0);
        let task = tokio::spawn(run_reloader(
            source, processor, current, PERIOD, requests, shutdown,
        ));
        Running {
            reloader,
            queries: queries.0,
            stop,
            task,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn changed_rules_are_sent_until_confirmed_and_then_not_repeated() {
        let source = FakeRules::default();
        source.set(Some(below(0.0)));
        let Running {
            reloader,
            mut queries,
            stop,
            task,
        } = start(source.clone());
        // There is no one to ask for an extra pass: the timer is enough.
        drop(reloader);
        let mut next = async || match tokio::time::timeout(PASS, queries.recv()).await {
            Ok(Some(Query::ReloadRules { set, reply })) => Some((set, reply)),
            Ok(_) => panic!("only reloads are expected"),
            Err(_) => None,
        };
        let confirm = |reply: oneshot::Sender<Result<(), QueryError>>, result| {
            reply.send(result).expect("reloader waits for the reply");
        };

        assert!(next().await.is_none(), "nothing changed");

        // The processor is busy: the same set will come again.
        source.set(Some(below(-1.0)));
        for result in [Err(QueryError::Busy), Ok(())] {
            let (set, reply) = next().await.expect("changed set");
            assert_eq!(set, below(-1.0));
            confirm(reply, result);
        }
        assert!(next().await.is_none(), "confirmed set is not repeated");

        // The processor applied the set but had no time to answer, and the edit was reverted
        // meanwhile: the previous set has to be sent although it was the last "confirmed" one.
        source.set(Some(below(-5.0)));
        let (set, reply) = next().await.expect("changed set");
        assert_eq!(set, below(-5.0));
        drop(reply);
        source.set(Some(below(-1.0)));
        let (set, reply) = next().await.expect("reverted set");
        assert_eq!(set, below(-1.0));
        confirm(reply, Ok(()));

        // The database is down: the rules have not "disappeared", the engine keeps working with the
        // previous ones.
        source.set(None);
        assert!(next().await.is_none());
        source.set(Some(below(-2.0)));
        let (set, reply) = next().await.expect("changed set");
        assert_eq!(set, below(-2.0));
        confirm(reply, Ok(()));

        stop.send(true).expect("reloader is running");
        task.await.expect("no panic");
    }

    #[tokio::test(start_paused = true)]
    async fn requested_reload_does_not_wait_for_the_timer_and_reports_the_result() {
        const TIMEOUT: Duration = Duration::from_secs(2);
        let source = FakeRules::default();
        source.set(Some(below(0.0)));
        let Running {
            reloader,
            mut queries,
            stop,
            task,
        } = start(source.clone());
        let started = Instant::now();

        assert!(reloader.apply(TIMEOUT).await, "nothing to change");

        source.set(Some(below(-1.0)));
        let processor = async {
            for (expected, result) in [(-1.0, Ok(())), (-2.0, Err(QueryError::Busy))] {
                let Some(Query::ReloadRules { set, reply }) = queries.recv().await else {
                    panic!("only reloads are expected");
                };
                assert_eq!(set, below(expected));
                reply.send(result).expect("reloader waits for the reply");
            }
        };
        let client = async {
            assert!(reloader.apply(TIMEOUT).await, "applied");
            source.set(Some(below(-2.0)));
            assert!(!reloader.apply(TIMEOUT).await, "processor is busy");
            source.set(None);
            assert!(!reloader.apply(TIMEOUT).await, "database is down");
        };
        tokio::join!(processor, client);
        assert_eq!(started.elapsed(), Duration::ZERO, "nobody waited");

        // The processor is silent: we wait no longer than asked.
        source.set(Some(below(-3.0)));
        assert!(!reloader.apply(TIMEOUT).await);
        assert_eq!(started.elapsed(), TIMEOUT);

        stop.send(true).expect("reloader is running");
        task.await.expect("no panic");
        assert!(!reloader.apply(TIMEOUT).await, "reloader is gone");
    }

    /// Reading the database takes a second and returns what was there at the beginning.
    struct SlowRules(FakeRules);

    impl RuleSource for SlowRules {
        async fn rules(&self) -> Result<RuleSet, StorageError> {
            let set = self.0.rules().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            set
        }
    }

    #[tokio::test(start_paused = true)]
    async fn change_made_while_rules_are_being_read_waits_for_the_next_pass() {
        const TIMEOUT: Duration = Duration::from_secs(10);
        let source = FakeRules::default();
        source.set(Some(below(0.0)));
        let Running {
            reloader,
            mut queries,
            stop: _stop,
            ..
        } = start(SlowRules(source.clone()));
        let started = Instant::now();
        let early = async {
            assert!(reloader.apply(TIMEOUT).await);
            started.elapsed()
        };
        let late = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            source.set(Some(below(-1.0)));
            assert!(reloader.apply(TIMEOUT).await);
            started.elapsed()
        };
        let processor = async {
            let Some(Query::ReloadRules { set, reply }) = queries.recv().await else {
                panic!("only reloads are expected");
            };
            assert_eq!(set, below(-1.0));
            reply.send(Ok(())).expect("reloader waits for the reply");
        };
        let (early, late, ()) = tokio::join!(early, late, processor);
        assert_eq!((early.as_secs(), late.as_secs()), (1, 2));
    }
}
