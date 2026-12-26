//! Request limits: how often one client may ask.
//!
//! Without a key the limit belongs to the address, with a key to the user. Every request to `/v1/`
//! first goes through [`check`]: it finds out who is asking, takes the price of the request from
//! the allowance of this client, and passes the [`Caller`] on to the handler.
//!
//! The counters belong to one task ([`run`]); requests ask it through a channel. If the channel is
//! full, a request waits: the task answers in microseconds. After a restart everybody starts with
//! a full allowance.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::extract::{ConnectInfo, MatchedPath, Request, State};
use axum::http::{Extensions, HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tokio::sync::{Semaphore, mpsc, oneshot};
use ventus_core::UserName;
use ventus_storage::{KeyHash, Storage};

use crate::auth::{ApiKey, AuthError, Caller, request_key};
use crate::error::error;

/// An empty allowance is full again after this time.
const PERIOD: Duration = Duration::from_secs(60);

/// History is read from the database, so it costs more than an ordinary request.
const HISTORY_PATH: &str = "/v1/history/{station}";
const HISTORY_COST: u32 = 5;

/// Free for a user: whoever has got hold of a key and uses up the allowance must not keep the owner
/// from revoking it. After one success the key is wrong, so it cannot be repeated.
const LOGOUT_PATH: &str = "/v1/logout";

/// How many keys are looked up at the same time. It keeps most connections to the database (5 by
/// default) free for the handlers, and a flood of wrong keys cannot get far past its limit.
const KEY_LOOKUPS: usize = 2;

/// Longer than this a request does not wait for the owner of its key: current values are served
/// from memory and have to work while the database is down.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(2);

/// The lookup itself goes on after that, so that a wrong key is counted, but not forever: it holds
/// one of the [`KEY_LOOKUPS`].
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// The most clients remembered at once. Only clients of the last minute are, so this is reached
/// only in an attack from very many addresses. Clients that do not fit are not limited: refusing
/// them would let the attacker shut out everybody else.
const MAX_CLIENTS: usize = 100_000;

const QUEUE: usize = 1024;

const FORWARDED_FOR: &str = "x-forwarded-for";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Requests a minute without a key, for one address. Requests with a wrong key have a separate
    /// allowance of the same size. 0: no limit.
    pub anonymous_per_minute: u32,
    /// Requests a minute with a key, for all keys of a user together. 0: no limit.
    pub user_per_minute: u32,
    /// Proxies whose `X-Forwarded-For` is believed. From anybody else it is ignored: a client could
    /// write any address there.
    pub trusted_proxies: Vec<IpAddr>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            anonymous_per_minute: 60,
            user_per_minute: 600,
            trusted_proxies: Vec::new(),
        }
    }
}

impl Limits {
    /// Without limits.
    pub fn off() -> Self {
        Self {
            anonymous_per_minute: 0,
            user_per_minute: 0,
            trusted_proxies: Vec::new(),
        }
    }
}

/// Asks the task with the counters.
#[derive(Clone)]
pub struct RateLimiter {
    limits: Arc<Limits>,
    questions: mpsc::Sender<Question>,
    key_lookups: Arc<Semaphore>,
    proxy_warned: Arc<AtomicBool>,
}

/// The questions for [`run`].
pub struct Questions(mpsc::Receiver<Question>);

struct Question {
    client: Client,
    per_minute: u32,
    cost: u32,
    /// `false`: only look whether there is enough, take nothing.
    take: bool,
    answer: oneshot::Sender<Result<(), Duration>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Client {
    /// Without a key. For IPv6 the `/64` network: a client chooses the rest of the address itself.
    Address(IpAddr),
    /// Requests with a wrong key. Counted apart from [`Client::Address`]: whoever has used up the
    /// anonymous allowance can still come with a key.
    WrongKeys(IpAddr),
    User(UserName),
}

enum Refusal {
    /// The allowance is used up: how long to wait.
    Wait(Duration),
    /// The task with the counters is gone: the service is stopping.
    Stopped,
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let Self::Wait(wait) = self else {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "service is stopping".into(),
            );
        };
        let secs = whole_seconds(wait);
        let mut response = error(
            StatusCode::TOO_MANY_REQUESTS,
            format!("too many requests, try again in {secs} s"),
        );
        let headers = response.headers_mut();
        headers.insert(header::RETRY_AFTER, HeaderValue::from(secs));
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }
}

/// Rounded up: a client that waits exactly this long must not be refused again.
fn whole_seconds(wait: Duration) -> u64 {
    wait.as_secs() + u64::from(wait.subsec_nanos() > 0)
}

pub fn rate_limiter(limits: Limits) -> (RateLimiter, Questions) {
    let (questions, rx) = mpsc::channel(QUEUE);
    let limiter = RateLimiter {
        limits: Arc::new(limits),
        questions,
        key_lookups: Arc::new(Semaphore::new(KEY_LOOKUPS)),
        proxy_warned: Arc::default(),
    };
    (limiter, Questions(rx))
}

/// Keeps the counters. Ends when every [`RateLimiter`] is gone.
pub async fn run(Questions(mut questions): Questions) {
    let mut allowances = Allowances::new(Instant::now());
    while let Some(q) = questions.recv().await {
        let answer = allowances.ask(q.client, q.per_minute, q.cost, q.take, Instant::now());
        // The client may have closed the connection meanwhile.
        let _ = q.answer.send(answer);
    }
}

/// How much every client has left. An allowance refills evenly and is full after [`PERIOD`], so one
/// moment describes it: when it will be full again. A client whose moment has passed does not
/// differ from one we have never seen, and is forgotten.
struct Allowances {
    full_at: HashMap<Client, Instant>,
    cleaned_at: Instant,
}

impl Allowances {
    fn new(now: Instant) -> Self {
        Self {
            full_at: HashMap::new(),
            cleaned_at: now,
        }
    }

    /// `Err`: there is not enough left, wait this long.
    fn ask(
        &mut self,
        client: Client,
        per_minute: u32,
        cost: u32,
        take: bool,
        now: Instant,
    ) -> Result<(), Duration> {
        if per_minute == 0 {
            return Ok(());
        }
        self.clean(now);
        let known = self.full_at.get(&client).copied();
        // A price above the whole allowance could never be paid.
        let price = PERIOD * cost.min(per_minute) / per_minute;
        let full_at = known.map_or(now, |at| at.max(now)) + price;
        let until_full = full_at.duration_since(now);
        if until_full > PERIOD {
            return Err(until_full - PERIOD);
        }
        if take && (known.is_some() || self.full_at.len() < MAX_CLIENTS) {
            self.full_at.insert(client, full_at);
        }
        Ok(())
    }

    /// Once a period; when there is no more room, once a second.
    fn clean(&mut self, now: Instant) {
        let pause = if self.full_at.len() < MAX_CLIENTS {
            PERIOD
        } else {
            Duration::from_secs(1)
        };
        if now.duration_since(self.cleaned_at) < pause {
            return;
        }
        self.cleaned_at = now;
        self.full_at.retain(|_, full_at| *full_at > now);
        // After an attack the memory is given back.
        self.full_at.shrink_to(self.full_at.len() * 2);
    }
}

impl RateLimiter {
    async fn ask(&self, client: Client, cost: u32, take: bool) -> Result<(), Refusal> {
        let per_minute = match client {
            Client::User(_) => self.limits.user_per_minute,
            Client::Address(_) | Client::WrongKeys(_) => self.limits.anonymous_per_minute,
        };
        if per_minute == 0 {
            return Ok(());
        }
        let (answer, answered) = oneshot::channel();
        let question = Question {
            client,
            per_minute,
            cost,
            take,
            answer,
        };
        if self.questions.send(question).await.is_err() {
            return Err(Refusal::Stopped);
        }
        match answered.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(wait)) => Err(Refusal::Wait(wait)),
            Err(_) => Err(Refusal::Stopped),
        }
    }

    async fn take(&self, client: Client, cost: u32) -> Result<(), Refusal> {
        self.ask(client, cost, true).await
    }

    /// The address to count by.
    fn address(&self, extensions: &Extensions, headers: &HeaderMap) -> IpAddr {
        // `serve` always gives the address. Without it (a router in a test) all share one.
        let peer = extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED), |ConnectInfo(peer)| {
                peer.ip().to_canonical()
            });
        let trusted = &self.limits.trusted_proxies;
        if is_local(peer)
            && !trusted.contains(&peer)
            && self.limits.anonymous_per_minute > 0
            && headers.contains_key(FORWARDED_FOR)
            && !self.proxy_warned.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                %peer,
                "requests come through a proxy that is not trusted: all its clients share one \
                 request limit, see WEATHERD_HTTP_TRUSTED_PROXIES"
            );
        }
        network(forwarded_for(peer, headers, trusted))
    }

    /// Whose key it is. A wrong key is taken from the allowance of the address, and when that is
    /// used up, the database is not asked any more.
    async fn identify(
        &self,
        key: &ApiKey,
        address: IpAddr,
        storage: Option<Storage>,
    ) -> Result<Caller, Response> {
        let Some(storage) = storage else {
            return Ok(Caller::NoDatabase);
        };
        let lookup = async {
            // The semaphore is never closed; without a permit we would only be less strict.
            let permit = Arc::clone(&self.key_lookups).acquire_owned().await.ok();
            // A task of its own: if the client closes the connection, the request is dropped here,
            // but a wrong key must still be counted, and the permit has to be held for as long as
            // the connection to the database is busy. The permits limit the number of tasks.
            let limiter = self.clone();
            let hash = key.hash();
            tokio::spawn(async move {
                let _permit = permit;
                limiter.look_up(&hash, address, &storage).await
            })
            .await
        };
        match tokio::time::timeout(ANSWER_TIMEOUT, lookup).await {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => {
                tracing::error!(error = %e, "looking up an api key failed");
                Ok(Caller::DatabaseFailed)
            }
            Err(_) => {
                tracing::warn!("looking up an api key takes too long");
                Ok(Caller::DatabaseFailed)
            }
        }
    }

    /// Runs under a permit: of a thousand wrong keys at once, only the allowed ones and the few
    /// that are already being looked up reach the database.
    async fn look_up(
        &self,
        hash: &KeyHash,
        address: IpAddr,
        storage: &Storage,
    ) -> Result<Caller, Response> {
        self.ask(Client::WrongKeys(address), 1, false)
            .await
            .map_err(Refusal::into_response)?;
        match tokio::time::timeout(LOOKUP_TIMEOUT, storage.user_by_key(hash)).await {
            Ok(Ok(Some(name))) => Ok(Caller::User(name)),
            Ok(Ok(None)) => Err(self.wrong_key(address).await),
            Ok(Err(e)) => {
                tracing::error!(error = %e, "cannot look up an api key");
                Ok(Caller::DatabaseFailed)
            }
            Err(_) => {
                tracing::error!("the database does not answer whose an api key is");
                Ok(Caller::DatabaseFailed)
            }
        }
    }

    async fn wrong_key(&self, address: IpAddr) -> Response {
        match self.take(Client::WrongKeys(address), 1).await {
            Ok(()) => AuthError::InvalidKey.into_response(),
            Err(refusal) => refusal.into_response(),
        }
    }
}

/// The client behind trusted proxies. Every proxy adds the address it was called from at the end,
/// so we read from the end up to the first address that is not a trusted proxy: what stands before
/// it was written by the client.
fn forwarded_for(peer: IpAddr, headers: &HeaderMap, trusted: &[IpAddr]) -> IpAddr {
    if !trusted.contains(&peer) {
        return peer;
    }
    let values = headers.get_all(FORWARDED_FOR).iter().rev();
    // Bytes: something unreadable written by the client must not hide what the proxy has added.
    for hop in values.flat_map(|value| value.as_bytes().rsplit(|b| *b == b',')) {
        let hop = str::from_utf8(hop).unwrap_or_default();
        let Ok(address) = hop.trim().parse::<IpAddr>() else {
            return peer;
        };
        let address = address.to_canonical();
        if !trusted.contains(&address) {
            return address;
        }
    }
    peer
}

/// On this host or in a private network: where one's own proxy usually is. A client from the
/// internet can send `X-Forwarded-For` too, and that says nothing about a proxy.
fn is_local(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private(),
        IpAddr::V6(v6) => v6.is_loopback() || v6.is_unique_local(),
    }
}

/// IPv4: the address itself, IPv6: its `/64` network.
fn network(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V4(_) => address,
        IpAddr::V6(v6) => Ipv6Addr::from_bits(v6.to_bits() & (u128::MAX << 64)).into(),
    }
}

#[derive(Clone)]
pub(crate) struct Gate {
    pub(crate) limiter: RateLimiter,
    pub(crate) storage: Option<Storage>,
}

/// Middleware of all `/v1/` endpoints.
pub(crate) async fn check(State(gate): State<Gate>, mut request: Request, next: Next) -> Response {
    let Gate { limiter, storage } = gate;
    let address = limiter.address(request.extensions(), request.headers());
    let caller = match request_key(request.headers()) {
        Ok(None) => Caller::Anonymous,
        Ok(Some(key)) => match limiter.identify(&key, address, storage).await {
            Ok(caller) => caller,
            Err(response) => return response,
        },
        Err(_) => return limiter.wrong_key(address).await,
    };
    let client = match &caller {
        Caller::User(name) => Client::User(name.clone()),
        // The owner of the key is unknown while the database is down: the lower limit applies.
        Caller::Anonymous | Caller::NoDatabase | Caller::DatabaseFailed => Client::Address(address),
    };
    let path = request.extensions().get::<MatchedPath>();
    let cost = match path.map(MatchedPath::as_str) {
        Some(HISTORY_PATH) => HISTORY_COST,
        Some(LOGOUT_PATH) if matches!(client, Client::User(_)) => 0,
        _ => 1,
    };
    if let Err(refusal) = limiter.take(client, cost).await {
        return refusal.into_response();
    }
    request.extensions_mut().insert(caller);
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().expect("valid address")
    }

    fn client(n: u32) -> Client {
        Client::Address(Ipv4Addr::from_bits(n).into())
    }

    #[test]
    fn a_burst_is_allowed_and_then_refills_evenly() {
        let start = Instant::now();
        let mut allowances = Allowances::new(start);
        let mut take = |n, cost, at| allowances.ask(client(n), 60, cost, true, start + at);
        let sec = Duration::from_secs;
        for _ in 0..60 {
            assert_eq!(take(1, 1, sec(0)), Ok(()));
        }
        assert_eq!(take(1, 1, sec(0)), Err(sec(1)));
        assert_eq!(take(1, 5, sec(0)), Err(sec(5)));
        assert_eq!(take(2, 1, sec(0)), Ok(()), "others are not affected");
        // A refused request takes nothing.
        assert_eq!(take(1, 1, sec(1)), Ok(()));
        assert_eq!(take(1, 1, sec(1)), Err(sec(1)));
        assert_eq!(take(1, 5, sec(6)), Ok(()));
        // More than a full allowance is never saved up.
        for _ in 0..12 {
            assert_eq!(take(1, 5, sec(1000)), Ok(()));
        }
        assert!(take(1, 1, sec(1000)).is_err());
    }

    #[test]
    fn looking_takes_nothing_and_a_high_price_can_be_paid() {
        let now = Instant::now();
        let mut allowances = Allowances::new(now);
        for _ in 0..10 {
            assert_eq!(allowances.ask(client(1), 1, 1, false, now), Ok(()));
        }
        assert!(allowances.full_at.is_empty());
        assert_eq!(allowances.ask(client(1), 3, 5, true, now), Ok(()));
        assert!(allowances.ask(client(1), 3, 1, false, now).is_err());
        for _ in 0..10 {
            assert_eq!(allowances.ask(client(2), 0, 1, true, now), Ok(()), "off");
        }
    }

    #[test]
    fn memory_is_limited() {
        let start = Instant::now();
        let mut allowances = Allowances::new(start);
        let max = u32::try_from(MAX_CLIENTS).expect("small");
        for n in 0..max + 10 {
            assert_eq!(allowances.ask(client(n), 1, 1, true, start), Ok(()));
        }
        assert_eq!(allowances.full_at.len(), MAX_CLIENTS);
        assert!(
            allowances.ask(client(0), 1, 1, true, start).is_err(),
            "known clients stay limited"
        );
        let later = start + PERIOD;
        assert_eq!(allowances.ask(client(0), 1, 1, true, later), Ok(()));
        assert_eq!(allowances.full_at.len(), 1);
        assert!(allowances.full_at.capacity() < 1000);
    }

    #[test]
    fn seconds_are_rounded_up() {
        assert_eq!(whole_seconds(Duration::from_millis(1)), 1);
        assert_eq!(whole_seconds(Duration::from_secs(2)), 2);
        assert_eq!(whole_seconds(Duration::from_millis(2001)), 3);
    }

    #[test]
    fn forwarded_address_is_believed_only_from_a_trusted_proxy() {
        let proxy = ip("127.0.0.1");
        let resolve = |peer: &str, values: &[&str], trusted: &[IpAddr]| {
            let mut headers = HeaderMap::new();
            for value in values {
                let value = HeaderValue::from_bytes(value.as_bytes()).expect("valid");
                headers.append(FORWARDED_FOR, value);
            }
            forwarded_for(ip(peer), &headers, trusted).to_string()
        };
        let trusted = [proxy, ip("10.0.0.2")];
        for (peer, values, expected) in [
            ("127.0.0.1", &["203.0.113.7"][..], "203.0.113.7"),
            // The client wrote the first address itself.
            ("127.0.0.1", &["198.51.100.1, 203.0.113.7"], "203.0.113.7"),
            ("127.0.0.1", &["198.51.100.1", "203.0.113.7"], "203.0.113.7"),
            ("127.0.0.1", &["203.0.113.7, 10.0.0.2"], "203.0.113.7"),
            ("127.0.0.1", &["::ffff:203.0.113.7"], "203.0.113.7"),
            ("127.0.0.1", &["203.0.113.7, unknown"], "127.0.0.1"),
            ("127.0.0.1", &["ÿ, 203.0.113.7"], "203.0.113.7"),
            ("127.0.0.1", &[], "127.0.0.1"),
            ("192.0.2.5", &["203.0.113.7"], "192.0.2.5"),
        ] {
            assert_eq!(resolve(peer, values, &trusted), expected, "{values:?}");
        }
        assert_eq!(resolve("127.0.0.1", &["203.0.113.7"], &[]), "127.0.0.1");
    }

    #[test]
    fn own_proxies_are_local() {
        for address in ["127.0.0.1", "172.18.0.2", "::1", "fd00::2"] {
            assert!(is_local(ip(address)), "{address}");
        }
        for address in ["203.0.113.7", "2001:db8::1"] {
            assert!(!is_local(ip(address)), "{address}");
        }
    }

    #[test]
    fn ipv6_is_counted_by_network() {
        assert_eq!(network(ip("2001:db8:1:2:3:4:5:6")), ip("2001:db8:1:2::"));
        assert_eq!(network(ip("203.0.113.7")), ip("203.0.113.7"));
    }
}
