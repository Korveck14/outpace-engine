//! Process-wide bounded native hostname resolution for tracker and DHT discovery.
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const WORKERS: usize = 4;
const QUEUED: usize = 8;
/// One discovery run may hold every worker but one. A lower cap would let two dead hostnames
/// keep the healthy trackers of the same run waiting while other workers sit idle.
const PER_SCOPE_RUNNING: usize = WORKERS - 1;
const PER_SCOPE_QUEUED: usize = QUEUED / 2;
/// Only a lookup that held a worker this long without an answer is remembered as failed. A
/// quick failure costs the workers nothing, and may only mean that the network is not up yet.
const SLOW_LOOKUP: Duration = Duration::from_secs(1);
const NEGATIVE_TTL: Duration = Duration::from_secs(60);
const MAX_NEGATIVE_ENTRIES: usize = 256;
/// Positive DNS cache TTL. Avoids repeating blocking `getaddrinfo` syscalls for tracker and DHT
/// router hostnames across warm zaps and periodic announces.
const POSITIVE_TTL: Duration = Duration::from_secs(60);
const MAX_POSITIVE_ENTRIES: usize = 256;
/// Maximum concurrent callers coalesced onto one in-flight lookup for the same hostname.
const MAX_COALESCED_WAITERS: usize = 32;
const MAX_HOST: usize = 256;
const MAX_ADDRESSES: usize = 16;
type Operation = dyn Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync;
type Reply = tokio::sync::oneshot::Sender<io::Result<Vec<SocketAddr>>>;
struct Request {
    id: u64,
    scope: Option<u64>,
    host: String,
    coalesce_key: Option<String>,
    reply: Option<Reply>,
}
struct Running {
    id: u64,
    scope: Option<u64>,
    coalesce_key: Option<String>,
    started: Instant,
}
struct InFlightWaiter {
    id: u64,
    port: u16,
    reply: Reply,
}
struct InFlight {
    had_scoped: bool,
    waiters: Vec<InFlightWaiter>,
}
/// The name in `host:port`. The port plays no part in the lookup.
fn hostname(host: &str) -> &str {
    host.rsplit_once(':').map_or(host, |(name, _)| name)
}
fn canonical_hostname(host: &str) -> String {
    hostname(host).to_ascii_lowercase()
}
fn split_host_port(host: &str) -> Option<(String, u16)> {
    let (name, port) = host.rsplit_once(':')?;
    if name.is_empty() || name.starts_with('[') {
        return None;
    }
    let port = port.parse::<u16>().ok()?;
    Some((name.to_ascii_lowercase(), port))
}
#[derive(Default)]
struct State {
    queue: VecDeque<Request>,
    next_id: u64,
    next_scope: u64,
    /// The lookups that hold a worker now, at most [`WORKERS`].
    running: Vec<Running>,
    /// Coalesced waiters for queued or running lookups keyed by lowercased hostname.
    in_flight: HashMap<String, InFlight>,
    /// Positive DNS cache keyed by lowercased hostname -> (IPs, expiry).
    resolved_hosts: HashMap<String, (Vec<IpAddr>, Instant)>,
    /// Tracker hostnames to leave alone, and until when.
    failed_hosts: HashMap<String, Instant>,
    workers: usize,
    stop: bool,
    #[cfg(test)]
    peak_running: usize,
    #[cfg(test)]
    peak_queued: usize,
}
impl State {
    fn cached_ips(&mut self, canonical_host: &str, now: Instant) -> Option<Vec<IpAddr>> {
        self.resolved_hosts.retain(|_, (_, expires)| *expires > now);
        self.resolved_hosts
            .get(canonical_host)
            .map(|(ips, _)| ips.clone())
    }
    fn remember_positive(
        &mut self,
        canonical_host: String,
        ips: Vec<IpAddr>,
        now: Instant,
        ttl: Duration,
    ) {
        if ips.is_empty() || ttl.is_zero() {
            return;
        }
        self.resolved_hosts.retain(|_, (_, expires)| *expires > now);
        if self.resolved_hosts.len() >= MAX_POSITIVE_ENTRIES
            && !self.resolved_hosts.contains_key(&canonical_host)
        {
            if let Some(oldest) = self
                .resolved_hosts
                .iter()
                .min_by_key(|(_, (_, expires))| *expires)
                .map(|(key, _)| key.clone())
            {
                self.resolved_hosts.remove(&oldest);
            }
        }
        self.resolved_hosts.insert(canonical_host, (ips, now + ttl));
    }
    fn is_negatively_cached(&mut self, canonical_host: &str, now: Instant) -> bool {
        self.failed_hosts.retain(|_, expires| *expires > now);
        self.failed_hosts.contains_key(canonical_host)
    }
    fn remember_failure(&mut self, canonical_host: &str, now: Instant) {
        self.failed_hosts.retain(|_, expires| *expires > now);
        if self.failed_hosts.len() >= MAX_NEGATIVE_ENTRIES
            && !self.failed_hosts.contains_key(canonical_host)
        {
            if let Some(oldest) = self
                .failed_hosts
                .iter()
                .min_by_key(|(_, expires)| **expires)
                .map(|(key, _)| key.clone())
            {
                self.failed_hosts.remove(&oldest);
            }
        }
        self.failed_hosts
            .insert(canonical_host.to_owned(), now + NEGATIVE_TTL);
    }
    fn prune_dead_queued(&mut self) {
        let mut idx = 0;
        while idx < self.queue.len() {
            let dead = if let Some(key) = &self.queue[idx].coalesce_key {
                if let Some(entry) = self.in_flight.get_mut(key) {
                    entry.waiters.retain(|waiter| !waiter.reply.is_closed());
                    if entry.waiters.is_empty() {
                        self.in_flight.remove(key);
                        true
                    } else {
                        false
                    }
                } else {
                    true
                }
            } else {
                self.queue[idx]
                    .reply
                    .as_ref()
                    .is_none_or(tokio::sync::oneshot::Sender::is_closed)
            };
            if dead {
                self.queue.remove(idx);
            } else {
                idx += 1;
            }
        }
    }
    fn scope_can_run(&self, scope: Option<u64>) -> bool {
        match scope {
            None => true,
            Some(_) => {
                let held = self.running.iter().filter(|r| r.scope == scope).count();
                held < PER_SCOPE_RUNNING
            }
        }
    }
}
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    operation: Arc<Operation>,
    slow_lookup: Duration,
    positive_ttl: Duration,
}
struct Service {
    shared: Arc<Shared>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}
#[derive(Clone)]
pub(crate) struct Resolver {
    service: Arc<Service>,
}

// Dropping the caller removes only still-queued work. A running syscall belongs to its
// physical worker until it returns, regardless of the async deadline or receiver lifetime.
struct QueuedCancellation<'a> {
    shared: &'a Shared,
    id: u64,
    scope: Option<u64>,
    host: &'a str,
    coalesce_key: Option<String>,
}
impl Drop for QueuedCancellation<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap();
        let now = Instant::now();
        if let Some(key) = &self.coalesce_key {
            let mut emptied = false;
            if let Some(entry) = state.in_flight.get_mut(key) {
                entry.waiters.retain(|waiter| waiter.id != self.id);
                emptied = entry.waiters.is_empty();
            }
            if emptied {
                if let Some(pos) = state
                    .queue
                    .iter()
                    .position(|request| request.coalesce_key.as_deref() == Some(key.as_str()))
                {
                    state.queue.remove(pos);
                    state.in_flight.remove(key);
                    return;
                }
            }
            // Still running means that the caller gave up on it. A run also ends early when it has
            // enough peers, so only a lookup that was already slow says anything about its host.
            let gave_up = self.scope.is_some()
                && state.running.iter().any(|running| {
                    running.coalesce_key.as_deref() == Some(key.as_str())
                        && now.duration_since(running.started) >= self.shared.slow_lookup
                });
            if gave_up {
                state.remember_failure(key, now);
            }
        } else {
            state.queue.retain(|request| request.id != self.id);
            let gave_up = self.scope.is_some()
                && state.running.iter().any(|running| {
                    running.id == self.id
                        && now.duration_since(running.started) >= self.shared.slow_lookup
                });
            if gave_up {
                let key = canonical_hostname(self.host);
                state.remember_failure(&key, now);
            }
        }
    }
}
impl Resolver {
    pub(crate) fn global() -> Self {
        static RESOLVER: OnceLock<Resolver> = OnceLock::new();
        RESOLVER
            .get_or_init(|| {
                Self::new(Arc::new(|host| {
                    host.to_socket_addrs()
                        .map(|addresses| addresses.take(MAX_ADDRESSES).collect())
                }))
            })
            .clone()
    }
    fn new(operation: Arc<Operation>) -> Self {
        Self::with_slow_lookup(operation, SLOW_LOOKUP)
    }
    fn with_slow_lookup(operation: Arc<Operation>, slow_lookup: Duration) -> Self {
        Self::with_options(operation, slow_lookup, POSITIVE_TTL)
    }
    fn with_options(
        operation: Arc<Operation>,
        slow_lookup: Duration,
        positive_ttl: Duration,
    ) -> Self {
        Self::with_spawner(operation, slow_lookup, positive_ttl, |task| {
            std::thread::Builder::new()
                .name("discovery-resolver".into())
                .spawn(task)
        })
    }
    fn with_spawner(
        operation: Arc<Operation>,
        slow_lookup: Duration,
        positive_ttl: Duration,
        spawn: impl Fn(Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>>,
    ) -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::new(State::default()),
            wake: Condvar::new(),
            operation,
            slow_lookup,
            positive_ttl,
        });
        let mut handles = Vec::with_capacity(WORKERS);
        for _ in 0..WORKERS {
            let work = shared.clone();
            if let Ok(handle) = spawn(Box::new(move || worker(work))) {
                handles.push(handle);
            }
        }
        shared.state.lock().unwrap().workers = handles.len();
        Self {
            service: Arc::new(Service {
                shared,
                handles: Mutex::new(handles),
            }),
        }
    }
    /// An identity for one discovery run, to pass to [`Self::lookup_scoped`].
    pub(crate) fn next_scope(&self) -> u64 {
        let mut state = self.service.shared.state.lock().unwrap();
        let scope = state.next_scope;
        state.next_scope = state.next_scope.wrapping_add(1);
        scope
    }
    pub(crate) async fn lookup(&self, host: &str) -> io::Result<Vec<SocketAddr>> {
        self.lookup_scoped(None, host).await
    }
    /// [`Self::lookup`] for the trackers of one discovery run. Their hostnames come from
    /// untrusted metadata, so a run is bounded to its share of the workers and a hostname that
    /// was slow to fail is refused for [`NEGATIVE_TTL`]. Neither applies without a scope: the
    /// DHT routers and catalog hosts are a short fixed list that must be retried at once.
    pub(crate) async fn lookup_scoped(
        &self,
        scope: Option<u64>,
        host: &str,
    ) -> io::Result<Vec<SocketAddr>> {
        if host.len() > MAX_HOST {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "resolver hostname too long",
            ));
        }
        if let Ok(address) = host.parse() {
            return Ok(vec![address]);
        }
        let parsed = split_host_port(host);
        let (reply, receive) = tokio::sync::oneshot::channel();
        let shared = &self.service.shared;
        let (id, coalesce_key, should_wake) = {
            let mut state = shared.state.lock().unwrap();
            let now = Instant::now();
            if let Some((ref key, port)) = parsed {
                if let Some(ips) = state.cached_ips(key, now) {
                    return Ok(ips
                        .into_iter()
                        .map(|ip| SocketAddr::new(ip, port))
                        .collect());
                }
                if scope.is_some() && state.is_negatively_cached(key, now) {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "hostname resolution recently failed",
                    ));
                }
                if state.in_flight.contains_key(key) {
                    if state.stop || state.workers == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "discovery resolver unavailable or overloaded",
                        ));
                    }
                    let id = state.next_id;
                    let entry = state.in_flight.get_mut(key).unwrap();
                    entry.waiters.retain(|waiter| !waiter.reply.is_closed());
                    if entry.waiters.len() >= MAX_COALESCED_WAITERS {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "discovery resolver unavailable or overloaded",
                        ));
                    }
                    if scope.is_some() {
                        entry.had_scoped = true;
                    }
                    entry.waiters.push(InFlightWaiter { id, port, reply });
                    state.next_id = state.next_id.wrapping_add(1);
                    let mut upgraded = false;
                    if let Some(queued) = state
                        .queue
                        .iter_mut()
                        .find(|req| req.coalesce_key.as_deref() == Some(key.as_str()))
                    {
                        if queued.scope.is_some() && queued.scope != scope {
                            queued.scope = None;
                            upgraded = true;
                        }
                    }
                    (id, Some(key.clone()), upgraded)
                } else {
                    state.prune_dead_queued();
                    let scope_queued = scope
                        .map(|s| state.queue.iter().filter(|r| r.scope == Some(s)).count())
                        .unwrap_or(0);
                    if state.stop
                        || state.workers == 0
                        || state.queue.len() >= QUEUED
                        || (scope.is_some() && scope_queued >= PER_SCOPE_QUEUED)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "discovery resolver unavailable or overloaded",
                        ));
                    }
                    let id = state.next_id;
                    state.next_id = state.next_id.wrapping_add(1);
                    state.in_flight.insert(
                        key.clone(),
                        InFlight {
                            had_scoped: scope.is_some(),
                            waiters: vec![InFlightWaiter { id, port, reply }],
                        },
                    );
                    state.queue.push_back(Request {
                        id,
                        scope,
                        host: host.to_owned(),
                        coalesce_key: Some(key.clone()),
                        reply: None,
                    });
                    #[cfg(test)]
                    {
                        state.peak_queued = state.peak_queued.max(state.queue.len());
                    }
                    (id, Some(key.clone()), true)
                }
            } else {
                let key = canonical_hostname(host);
                if scope.is_some() && state.is_negatively_cached(&key, now) {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "hostname resolution recently failed",
                    ));
                }
                state.prune_dead_queued();
                let scope_queued = scope
                    .map(|s| state.queue.iter().filter(|r| r.scope == Some(s)).count())
                    .unwrap_or(0);
                if state.stop
                    || state.workers == 0
                    || state.queue.len() >= QUEUED
                    || (scope.is_some() && scope_queued >= PER_SCOPE_QUEUED)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "discovery resolver unavailable or overloaded",
                    ));
                }
                let id = state.next_id;
                state.next_id = state.next_id.wrapping_add(1);
                state.queue.push_back(Request {
                    id,
                    scope,
                    host: host.to_owned(),
                    coalesce_key: None,
                    reply: Some(reply),
                });
                #[cfg(test)]
                {
                    state.peak_queued = state.peak_queued.max(state.queue.len());
                }
                (id, None, true)
            }
        };
        let _cancel = QueuedCancellation {
            shared,
            id,
            scope,
            host,
            coalesce_key,
        };
        if should_wake {
            shared.wake.notify_one();
        }
        receive
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::Interrupted, "discovery resolver stopped"))?
    }
    #[cfg(test)]
    pub(crate) fn controlled(
        operation: impl Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync + 'static,
    ) -> Self {
        Self::new(Arc::new(operation))
    }
    #[cfg(test)]
    pub(crate) async fn finish_controlled(&self) {
        {
            let mut state = self.service.shared.state.lock().unwrap();
            state.stop = true;
            state.queue.clear();
            state.in_flight.clear();
        }
        self.service.shared.wake.notify_all();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if self
                    .service
                    .handles
                    .lock()
                    .unwrap()
                    .iter()
                    .all(JoinHandle::is_finished)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("released controlled resolver workers must become terminal");
        for handle in self.service.handles.lock().unwrap().drain(..) {
            handle.join().unwrap();
        }
    }
}
fn worker(shared: Arc<Shared>) {
    loop {
        let (request, started) = {
            let mut state = shared.state.lock().unwrap();
            loop {
                if state.stop {
                    return;
                }
                state.prune_dead_queued();
                if let Some(index) = state
                    .queue
                    .iter()
                    .position(|request| state.scope_can_run(request.scope))
                {
                    let request = state.queue.remove(index).unwrap();
                    let started = Instant::now();
                    state.running.push(Running {
                        id: request.id,
                        scope: request.scope,
                        coalesce_key: request.coalesce_key.clone(),
                        started,
                    });
                    #[cfg(test)]
                    {
                        state.peak_running = state.peak_running.max(state.running.len());
                    }
                    break (request, started);
                }
                state = shared.wake.wait(state).unwrap();
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (shared.operation)(&request.host)
        }))
        .unwrap_or_else(|_| Err(io::Error::other("native resolver panicked")))
        .map(|mut addresses| {
            addresses.truncate(MAX_ADDRESSES);
            addresses
        });
        let coalesced_waiters = {
            let mut state = shared.state.lock().unwrap();
            state.running.retain(|running| running.id != request.id);
            let now = Instant::now();
            if let Some(key) = request.coalesce_key {
                let entry = state.in_flight.remove(&key);
                let had_scoped =
                    entry.as_ref().is_some_and(|e| e.had_scoped) || request.scope.is_some();
                match &result {
                    Ok(addrs) if !addrs.is_empty() => {
                        // Any usable answer clears negative cache entries, regardless of scope.
                        state.failed_hosts.remove(&key);
                        let ips: Vec<IpAddr> = addrs.iter().map(SocketAddr::ip).collect();
                        state.remember_positive(key, ips, now, shared.positive_ttl);
                    }
                    Ok(_) => {}
                    Err(_) if had_scoped && now.duration_since(started) >= shared.slow_lookup => {
                        state.remember_failure(&key, now);
                    }
                    Err(_) => {}
                }
                Some(entry.map(|e| e.waiters).unwrap_or_default())
            } else {
                let key = canonical_hostname(&request.host);
                if result.is_ok() {
                    state.failed_hosts.remove(&key);
                } else if request.scope.is_some()
                    && now.duration_since(started) >= shared.slow_lookup
                {
                    state.remember_failure(&key, now);
                }
                None
            }
        };
        // This worker takes the next request itself, so the freed share needs no wake-up.
        if let Some(waiters) = coalesced_waiters {
            match result {
                Ok(addrs) => {
                    let ips: Vec<IpAddr> = addrs.iter().map(SocketAddr::ip).collect();
                    for waiter in waiters {
                        let mapped = ips
                            .iter()
                            .map(|&ip| SocketAddr::new(ip, waiter.port))
                            .collect();
                        let _ = waiter.reply.send(Ok(mapped));
                    }
                }
                Err(err) => {
                    let kind = err.kind();
                    let msg = err.to_string();
                    for waiter in waiters {
                        let _ = waiter.reply.send(Err(io::Error::new(kind, msg.clone())));
                    }
                }
            }
        } else if let Some(reply) = request.reply {
            let _ = reply.send(result);
        }
    }
}
// The global service owns its fixed handles until process termination. It never joins a
// potentially stalled NSS call during async stream/runtime shutdown, and never replaces one.
impl Drop for Service {
    fn drop(&mut self) {
        {
            let mut state = self.shared.state.lock().unwrap();
            state.stop = true;
            state.queue.clear();
            state.in_flight.clear();
        }
        self.shared.wake.notify_all();
        let handles = self.handles.get_mut().unwrap();
        for index in (0..handles.len()).rev() {
            if handles[index].is_finished() {
                let _ = handles.swap_remove(index).join();
            }
        }
        // Production's OnceLock owner lives for the process. Controlled instances must call
        // finish_controlled after releasing their native operations to collect real terminals.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_tracker_and_dht_generations_keep_native_resolver_capacity() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let started = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::controlled({
            let gate = gate.clone();
            let started = started.clone();
            let completed = completed.clone();
            move |_| {
                started.fetch_add(1, Ordering::SeqCst);
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                completed.fetch_add(1, Ordering::SeqCst);
                Ok(vec!["127.0.0.1:1".parse().unwrap()])
            }
        });
        // Successive short-lived caller generations share the same actual resolver boundary.
        // Half use tracker policy resolution and half the production DHT bootstrap helper.
        for _ in 0..3 {
            let mut callers = tokio::task::JoinSet::new();
            for i in 0..8 {
                let resolver = resolver.clone();
                callers.spawn(async move {
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(50);
                    if i % 2 == 0 {
                        let urls = vec!["udp://controlled.invalid:1".to_owned()];
                        let _ = tokio::time::timeout_at(
                            deadline,
                            crate::discover::resolve_trackers_with_resolver(
                                &urls,
                                crate::discover::TrackerPolicy {
                                    allow_non_global: true,
                                },
                                &resolver,
                            ),
                        )
                        .await;
                    } else {
                        crate::dht::resolve_bootstrap(
                            "controlled.invalid:1".into(),
                            resolver,
                            deadline,
                        )
                        .await;
                    }
                });
            }
            while let Some(result) = callers.join_next().await {
                result.unwrap();
            }
        }
        let still_owned = started.load(Ordering::SeqCst);
        let no_native_completion = completed.load(Ordering::SeqCst) == 0;
        // Literal endpoints remain usable even with every native operation held.
        let literal = resolver.lookup("127.0.0.1:9").await.unwrap();
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        tokio::time::timeout(Duration::from_secs(2), async {
            while completed.load(Ordering::SeqCst) < still_owned {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        resolver.finish_controlled().await;
        assert!(
            no_native_completion,
            "controlled native operation escaped its hold"
        );
        assert_eq!(literal, vec!["127.0.0.1:9".parse::<SocketAddr>().unwrap()]);
        assert!(still_owned <= 4, "cancelled generations started {still_owned} native resolver operations while prior calls still owned capacity");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn physical_worker_queue_overload_cancellation_and_recovery_are_bounded() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let started = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::controlled({
            let gate = gate.clone();
            let started = started.clone();
            move |_| {
                started.fetch_add(1, Ordering::SeqCst);
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                Ok(vec!["127.0.0.1:7".parse().unwrap()])
            }
        });
        let mut active = Vec::new();
        for i in 0..WORKERS {
            let resolver = resolver.clone();
            active.push(tokio::spawn(async move {
                resolver.lookup(&format!("held-{i}.invalid:7")).await
            }));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while started.load(Ordering::SeqCst) != WORKERS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut queued = Vec::new();
        for i in 0..QUEUED {
            let resolver = resolver.clone();
            queued.push(tokio::spawn(async move {
                resolver.lookup(&format!("queued-{i}.invalid:7")).await
            }));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while resolver.service.shared.state.lock().unwrap().queue.len() != QUEUED {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let overloaded = resolver
            .lookup("overload.invalid:7")
            .await
            .unwrap_err()
            .kind();
        for _ in 0..2 {
            let call = queued.pop().unwrap();
            call.abort();
            let _ = call.await;
        }
        let queued_after_cancel = resolver.service.shared.state.lock().unwrap().queue.len();
        for call in active {
            call.abort();
            let _ = call.await;
        }
        let executing_after_cancel = resolver.service.shared.state.lock().unwrap().running.len();
        let no_replacement = started.load(Ordering::SeqCst);
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        for call in queued {
            assert!(call.await.unwrap().is_ok());
        }
        let recovered = resolver.lookup("recovered.invalid:7").await.unwrap();
        let (peak_running, peak_queued) = {
            let state = resolver.service.shared.state.lock().unwrap();
            (state.peak_running, state.peak_queued)
        };
        resolver.finish_controlled().await;
        assert_eq!(overloaded, io::ErrorKind::WouldBlock);
        assert_eq!(queued_after_cancel, QUEUED - 2);
        assert_eq!(executing_after_cancel, WORKERS);
        assert_eq!(no_replacement, WORKERS);
        assert_eq!(peak_running, WORKERS);
        assert_eq!(peak_queued, QUEUED);
        assert_eq!(
            recovered,
            vec!["127.0.0.1:7".parse::<SocketAddr>().unwrap()]
        );
    }

    #[tokio::test]
    async fn reduced_initialization_failure_error_and_panic_preserve_owned_workers() {
        for available in [0, 2] {
            let starts = AtomicUsize::new(0);
            let resolver = Resolver::with_spawner(
                Arc::new(|host| {
                    if host.starts_with("panic.") {
                        panic!("controlled native panic");
                    }
                    if host.starts_with("error.") {
                        return Err(io::Error::new(io::ErrorKind::NotFound, "controlled error"));
                    }
                    Ok(vec!["127.0.0.1:7".parse().unwrap(); 32])
                }),
                SLOW_LOOKUP,
                POSITIVE_TTL,
                |task| {
                    if starts.fetch_add(1, Ordering::SeqCst) >= available {
                        return Err(io::Error::other("controlled spawn failure"));
                    }
                    std::thread::Builder::new().spawn(task)
                },
            );
            assert_eq!(resolver.service.handles.lock().unwrap().len(), available);
            let literal = resolver.lookup("127.0.0.1:7").await.unwrap();
            assert_eq!(literal.len(), 1);
            let result = resolver.lookup("normal.invalid:7").await;
            if available == 0 {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
            } else {
                assert_eq!(result.unwrap().len(), MAX_ADDRESSES);
                assert!(resolver.lookup("panic.invalid:7").await.is_err());
                assert!(resolver.lookup("error.invalid:7").await.is_err());
                assert!(resolver.lookup("recovered.invalid:7").await.is_ok());
                assert_eq!(resolver.service.handles.lock().unwrap().len(), available);
            }
            resolver.finish_controlled().await;
        }
    }

    #[tokio::test]
    async fn normal_hostname_and_literal_resolution_positive_control() {
        let resolver = Resolver::global();
        let addresses = resolver.lookup("localhost:9").await.unwrap();
        assert!(addresses
            .iter()
            .any(|address| address.ip().is_loopback() && address.port() == 9));
        assert_eq!(
            resolver.lookup("127.0.0.1:9").await.unwrap(),
            vec!["127.0.0.1:9".parse::<SocketAddr>().unwrap()]
        );
    }

    /// A resolver whose every lookup fails, and how many reached it.
    fn failing(slow_lookup: Duration) -> (Resolver, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let operation = move |_: &str| {
            counted.fetch_add(1, Ordering::SeqCst);
            Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain"))
        };
        (
            Resolver::with_slow_lookup(Arc::new(operation), slow_lookup),
            calls,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_failed_tracker_hostname_is_negatively_cached() {
        // With no threshold every failure counts as a slow one.
        let (resolver, calls) = failing(Duration::ZERO);
        let scope = Some(resolver.next_scope());
        assert!(resolver
            .lookup_scoped(scope, "dead.invalid:7")
            .await
            .is_err());
        let other_run = Some(resolver.next_scope());
        for host in ["dead.invalid:7", "dead.invalid:8"] {
            let error = resolver.lookup_scoped(other_run, host).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{host}");
        }
        let trackers = calls.load(Ordering::SeqCst);
        // DHT routers and catalog hosts are looked up without a scope, and always retried.
        for _ in 0..2 {
            assert!(resolver.lookup("dead.invalid:7").await.is_err());
        }
        let all = calls.load(Ordering::SeqCst);
        resolver.finish_controlled().await;
        assert_eq!(trackers, 1, "the name is remembered, whatever the port");
        assert_eq!(all, 3, "a lookup without a scope ignores the cache");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quick_or_unscoped_failure_is_not_negatively_cached() {
        let (quick, quick_calls) = failing(SLOW_LOOKUP);
        let scope = Some(quick.next_scope());
        for _ in 0..2 {
            assert!(quick
                .lookup_scoped(scope, "offline.invalid:7")
                .await
                .is_err());
        }
        quick.finish_controlled().await;
        assert_eq!(
            quick_calls.load(Ordering::SeqCst),
            2,
            "a network that comes up must not wait for the cache"
        );

        let (slow, slow_calls) = failing(Duration::ZERO);
        assert!(slow.lookup("router.invalid:7").await.is_err());
        let scope = Some(slow.next_scope());
        assert!(slow.lookup_scoped(scope, "router.invalid:7").await.is_err());
        slow.finish_controlled().await;
        assert_eq!(slow_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_lookup_is_cached_only_when_slow_and_until_it_answers() {
        for (slow_lookup, cached) in [(SLOW_LOOKUP, false), (Duration::ZERO, true)] {
            let gate = Arc::new((Mutex::new(false), Condvar::new()));
            let started = Arc::new(AtomicUsize::new(0));
            let resolver = Resolver::with_slow_lookup(
                Arc::new({
                    let (gate, started) = (gate.clone(), started.clone());
                    move |_: &str| {
                        started.fetch_add(1, Ordering::SeqCst);
                        let mut released = gate.0.lock().unwrap();
                        while !*released {
                            released = gate.1.wait(released).unwrap();
                        }
                        Ok(vec!["127.0.0.1:7".parse().unwrap()])
                    }
                }),
                slow_lookup,
            );
            let scope = Some(resolver.next_scope());
            let call = tokio::spawn({
                let resolver = resolver.clone();
                async move { resolver.lookup_scoped(scope, "tracker.invalid:7").await }
            });
            tokio::time::timeout(Duration::from_secs(2), async {
                while started.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            call.abort();
            assert!(call.await.unwrap_err().is_cancelled());
            let failed = |resolver: &Resolver| {
                let mut state = resolver.service.shared.state.lock().unwrap();
                state.is_negatively_cached(&canonical_hostname("tracker.invalid:7"), Instant::now())
            };
            let after_cancel = failed(&resolver);
            *gate.0.lock().unwrap() = true;
            gate.1.notify_all();
            tokio::time::timeout(Duration::from_secs(2), async {
                while !resolver
                    .service
                    .shared
                    .state
                    .lock()
                    .unwrap()
                    .running
                    .is_empty()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let after_answer = failed(&resolver);
            let retried = resolver.lookup_scoped(scope, "tracker.invalid:7").await;
            resolver.finish_controlled().await;
            assert_eq!(after_cancel, cached, "threshold {slow_lookup:?}");
            assert!(!after_answer, "the native call did answer");
            assert!(retried.is_ok());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_scope_cannot_starve_other_run_workers() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let slow_started = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::controlled({
            let gate = gate.clone();
            let slow_started = slow_started.clone();
            move |host| {
                if host.starts_with("slow-") {
                    slow_started.fetch_add(1, Ordering::SeqCst);
                    let mut released = gate.0.lock().unwrap();
                    while !*released {
                        released = gate.1.wait(released).unwrap();
                    }
                }
                Ok(vec!["127.0.0.1:7".parse().unwrap()])
            }
        });
        let slow_scope = resolver.next_scope();
        let good_scope = resolver.next_scope();
        let mut slow_tasks = Vec::new();
        // Two dead trackers leave their own run a worker for its healthy ones.
        for i in 0..2 {
            let resolver = resolver.clone();
            slow_tasks.push(tokio::spawn(async move {
                resolver
                    .lookup_scoped(Some(slow_scope), &format!("slow-{i}.invalid:7"))
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while slow_started.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            resolver.lookup_scoped(Some(slow_scope), "good.invalid:7"),
        )
        .await
        .expect("a healthy tracker of the same run must not wait for the dead ones")
        .unwrap();
        for i in 2..WORKERS {
            let resolver = resolver.clone();
            slow_tasks.push(tokio::spawn(async move {
                resolver
                    .lookup_scoped(Some(slow_scope), &format!("slow-{i}.invalid:7"))
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while slow_started.load(Ordering::SeqCst) < PER_SCOPE_RUNNING {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let good = tokio::time::timeout(
            Duration::from_secs(1),
            resolver.lookup_scoped(Some(good_scope), "good-other.invalid:7"),
        )
        .await
        .expect("other run must not be starved")
        .unwrap();
        assert_eq!(good.len(), 1);
        assert_eq!(slow_started.load(Ordering::SeqCst), PER_SCOPE_RUNNING);
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        for task in slow_tasks {
            assert!(task.await.unwrap().is_ok());
        }
        resolver.finish_controlled().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn positive_cache_reuses_ips_across_ports_and_case() {
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::controlled({
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec!["203.0.113.5:2710".parse().unwrap()])
            }
        });
        let scope = Some(resolver.next_scope());
        let first = resolver
            .lookup_scoped(scope, "Tracker.Example:2710")
            .await
            .unwrap();
        let second = resolver
            .lookup_scoped(scope, "tracker.example:6969")
            .await
            .unwrap();
        let third = resolver.lookup("TRACKER.EXAMPLE:80").await.unwrap();
        resolver.finish_controlled().await;

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            first,
            vec!["203.0.113.5:2710".parse::<SocketAddr>().unwrap()]
        );
        assert_eq!(
            second,
            vec!["203.0.113.5:6969".parse::<SocketAddr>().unwrap()]
        );
        assert_eq!(third, vec!["203.0.113.5:80".parse::<SocketAddr>().unwrap()]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn positive_cache_expires_after_ttl_and_skips_empty_answers() {
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::with_options(
            Arc::new({
                let calls = calls.clone();
                move |host| {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if host.starts_with("empty.") {
                        return Ok(Vec::new());
                    }
                    let last_octet = (n as u8) + 1;
                    Ok(vec![format!("203.0.113.{last_octet}:2710")
                        .parse()
                        .unwrap()])
                }
            }),
            SLOW_LOOKUP,
            Duration::from_millis(40),
        );
        assert!(resolver
            .lookup("empty.invalid:2710")
            .await
            .unwrap()
            .is_empty());
        assert!(resolver
            .lookup("empty.invalid:2710")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "empty answers must not be cached"
        );

        let a = resolver.lookup("ttl.invalid:2710").await.unwrap();
        let b = resolver.lookup("ttl.invalid:2710").await.unwrap();
        assert_eq!(a, b);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        tokio::time::sleep(Duration::from_millis(60)).await;
        let c = resolver.lookup("ttl.invalid:2710").await.unwrap();
        resolver.finish_controlled().await;
        assert_ne!(a, c);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unscoped_success_clears_negative_cache_for_scoped_callers() {
        let should_fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::with_options(
            Arc::new({
                let should_fail = should_fail.clone();
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if should_fail.load(Ordering::SeqCst) {
                        Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain"))
                    } else {
                        Ok(vec!["203.0.113.9:6881".parse().unwrap()])
                    }
                }
            }),
            Duration::ZERO,
            Duration::ZERO, // disable positive cache so we specifically verify negative cache cleared
        );
        let scope = Some(resolver.next_scope());
        assert!(resolver
            .lookup_scoped(scope, "recover.invalid:6881")
            .await
            .is_err());
        // Negatively cached for scoped callers.
        assert_eq!(
            resolver
                .lookup_scoped(scope, "recover.invalid:6881")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
        // An unscoped lookup succeeds and must clear the negative entry.
        should_fail.store(false, Ordering::SeqCst);
        assert!(resolver.lookup("recover.invalid:6881").await.is_ok());
        assert!(resolver
            .lookup_scoped(scope, "recover.invalid:6881")
            .await
            .is_ok());
        resolver.finish_controlled().await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_lookups_for_same_hostname_coalesce_to_one_worker() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = Resolver::controlled({
            let gate = gate.clone();
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                Ok(vec!["203.0.113.42:2710".parse().unwrap()])
            }
        });
        let scope = Some(resolver.next_scope());
        let mut tasks = Vec::new();
        for i in 0..8u16 {
            let resolver = resolver.clone();
            let port = 2710 + i;
            let host = if i % 2 == 0 {
                format!("shared.invalid:{port}")
            } else {
                format!("SHARED.invalid:{port}")
            };
            tasks.push(tokio::spawn(async move {
                (port, resolver.lookup_scoped(scope, &host).await.unwrap())
            }));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Give sibling tasks a chance to enqueue/coalesce before releasing the gate.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        for task in tasks {
            let (port, addrs) = task.await.unwrap();
            assert_eq!(addrs, vec![SocketAddr::from(([203, 0, 113, 42], port))]);
        }
        resolver.finish_controlled().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
