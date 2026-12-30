//! Chooses peers, requests blocks and puts them in order.

use super::{register, Block, OpenError, Registration, SharedStats, StreamError};
use crate::address::Address;
use crate::peer::{Event, Request, Session, Window};
use crate::wire::{Identity, PeerRecord, RESERVED_BLOCKS};
use crate::Transport;
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{interval, timeout, Instant};

/// Accepted peers to aim for, and the most to keep.
const TARGET_PEERS: usize = 4;
const MAX_PEERS: usize = 8;
/// Most candidates never answer, so try many at once.
const MAX_DIALS: usize = 16;
const MAX_CANDIDATES: usize = 256;
const DIAL_TIMEOUT: Duration = Duration::from_secs(6);
/// A cache node that closed was seen to accept again after this long.
const RECONNECT_DELAY: Duration = Duration::from_secs(15);
const RETRY_DELAY: Duration = Duration::from_secs(30);
const MAX_RETRY_SHIFT: u32 = 4;
/// How often to ask the broker for more peers, without and with a working one.
const REGISTER_INTERVAL: Duration = Duration::from_secs(20);
const REFRESH_INTERVAL: Duration = Duration::from_secs(300);

/// Assumed until the channel reports its interval.
const DEFAULT_BLOCK_MS: u32 = 500;
/// Blocks requested or held beyond the next one to output.
const LOOKAHEAD: u32 = 16;
const MAX_HELD_BYTES: usize = 32 * 1024 * 1024;
const REQUESTS_PER_PEER: usize = 4;
/// The slowest block of a ten-minute live run took 1.14 s.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// How long to prefer other peers for a block this one failed to supply.
const DENIED_FOR: Duration = Duration::from_secs(1);
const MAX_TIMEOUTS: u32 = 4;
/// How long to try for a missing block before jumping over it.
const SKIP_AFTER: Duration = Duration::from_secs(8);
const GIVE_UP: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_millis(250);

const MPEG_TS: u32 = 11;

/// A known peer. Its index is the key of its session; a session's last event is always
/// `Closed`, and only that clears `active`, so keys never refer to an old session.
struct Candidate {
    record: PeerRecord,
    active: bool,
    failures: u32,
    not_before: Instant,
}

struct Peer {
    requests: mpsc::Sender<Request>,
    accepted: bool,
    window: Window,
    denied: Vec<(u32, Instant)>,
    timeouts: u32,
}

pub(super) struct Scheduler {
    behind: Duration,
    address: Address,
    transport: Arc<dyn Transport>,
    me: Identity,
    output: mpsc::Sender<Block>,
    stats: Arc<SharedStats>,
    events: mpsc::Sender<(u64, Event)>,
    incoming: mpsc::Receiver<(u64, Event)>,
    sessions: JoinSet<()>,
    registering: JoinSet<Result<Registration, OpenError>>,
    registered_at: Instant,

    candidates: Vec<Candidate>,
    peers: HashMap<u64, Peer>,
    block_ms: Option<u32>,
    /// The next block to output, once a start has been chosen.
    next: Option<u32>,
    next_since: Instant,
    held: BTreeMap<u32, Bytes>,
    held_bytes: usize,
    assigned: HashMap<u32, (u64, Instant)>,
    discontinuity: bool,
    received_any: bool,
    accepted_any: bool,
    progress_at: Instant,
}

impl Scheduler {
    pub fn new(
        registration: Registration,
        transport: Arc<dyn Transport>,
        me: Identity,
        output: mpsc::Sender<Block>,
        stats: Arc<SharedStats>,
        behind: Duration,
    ) -> Self {
        let now = Instant::now();
        let (events, incoming) = mpsc::channel(64);
        let mut scheduler = Self {
            behind,
            address: registration.address,
            transport,
            me,
            output,
            stats,
            events,
            incoming,
            sessions: JoinSet::new(),
            registering: JoinSet::new(),
            registered_at: now,
            candidates: Vec::new(),
            peers: HashMap::new(),
            block_ms: None,
            next: None,
            next_since: now,
            held: BTreeMap::new(),
            held_bytes: 0,
            assigned: HashMap::new(),
            discontinuity: false,
            received_any: false,
            accepted_any: false,
            progress_at: now,
        };
        scheduler.set_block_ms(registration.block_ms);
        scheduler.add_candidates(registration.peers);
        scheduler
    }

    pub async fn run(mut self) -> StreamError {
        let ended = self.drive().await;
        // Closing the request channels makes each session say goodbye and finish. Keep
        // draining events meanwhile, so that none blocks on a full channel.
        self.peers.clear();
        self.registering.abort_all();
        let _ = timeout(Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    done = self.sessions.join_next() => if done.is_none() { break },
                    _ = self.incoming.recv() => {}
                }
            }
        })
        .await;
        ended
    }

    async fn drive(&mut self) -> StreamError {
        let output = self.output.clone();
        let mut tick = interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if let Some(ended) = self.maintain(Instant::now()) {
                return ended;
            }
            let ready = self.next.is_some_and(|next| self.held.contains_key(&next));
            tokio::select! {
                permit = output.reserve(), if ready => {
                    let Ok(permit) = permit else { return StreamError::Closed };
                    if let Some(media) = self.take_next(Instant::now()) {
                        let discontinuity = std::mem::take(&mut self.discontinuity);
                        permit.send(Block { media, discontinuity });
                    }
                }
                () = output.closed() => return StreamError::Closed,
                Some((key, event)) = self.incoming.recv() => {
                    if let Some(ended) = self.handle(key, event) {
                        return ended;
                    }
                }
                Some(_) = self.sessions.join_next() => {}
                Some(result) = self.registering.join_next() => match result {
                    Ok(Ok(registration)) => {
                        self.address = registration.address;
                        self.set_block_ms(registration.block_ms);
                        self.add_candidates(registration.peers);
                    }
                    Ok(Err(OpenError::Offline)) if self.accepted() == 0 && self.held.is_empty() => {
                        return StreamError::Offline;
                    }
                    // Try again after the interval.
                    _ => {}
                },
                _ = tick.tick() => {}
            }
        }
    }

    fn set_block_ms(&mut self, block_ms: Option<u32>) {
        if let Some(ms) = block_ms.filter(|ms| *ms > 0) {
            self.block_ms = Some(ms);
            self.stats.block_ms.store(ms, Relaxed);
        }
    }

    fn accepted(&self) -> usize {
        self.peers.values().filter(|peer| peer.accepted).count()
    }

    fn add_candidates(&mut self, records: Vec<PeerRecord>) {
        for record in records {
            if !record.accepts_tcp() || record.id == self.me.peer_id {
                continue;
            }
            let fresh = Candidate {
                record,
                active: false,
                failures: 0,
                not_before: Instant::now(),
            };
            let same = |known: &Candidate| known.record.external == record.external;
            if let Some(known) = self.candidates.iter_mut().find(|known| same(known)) {
                // A restarted peer may listen with another internal port.
                if !known.active && known.record != record {
                    *known = fresh;
                }
            } else if self.candidates.len() < MAX_CANDIDATES {
                self.candidates.push(fresh);
            } else if let Some(dead) = self
                .candidates
                .iter_mut()
                .find(|known| !known.active && known.failures > 1)
            {
                *dead = fresh;
            }
        }
    }

    fn handle(&mut self, key: u64, event: Event) -> Option<StreamError> {
        let now = Instant::now();
        match event {
            Event::Closed => {
                self.forget_peer(key);
                let candidate = &mut self.candidates[key as usize];
                candidate.active = false;
                candidate.not_before = now
                    + if candidate.failures == 0 {
                        RECONNECT_DELAY
                    } else {
                        RETRY_DELAY * (1 << (candidate.failures - 1).min(MAX_RETRY_SHIFT))
                    };
                // Counts as a failure unless the next attempt is accepted.
                candidate.failures = candidate.failures.saturating_add(1);
                return None;
            }
            Event::Peers(records) => {
                self.add_candidates(records);
                return None;
            }
            _ => {}
        }
        let crowded = self.accepted() >= MAX_PEERS;
        // Events of a peer that was already given up are stale.
        let peer = self.peers.get_mut(&key)?;
        match event {
            Event::Accepted => {
                if crowded {
                    self.forget_peer(key);
                    return None;
                }
                peer.accepted = true;
                self.accepted_any = true;
                self.candidates[key as usize].failures = 0;
            }
            Event::Header {
                media_type,
                block_ms,
            } => {
                if media_type != MPEG_TS {
                    if !self.received_any {
                        return Some(StreamError::UnsupportedMedia);
                    }
                    self.forget_peer(key);
                } else if self.block_ms.is_none() {
                    self.set_block_ms(Some(block_ms));
                }
            }
            Event::Map(window) => peer.window = window,
            Event::Unavailable { id } => {
                peer.denied.push((id, now + DENIED_FOR));
                self.unassign(id, key);
            }
            Event::Block { id, media } => {
                peer.timeouts = 0;
                self.assigned.remove(&id);
                self.received_any = true;
                self.progress_at = now;
                let useful = self
                    .next
                    .is_some_and(|next| id.checked_sub(next).is_some_and(|gap| gap < LOOKAHEAD));
                if useful && !self.held.contains_key(&id) {
                    self.stats.downloaded.fetch_add(media.len() as u64, Relaxed);
                    self.held_bytes += media.len();
                    self.held.insert(id, media);
                }
            }
            Event::Closed | Event::Peers(_) => {}
        }
        None
    }

    fn unassign(&mut self, id: u32, key: u64) {
        if self
            .assigned
            .get(&id)
            .is_some_and(|(owner, _)| *owner == key)
        {
            self.assigned.remove(&id);
        }
    }

    /// Dropping the request channel ends the session, which then reports `Closed`.
    fn forget_peer(&mut self, key: u64) {
        self.peers.remove(&key);
        self.assigned.retain(|_, (owner, _)| *owner != key);
    }

    fn maintain(&mut self, now: Instant) -> Option<StreamError> {
        self.expire_requests(now);
        self.connect(now);
        self.position(now);
        self.request(now);
        self.stats.peers.store(self.accepted() as u32, Relaxed);
        self.stats
            .buffered_blocks
            .store(self.held.len() as u32, Relaxed);
        // A slow reader is not a stalled channel.
        if self.next.is_some_and(|next| self.held.contains_key(&next)) {
            self.progress_at = now;
        }
        (now - self.progress_at >= GIVE_UP).then_some(if self.accepted_any {
            StreamError::Stalled
        } else {
            StreamError::NoPeers
        })
    }

    fn expire_requests(&mut self, now: Instant) {
        let peers = &mut self.peers;
        self.assigned.retain(|id, (key, asked)| {
            let live = now - *asked < REQUEST_TIMEOUT;
            if !live {
                if let Some(peer) = peers.get_mut(key) {
                    peer.timeouts += 1;
                    peer.denied.push((*id, now + DENIED_FOR));
                }
            }
            live
        });
        let failed: Vec<_> = peers
            .iter_mut()
            .filter_map(|(key, peer)| {
                peer.denied.retain(|(_, until)| *until > now);
                (peer.timeouts >= MAX_TIMEOUTS).then_some(*key)
            })
            .collect();
        failed.into_iter().for_each(|key| self.forget_peer(key));
    }

    fn connect(&mut self, now: Instant) {
        let accepted = self.accepted();
        if accepted >= TARGET_PEERS {
            return;
        }
        while self.peers.len() - accepted < MAX_DIALS {
            let next = self
                .candidates
                .iter_mut()
                .enumerate()
                .filter(|(_, candidate)| !candidate.active && candidate.not_before <= now)
                .min_by_key(|(_, candidate)| candidate.failures);
            let Some((index, candidate)) = next else {
                break;
            };
            candidate.active = true;
            let record = candidate.record;
            self.start_session(index as u64, record);
        }
        let wait = if accepted == 0 {
            REGISTER_INTERVAL
        } else {
            REFRESH_INTERVAL
        };
        if self.registering.is_empty() && now - self.registered_at >= wait {
            self.registered_at = now;
            let (address, me) = (self.address.clone(), self.me);
            let transport = self.transport.clone();
            self.registering
                .spawn(async move { register(address, &*transport, &me).await });
        }
    }

    fn start_session(&mut self, key: u64, remote: PeerRecord) {
        let (requests, receiver) = mpsc::channel(REQUESTS_PER_PEER);
        let session = Session {
            key,
            channel: self.address.channel,
            me: self.me,
            remote,
            events: self.events.clone(),
            requests: receiver,
        };
        self.peers.insert(
            key,
            Peer {
                requests,
                accepted: false,
                window: Window::default(),
                denied: Vec::new(),
                timeouts: 0,
            },
        );
        let (transport, events) = (self.transport.clone(), self.events.clone());
        self.sessions.spawn(async move {
            let dialled = timeout(DIAL_TIMEOUT, transport.dial(remote.external)).await;
            if let Ok(Ok(stream)) = dialled {
                session.run(stream).await;
            }
            let _ = events.send((key, Event::Closed)).await;
        });
    }

    /// Choose the start, or move past blocks that can no longer be had.
    fn position(&mut self, now: Instant) {
        let Some(next) = self.next else {
            if let Some(start) = self.choose_start() {
                self.set_next(Some(start), now);
            }
            return;
        };
        if self.held.contains_key(&next) || self.assigned.contains_key(&next) {
            return;
        }
        // Without a peer there is nothing to try, so do not count the wait against the block.
        if self.windows().next().is_none() {
            self.next_since = now;
            return;
        }
        let covered = self.windows().any(|window| window.get(next).is_some());
        let passed = self.windows().any(|window| window.start > next);
        if (passed && !covered) || now - self.next_since >= SKIP_AFTER {
            let later = self
                .windows()
                .filter_map(|window| window.available().map(|(id, _)| id).find(|id| *id > next))
                .chain(self.held.range(next..).next().map(|(id, _)| *id))
                .min();
            // Every window ends well before `next`: the 32-bit block clock has wrapped, so start
            // over. Being just past a window only means that the channel has paused.
            let ended = |window: &Window| {
                u64::from(window.start) + window.blocks.len() as u64 + u64::from(LOOKAHEAD)
            };
            let wrapped = self.windows().all(|window| ended(window) < u64::from(next));
            if later.is_some() || wrapped {
                self.discontinuity = true;
                self.stats.skips.fetch_add(1, Relaxed);
                self.set_next(later, now);
            }
        }
    }

    fn windows(&self) -> impl Iterator<Item = &Window> {
        self.peers
            .values()
            .map(|peer| &peer.window)
            .filter(|window| !window.blocks.is_empty())
    }

    fn set_next(&mut self, next: Option<u32>, now: Instant) {
        self.next = next;
        self.next_since = now;
        let keep = next.unwrap_or(u32::MAX);
        self.held.retain(|id, _| *id >= keep);
        self.held_bytes = self.held.values().map(Bytes::len).sum();
        self.assigned.retain(|id, _| *id >= keep);
    }

    /// `behind` the newest block, on a keyframe if one is flagged before that point. The oldest
    /// quarter of the window is never chosen, because peers are about to drop it.
    fn choose_start(&self) -> Option<u32> {
        let block_ms = self.block_ms.unwrap_or(DEFAULT_BLOCK_MS);
        let behind = self.behind.as_millis().div_ceil(block_ms.into());
        let behind = usize::try_from(behind).unwrap_or(usize::MAX);
        self.windows()
            .filter_map(|window| {
                let count = window.available().count();
                let oldest = count / 4;
                let target = count.checked_sub(1)?.saturating_sub(behind).max(oldest);
                let (fallback, _) = window.available().nth(target)?;
                let keyframe = window
                    .available()
                    .take(target + 1)
                    .skip(oldest)
                    .filter(|(_, key)| *key)
                    .last();
                Some(keyframe.map_or(fallback, |(id, _)| id))
            })
            .max()
    }

    fn take_next(&mut self, now: Instant) -> Option<Bytes> {
        let next = self.next?;
        let media = self.held.remove(&next)?;
        self.held_bytes -= media.len();
        self.next = next.checked_add(1).filter(|id| *id < RESERVED_BLOCKS);
        self.next_since = now;
        // An empty block is complete, but there is nothing to output.
        (!media.is_empty()).then_some(media)
    }

    fn request(&mut self, now: Instant) {
        let Some(next) = self.next else { return };
        let mut batches: HashMap<u64, Request> = HashMap::new();
        for id in next..next.saturating_add(LOOKAHEAD) {
            if self.held.contains_key(&id) || self.assigned.contains_key(&id) {
                continue;
            }
            // The next block is always allowed, or a full buffer could never drain.
            if id != next && self.held_bytes >= MAX_HELD_BYTES {
                break;
            }
            let load = |key: &u64| {
                let owners = self.assigned.values();
                owners.filter(|(owner, _)| owner == key).count()
            };
            let chosen = self
                .peers
                .iter()
                .filter(|(_, peer)| peer.accepted && peer.window.has(id))
                .filter(|(_, peer)| peer.denied.iter().all(|(denied, _)| *denied != id))
                .map(|(key, peer)| (load(key), peer.timeouts, *key))
                .filter(|(load, ..)| *load < REQUESTS_PER_PEER)
                .min_by_key(|(load, timeouts, key)| (*timeouts, *load, *key));
            if let Some((.., key)) = chosen {
                self.assigned.insert(id, (key, now));
                batches.entry(key).or_default().push(id);
            }
        }
        for (key, ids) in batches {
            let peer = self.peers.get(&key);
            if peer.is_some_and(|peer| peer.requests.try_send(ids).is_err()) {
                // It has stopped reading requests.
                self.forget_peer(key);
            }
        }
    }
}
