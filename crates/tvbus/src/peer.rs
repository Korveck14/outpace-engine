//! One TCP peer session. It turns the byte stream into [`Event`]s for the scheduler.

use crate::wire::{self, Identity, Malformed, Message, PeerRecord};
use crate::PeerStream;
use bytes::{Bytes, BytesMut};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::{interval, sleep_until, timeout, Instant};

/// Peers answer a connect at once or not at all.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(8);
/// A live peer sends its map about once per block.
const IDLE_TIMEOUT: Duration = Duration::from_secs(20);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const MAP_INTERVAL: Duration = Duration::from_secs(5);
/// The largest live block was 245 KB.
const MAX_BLOCK: usize = 4 * 1024 * 1024;
/// Reserved up front for a block; a larger one grows as its bytes arrive.
const INITIAL_BLOCK: usize = 256 * 1024;
/// Late answers to timed-out requests stay welcome, up to this many.
const MAX_WANTED: usize = 64;
/// Two of the largest messages, so a partial one always has room to complete.
const READ_BUFFER: usize = 2 * 64 * 1024;

pub(crate) enum Event {
    Accepted,
    Header { media_type: u32, block_ms: u32 },
    Map(Window),
    Block { id: u32, media: Bytes },
    Unavailable { id: u32 },
    Peers(Vec<PeerRecord>),
    Closed,
}

/// A peer's advertised window.
#[derive(Default)]
pub(crate) struct Window {
    pub start: u32,
    /// `(available, keyframe)` per block.
    pub blocks: Vec<(bool, bool)>,
}

impl Window {
    /// The entry for `id`, if the window covers it. Ids wrap with the 32-bit clock.
    pub fn get(&self, id: u32) -> Option<(bool, bool)> {
        let index = id.checked_sub(self.start)?;
        self.blocks.get(index as usize).copied()
    }

    pub fn has(&self, id: u32) -> bool {
        self.get(id).is_some_and(|(available, _)| available)
    }

    pub fn available(&self) -> impl DoubleEndedIterator<Item = (u32, bool)> + '_ {
        let start = self.start;
        let entries = self.blocks.iter().enumerate();
        entries
            .filter(|(_, (available, _))| *available)
            .filter_map(move |(index, (_, key))| Some((start.checked_add(index as u32)?, *key)))
            .filter(|(id, _)| *id < wire::RESERVED_BLOCKS)
    }
}

/// Ids to request, ascending.
pub(crate) type Request = Vec<u32>;

pub(crate) struct Session {
    pub key: u64,
    pub channel: u32,
    pub me: Identity,
    pub remote: PeerRecord,
    pub events: mpsc::Sender<(u64, Event)>,
    pub requests: mpsc::Receiver<Request>,
}

impl Session {
    /// Run until the connection ends. The caller reports the end to the scheduler.
    pub async fn run(mut self, mut stream: Box<dyn PeerStream>) {
        // Whatever ended it, the scheduler treats every peer failure the same way.
        let _ = self.drive(&mut stream).await;
        let _ = timeout(Duration::from_secs(1), async {
            let quit = wire::quit(self.channel, &self.me);
            let _ = self.send(&mut stream, quit).await;
            let _ = stream.shutdown().await;
        })
        .await;
    }

    async fn drive(&mut self, stream: &mut Box<dyn PeerStream>) -> Option<()> {
        let opened = Instant::now();
        let receive_key = wire::scramble_key(self.me.port);
        self.send(stream, wire::connect(self.channel, &self.me))
            .await?;
        let mut buffer = vec![0u8; READ_BUFFER].into_boxed_slice();
        let mut filled = 0;
        let mut accepted = false;
        let mut deadline = opened + ACCEPT_TIMEOUT;
        let mut window: Option<(u32, usize)> = None;
        let mut blocks = Assembler::default();
        let mut maps = interval(MAP_INTERVAL);
        maps.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                read = stream.read(&mut buffer[filled..]) => {
                    let read = read.ok().filter(|read| *read > 0)?;
                    filled += read;
                    let mut at = 0;
                    while let Some(len) = wire::message_len(&buffer[at..filled]).ok()? {
                        if filled - at < len {
                            break;
                        }
                        let message = &mut buffer[at..at + len];
                        at += len;
                        wire::scramble(message, receive_key);
                        let event = match wire::parse(message).ok()? {
                            Message::Accept { channel_low } if !accepted => {
                                if channel_low != self.channel & 0x00ff_ffff {
                                    return None;
                                }
                                accepted = true;
                                let ask = wire::header_request(self.channel, &self.me);
                                self.send(stream, ask).await?;
                                Some(Event::Accepted)
                            }
                            Message::Deny { .. } | Message::Quit => return None,
                            Message::Peers(peers) => {
                                let peers = peers.iter().take(64).collect();
                                self.emit(Event::Peers(peers)).await?;
                                // Before an accept, a peer list is a refusal.
                                if !accepted {
                                    return None;
                                }
                                None
                            }
                            Message::StreamHeader { media_type, block_ms } => {
                                Some(Event::Header { media_type, block_ms })
                            }
                            Message::Map(map) if map.channel == self.channel => {
                                let entries: Vec<_> = map.blocks().collect();
                                window = Some((map.start, entries.len()));
                                Some(Event::Map(Window { start: map.start, blocks: entries }))
                            }
                            Message::Unavailable { block } => {
                                blocks.forget(block).then_some(Event::Unavailable { id: block })
                            }
                            Message::First { block, size, media } => {
                                blocks.first(block, size, media).ok()?
                            }
                            Message::More { block, offset, media } => {
                                blocks.more(block, offset, media).ok()?
                            }
                            _ => None,
                        };
                        if let Some(event) = event {
                            self.emit(event).await?;
                        }
                    }
                    buffer.copy_within(at..filled, 0);
                    filled -= at;
                    if accepted && at > 0 {
                        deadline = Instant::now() + IDLE_TIMEOUT;
                    }
                }
                request = self.requests.recv() => {
                    // A closed channel means the scheduler has dropped this peer.
                    let ids = request?;
                    let (start, len) = window?;
                    blocks.want(&ids);
                    self.send(stream, wire::block_request(&ids, start, len)).await?;
                }
                _ = maps.tick(), if accepted && window.is_some() => {
                    let (start, len) = window?;
                    let uptime = opened.elapsed().as_secs() as u32;
                    self.send(stream, wire::empty_map(self.channel, start, len, uptime)).await?;
                }
                () = sleep_until(deadline) => return None,
            }
        }
    }

    async fn emit(&self, event: Event) -> Option<()> {
        self.events.send((self.key, event)).await.ok()
    }

    async fn send(&self, stream: &mut Box<dyn PeerStream>, mut message: Vec<u8>) -> Option<()> {
        wire::scramble(&mut message, wire::scramble_key(self.remote.internal_port));
        timeout(WRITE_TIMEOUT, stream.write_all(&message))
            .await
            .ok()?
            .ok()
    }
}

/// Rebuilds requested blocks. TCP keeps a block's fragments in order, so each fragment must
/// start exactly where the last one ended; anything else is a protocol error. Memory therefore
/// follows bytes received, never an advertised size.
#[derive(Default)]
struct Assembler {
    wanted: Vec<u32>,
    /// Live peers send one block at a time.
    current: Option<(u32, usize, BytesMut)>,
}

impl Assembler {
    fn want(&mut self, ids: &[u32]) {
        for id in ids {
            if !self.wanted.contains(id) {
                self.wanted.push(*id);
            }
        }
        let excess = self.wanted.len().saturating_sub(MAX_WANTED);
        self.wanted.drain(..excess);
    }

    /// Whether `id` was wanted.
    fn forget(&mut self, id: u32) -> bool {
        let before = self.wanted.len();
        self.wanted.retain(|wanted| *wanted != id);
        self.wanted.len() != before
    }

    fn first(&mut self, id: u32, size: u32, media: &[u8]) -> Result<Option<Event>, Malformed> {
        let size = size as usize;
        if size > MAX_BLOCK {
            return Err(Malformed);
        }
        self.current = None;
        if !self.wanted.contains(&id) {
            return Ok(None);
        }
        let mut data = BytesMut::with_capacity(size.min(INITIAL_BLOCK));
        data.extend_from_slice(media);
        self.current = Some((id, size, data));
        Ok(self.complete())
    }

    fn more(&mut self, id: u32, offset: u32, media: &[u8]) -> Result<Option<Event>, Malformed> {
        match &mut self.current {
            Some((current, size, data)) if *current == id => {
                if offset as usize != data.len() || media.len() > *size - data.len() {
                    return Err(Malformed);
                }
                data.extend_from_slice(media);
                Ok(self.complete())
            }
            // The rest of a block that was not wanted.
            _ => Ok(None),
        }
    }

    fn complete(&mut self) -> Option<Event> {
        let (id, _, data) = self
            .current
            .take_if(|(_, size, data)| data.len() == *size)?;
        self.forget(id);
        Some(Event::Block {
            id,
            media: data.freeze(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(event: Result<Option<Event>, Malformed>) -> Option<(u32, Vec<u8>)> {
        match event.unwrap()? {
            Event::Block { id, media } => Some((id, media.to_vec())),
            _ => panic!("expected a block"),
        }
    }

    #[test]
    fn joins_fragments_and_completes_once() {
        let mut blocks = Assembler::default();
        blocks.want(&[7, 8]);
        assert!(block(blocks.first(7, 5, b"ab")).is_none());
        assert!(block(blocks.more(7, 2, b"c")).is_none());
        assert_eq!(block(blocks.more(7, 3, b"de")), Some((7, b"abcde".into())));
        assert!(block(blocks.more(7, 5, b"")).is_none());
        assert_eq!(block(blocks.first(8, 2, b"xy")), Some((8, b"xy".into())));
        assert!(blocks.wanted.is_empty());
    }

    #[test]
    fn a_missing_middle_fragment_never_completes_a_block() {
        let mut blocks = Assembler::default();
        blocks.want(&[7]);
        assert!(block(blocks.first(7, 6, b"ab")).is_none());
        // The original player would call this block complete.
        assert!(blocks.more(7, 4, b"ef").is_err());
    }

    #[test]
    fn rejects_overlong_and_oversized_blocks() {
        let mut blocks = Assembler::default();
        blocks.want(&[7]);
        assert!(blocks.first(7, MAX_BLOCK as u32 + 1, b"").is_err());
        assert!(block(blocks.first(7, 3, b"ab")).is_none());
        assert!(blocks.more(7, 2, b"cd").is_err());
    }

    #[test]
    fn ignores_blocks_that_were_not_requested() {
        let mut blocks = Assembler::default();
        assert!(block(blocks.first(7, 2, b"ab")).is_none());
        assert!(block(blocks.more(7, 0, b"ab")).is_none());
        assert!(!blocks.forget(7));
    }

    #[test]
    fn window_lookups_stay_in_bounds() {
        let window = Window {
            start: u32::MAX - 1,
            blocks: vec![(true, true); 4],
        };
        assert!(!window.has(0) && !window.has(u32::MAX - 2));
        assert!(window.has(u32::MAX));
        assert_eq!(window.available().count(), 0, "reserved ids");
    }

    /// Receive-path throughput: `cargo test --release --locked -p tvbus
    /// receive_measurement -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark"]
    fn receive_measurement() {
        const BLOCK: usize = 120_000;
        const ROUNDS: usize = 5_000;
        let mut messages: Vec<Vec<u8>> = Vec::new();
        let mut at = 0;
        while at < BLOCK {
            let (head, room) = if at == 0 { (13, 1427) } else { (12, 1428) };
            let len = room.min(BLOCK - at);
            let mut message = vec![0; head];
            message[..2].copy_from_slice(&((head + len) as u16).to_be_bytes());
            message[2] = 1;
            message[3] = if at == 0 { 0x3d } else { 0x3e };
            message[7] = 7;
            if at == 0 {
                message[8..12].copy_from_slice(&(BLOCK as u32).to_be_bytes());
            } else {
                message[8..11].copy_from_slice(&(at as u32).to_be_bytes()[1..]);
            }
            message.resize(head + len, 0x47);
            messages.push(message);
            at += len;
        }
        let mut blocks = Assembler::default();
        let began = std::time::Instant::now();
        let mut done = 0;
        for _ in 0..ROUNDS {
            blocks.want(&[7]);
            for message in &mut messages {
                // Twice, so the message is clear again: the real cost is once.
                wire::scramble(std::hint::black_box(message), 0x5a);
                wire::scramble(std::hint::black_box(message), 0x5a);
                let event = match wire::parse(std::hint::black_box(message)).unwrap() {
                    Message::First { block, size, media } => blocks.first(block, size, media),
                    Message::More {
                        block,
                        offset,
                        media,
                    } => blocks.more(block, offset, media),
                    _ => unreachable!(),
                };
                done += usize::from(event.unwrap().is_some());
            }
        }
        assert_eq!(done, ROUNDS);
        let rate = (BLOCK * ROUNDS) as f64 / began.elapsed().as_secs_f64() / 1e6;
        println!("{rate:.0} MB/s");
    }
}
