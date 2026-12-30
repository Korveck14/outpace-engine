//! Opening a channel and reading its media.

mod schedule;
#[cfg(test)]
mod tests;

use crate::address::Address;
use crate::broker::{self, Reply};
use crate::wire::{Identity, PeerRecord};
use crate::Transport;
use bytes::Bytes;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const MAX_REDIRECTS: usize = 3;
/// Blocks handed over but not yet read. More wait in the scheduler, which is also bounded.
const OUTPUT_BLOCKS: usize = 2;
const OFFLINE: i32 = -104;

/// Why a channel could not be opened. No variant carries an address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenError {
    /// The broker could not be reached.
    Transport(io::ErrorKind),
    HttpStatus(u16),
    MalformedReply,
    /// The broker knows the channel, but nobody is publishing it.
    Offline,
    /// Another broker result code. Most have no known meaning.
    Refused(i32),
    /// The broker redirected too often or to an invalid address.
    Redirect,
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(kind) => write!(f, "the TVBus broker is unreachable: {kind}"),
            Self::HttpStatus(status) => write!(f, "the TVBus broker answered HTTP {status}"),
            Self::MalformedReply => f.write_str("the TVBus broker's reply is malformed"),
            Self::Offline => f.write_str("the TVBus channel is offline"),
            Self::Refused(code) => write!(f, "the TVBus broker refused the channel ({code})"),
            Self::Redirect => f.write_str("the TVBus broker's redirect is unusable"),
        }
    }
}

impl std::error::Error for OpenError {}

/// Why an open channel ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamError {
    /// No peer accepted a TCP connection.
    NoPeers,
    /// Peers were found, but media stopped arriving.
    Stalled,
    Offline,
    /// The channel does not carry MPEG-TS.
    UnsupportedMedia,
    /// The stream was shut down, or its task failed.
    Closed,
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoPeers => "no TVBus peer accepted a TCP connection",
            Self::Stalled => "TVBus media stopped arriving",
            Self::Offline => "the TVBus channel went offline",
            Self::UnsupportedMedia => "the TVBus channel does not carry MPEG-TS",
            Self::Closed => "the TVBus stream is closed",
        })
    }
}

impl std::error::Error for StreamError {}

/// One block of MPEG-TS. Nothing guarantees that it starts on a packet boundary, although
/// every block seen so far did.
#[derive(Debug, Clone)]
pub struct Block {
    pub media: Bytes,
    /// Media is missing immediately before this block.
    pub discontinuity: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Peers that have accepted us.
    pub peers: u32,
    /// Media bytes received in complete blocks.
    pub downloaded: u64,
    /// Complete blocks waiting to be read.
    pub buffered_blocks: u32,
    /// The channel's block interval, or 0 while unknown.
    pub block_ms: u32,
    /// Times playback jumped over unavailable media.
    pub skips: u64,
}

#[derive(Default)]
struct SharedStats {
    peers: AtomicU32,
    downloaded: AtomicU64,
    buffered_blocks: AtomicU32,
    block_ms: AtomicU32,
    skips: AtomicU64,
}

/// Reads statistics without borrowing the stream.
#[derive(Clone)]
pub struct StatsHandle(Arc<SharedStats>);

impl StatsHandle {
    pub fn snapshot(&self) -> Stats {
        Stats {
            peers: self.0.peers.load(Relaxed),
            downloaded: self.0.downloaded.load(Relaxed),
            buffered_blocks: self.0.buffered_blocks.load(Relaxed),
            block_ms: self.0.block_ms.load(Relaxed),
            skips: self.0.skips.load(Relaxed),
        }
    }
}

/// An open channel. Dropping it stops all of its tasks.
pub struct MediaStream {
    blocks: mpsc::Receiver<Block>,
    stats: StatsHandle,
    task: JoinHandle<StreamError>,
    ended: Option<StreamError>,
}

impl MediaStream {
    /// The next block in order. Cancel-safe. Errors are final.
    pub async fn next(&mut self) -> Result<Block, StreamError> {
        if let Some(block) = self.blocks.recv().await {
            return Ok(block);
        }
        if self.ended.is_none() {
            self.ended = Some((&mut self.task).await.unwrap_or(StreamError::Closed));
        }
        Err(self.ended.unwrap_or(StreamError::Closed))
    }

    pub fn stats(&self) -> StatsHandle {
        self.stats.clone()
    }

    /// Say goodbye to the peers and wait for every task to finish. Takes at most a few seconds.
    pub async fn shutdown(&mut self) {
        self.blocks.close();
        while self.blocks.recv().await.is_some() {}
        if self.ended.is_none() {
            let _ = (&mut self.task).await;
            self.ended = Some(StreamError::Closed);
        }
    }
}

impl Drop for MediaStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Registration {
    address: Address,
    peers: Vec<PeerRecord>,
    block_ms: Option<u32>,
}

/// Register with the channel's broker and start fetching. Returns once the broker has accepted;
/// media arrives through [`MediaStream::next`]. Must be called within a Tokio runtime.
///
/// Playback starts about `behind` the newest block, so that much media can arrive at once. It
/// starts closer when the channel's window is too short to stay that far back safely.
pub async fn open(
    address: &Address,
    transport: Arc<dyn Transport>,
    behind: Duration,
) -> Result<MediaStream, OpenError> {
    let me = identity();
    let registration = register(address.clone(), &*transport, &me).await?;
    let stats = StatsHandle(Arc::default());
    let (output, blocks) = mpsc::channel(OUTPUT_BLOCKS);
    let scheduler =
        schedule::Scheduler::new(registration, transport, me, output, stats.0.clone(), behind);
    Ok(MediaStream {
        blocks,
        stats,
        task: tokio::spawn(scheduler.run()),
        ended: None,
    })
}

async fn register(
    mut address: Address,
    transport: &dyn Transport,
    me: &Identity,
) -> Result<Registration, OpenError> {
    for _ in 0..=MAX_REDIRECTS {
        let reply = transport
            .post(broker::request(&address, me))
            .await
            .map_err(|error| OpenError::Transport(error.kind()))?;
        if reply.status != 200 {
            return Err(OpenError::HttpStatus(reply.status));
        }
        match broker::parse_reply(reply.body, me) {
            Reply::Registered { peers, block_ms } => {
                return Ok(Registration {
                    address,
                    peers,
                    block_ms,
                })
            }
            Reply::Redirect(target) => {
                address = target.parse().map_err(|_| OpenError::Redirect)?;
            }
            Reply::Refused(OFFLINE) => return Err(OpenError::Offline),
            Reply::Refused(code) => return Err(OpenError::Refused(code)),
            Reply::Malformed => return Err(OpenError::MalformedReply),
        }
    }
    Err(OpenError::Redirect)
}

/// A random identity. Official players put most of the public address in the peer id and
/// report the local one; this client sends neither. The broker still sees the connection's
/// source address.
fn identity() -> Identity {
    let mut peer_id: [u8; 8] = rand::random();
    peer_id[2] &= 0x7f;
    let [a, b]: [u8; 2] = rand::random();
    Identity {
        peer_id,
        user_id: [a, b, 0, 0, 0, 0, 0, 0],
        ip: [10, 0, 0, 2].into(),
        // Only selects the key peers scramble with; nothing listens on it.
        port: rand::random_range(10_000..60_000),
    }
}
