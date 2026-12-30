//! The `"tvbus"` provider: public TVBus channels over TCP, through the `tvbus` crate. Off unless
//! `tvbus.enabled` is set. An id is the text after `tvbus://`.
//!
//! Addresses identify channels and brokers, so neither they nor peer addresses are ever logged.

use crate::provider::{
    ProviderError, SourceStats, StatsHandle, StatsReader, StreamProvider, TsSource,
};
use crate::session_policy::SessionPolicy;
use crate::start_failure::ProviderStartFailure;
use crate::startup_buffer::StartupBufferedSource;
use acestream_swarm::http_fetch::{self, FetchPolicy, FetchUrl, PostRequest};
use async_trait::async_trait;
use bytes::Bytes;
use media::mpegts::{is_aligned, TsResync};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tvbus::broker::{HttpReply, HttpRequest, MAX_REPLY};
use tvbus::{Address, MediaStream, OpenError, PeerStream, StreamError, Transport};

const SCHEME: &str = "tvbus://";
/// How long a start may take to produce usable media once the broker has accepted.
const FIRST_BLOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Started this much further back than the startup buffer needs, to allow for keyframes.
const START_MARGIN: Duration = Duration::from_secs(5);
const RATE_WINDOW: Duration = Duration::from_secs(1);

/// The engine's outbound rules: its proxy, bundled TLS roots, no redirects, and public
/// addresses only.
struct EngineTransport;

#[async_trait]
impl Transport for EngineTransport {
    async fn post(&self, request: HttpRequest) -> io::Result<HttpReply> {
        let policy = FetchPolicy {
            allow_non_global: false,
        };
        let url = FetchUrl::parse_source(&request.url, policy).map_err(io::Error::other)?;
        let (status, body) = http_fetch::post(PostRequest {
            url: &url,
            policy,
            headers: &request.headers,
            body: request.body,
            max_body: MAX_REPLY,
            connect_timeout: Duration::from_secs(10),
            deadline: Duration::from_secs(15),
        })
        .await
        .map_err(io::Error::other)?;
        Ok(HttpReply { status, body })
    }

    async fn dial(&self, peer: SocketAddrV4) -> io::Result<Box<dyn PeerStream>> {
        let stream = acestream_swarm::proxy::connect_untrusted_peer(peer).await?;
        Ok(Box::new(stream))
    }
}

pub struct TvbusProvider {
    transport: Arc<dyn Transport>,
    session_policy: watch::Receiver<Arc<SessionPolicy>>,
}

impl TvbusProvider {
    pub fn new(session_policy: watch::Receiver<Arc<SessionPolicy>>) -> Self {
        Self::with_transport(Arc::new(EngineTransport), session_policy)
    }

    pub(crate) fn with_transport(
        transport: Arc<dyn Transport>,
        session_policy: watch::Receiver<Arc<SessionPolicy>>,
    ) -> Self {
        Self {
            transport,
            session_policy,
        }
    }
}

/// Drop the scheme, which players and playlists may include.
fn channel_id(id: &str) -> &str {
    match id.split_at_checked(SCHEME.len()) {
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case(SCHEME) => rest,
        _ => id,
    }
}

fn address(id: &str) -> Result<Address, ProviderError> {
    // Always read as an envelope: a plain `sop://` address may not name a broker here.
    format!("{SCHEME}{}", channel_id(id))
        .parse()
        .map_err(|error| ProviderError::Unresolvable(format!("invalid TVBus address: {error}")))
}

fn open_error(error: OpenError) -> ProviderError {
    match error {
        OpenError::Offline => ProviderError::NoPeers(error.to_string()),
        OpenError::Transport(_) => ProviderError::Network(error.to_string()),
        _ => ProviderError::Backend(error.to_string()),
    }
}

fn stream_error(error: StreamError) -> ProviderError {
    match error {
        StreamError::NoPeers | StreamError::Stalled | StreamError::Offline => {
            ProviderError::NoPeers(error.to_string())
        }
        StreamError::UnsupportedMedia => ProviderError::Unresolvable(error.to_string()),
        StreamError::Closed => ProviderError::Backend(error.to_string()),
    }
}

#[async_trait]
impl StreamProvider for TvbusProvider {
    fn network(&self) -> &'static str {
        "tvbus"
    }

    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_with_progress(id, crate::start_status::StartProgress::none())
            .await
            .map_err(|failure| failure.error)
    }

    async fn open_with_progress(
        &self,
        id: &str,
        progress: crate::start_status::StartProgress,
    ) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        let address = address(id)?;
        let startup = self.session_policy.borrow().startup_buffer;
        let behind = Duration::from_millis(startup.target_ms) + START_MARGIN;
        let stream = tvbus::open(&address, self.transport.clone(), behind)
            .await
            .map_err(|error| {
                crate::alog!("[tvbus] start failed: {error}");
                open_error(error)
            })?;
        let registered = Instant::now();
        progress.resolved();
        let stats = Arc::new(Stats {
            stream: stream.stats(),
            rate: Mutex::new((Instant::now(), 0, 0)),
        });
        let mut source = TvbusSource {
            stream,
            stats,
            ready: VecDeque::new(),
            realigner: Realigner::default(),
            received: false,
            discontinuity: false,
        };
        // Wait for whole packets, so that a channel without usable peers or media fails instead
        // of playing nothing.
        let first = tokio::time::timeout(FIRST_BLOCK_TIMEOUT, source.fill())
            .await
            .unwrap_or(Err(if source.received {
                StreamError::UnsupportedMedia
            } else {
                StreamError::NoPeers
            }));
        if let Err(error) = first {
            crate::alog!("[tvbus] start failed: {error}");
            source.shutdown().await;
            return Err(stream_error(error).into());
        }
        crate::alog!(
            "[tvbus] first media after {} ms",
            registered.elapsed().as_millis()
        );
        Ok(StartupBufferedSource::for_live(
            Box::new(source),
            startup,
            None,
            registered,
        ))
    }

    fn canonical_id<'a>(&self, id: &'a str) -> Cow<'a, str> {
        Cow::Borrowed(channel_id(id))
    }

    fn check_openable(&self, id: &str) -> Result<(), ProviderError> {
        address(id).map(|_| ())
    }
}

struct Stats {
    stream: tvbus::client::StatsHandle,
    /// When the download rate was last measured, the byte count then, and the rate.
    rate: Mutex<(Instant, u64, u64)>,
}

impl StatsReader for Stats {
    fn snapshot(&self) -> SourceStats {
        let mut rate = self.rate.lock().unwrap();
        // Read under the lock, so that the count is never older than the stored one.
        let stats = self.stream.snapshot();
        let elapsed = rate.0.elapsed();
        if elapsed >= RATE_WINDOW {
            let bytes = u128::from(stats.downloaded - rate.1);
            let per_second = bytes * 1000 / elapsed.as_millis();
            *rate = (Instant::now(), stats.downloaded, per_second as u64);
        }
        SourceStats {
            peers: stats.peers,
            buffer_ms: u64::from(stats.buffered_blocks) * u64::from(stats.block_ms),
            download_rate: rate.2,
            downloaded: stats.downloaded,
            ..SourceStats::default()
        }
    }
}

/// Whole packets, and whether media is missing right before them.
type Chunk = (Bytes, bool);

/// Cuts blocks into whole packets. Every block seen so far held whole packets, so those pass
/// through uncopied until one does not.
#[derive(Default)]
struct Realigner {
    resync: Option<TsResync>,
    /// Packets were output since the last gap, so the next block should start with one.
    continuing: bool,
    /// Whether media is missing before the next packet.
    lost: bool,
}

impl Realigner {
    fn push(&mut self, block: tvbus::Block, ready: &mut VecDeque<Chunk>) {
        if block.discontinuity {
            *self = Self {
                lost: true,
                ..Self::default()
            };
        }
        if self.resync.is_none() && is_aligned(&block.media) {
            self.continuing = true;
            ready.push_back((block.media, std::mem::take(&mut self.lost)));
            return;
        }
        let output = self
            .resync
            .get_or_insert_with(TsResync::new)
            .push_report(&block.media);
        // `TsResync` does not report what it drops before its first packet.
        if self.continuing {
            let dropped = output.selected.first().map_or(output.consumed, |s| s.start);
            self.lost |= dropped > 0;
            self.continuing = output.selected.is_empty();
        }
        let media = Bytes::from(output.bytes);
        let mut start = 0;
        for boundary in output.boundaries {
            if boundary.output_offset > start {
                let chunk = media.slice(start..boundary.output_offset);
                ready.push_back((chunk, std::mem::take(&mut self.lost)));
                start = boundary.output_offset;
            }
            self.lost = true;
        }
        if start < media.len() {
            ready.push_back((media.slice(start..), std::mem::take(&mut self.lost)));
        }
    }
}

struct TvbusSource {
    stream: MediaStream,
    stats: Arc<Stats>,
    ready: VecDeque<Chunk>,
    realigner: Realigner,
    received: bool,
    discontinuity: bool,
}

impl TvbusSource {
    /// Wait until `ready` holds media.
    async fn fill(&mut self) -> Result<(), StreamError> {
        while self.ready.is_empty() {
            let block = self.stream.next().await?;
            self.received = true;
            self.realigner.push(block, &mut self.ready);
        }
        Ok(())
    }
}

#[async_trait]
impl TsSource for TvbusSource {
    async fn next(&mut self) -> Option<Bytes> {
        if let Err(error) = self.fill().await {
            if error != StreamError::Closed {
                crate::alog!("[tvbus] stream ended: {error}");
            }
            return None;
        }
        let (media, lost) = self.ready.pop_front()?;
        self.discontinuity |= lost;
        Some(media)
    }

    async fn shutdown(&mut self) {
        self.stream.shutdown().await;
    }

    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }

    fn stats(&self) -> SourceStats {
        self.stats.snapshot()
    }

    fn stats_handle(&self) -> Option<StatsHandle> {
        Some(self.stats.clone())
    }
}

#[cfg(test)]
mod tests;
