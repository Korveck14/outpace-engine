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
use ace_media::mpegts::{is_aligned, TsResync};
use ace_swarm::http_fetch::{self, FetchPolicy, FetchUrl, PostRequest};
use async_trait::async_trait;
use bytes::Bytes;
use std::borrow::Cow;
use std::io;
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tvbus::broker::{HttpReply, HttpRequest, MAX_REPLY};
use tvbus::{Address, MediaStream, OpenError, PeerStream, StreamError, Transport};

const SCHEME: &str = "tvbus://";
/// How long a start may take to produce media once the broker has accepted.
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
        let stream = ace_swarm::proxy::connect_untrusted_peer(peer).await?;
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
        let mut stream = tvbus::open(&address, self.transport.clone(), behind)
            .await
            .map_err(|error| {
                crate::alog!("[tvbus] start failed: {error}");
                open_error(error)
            })?;
        let registered = Instant::now();
        progress.resolved();
        // Wait for media, so that a channel without usable peers fails instead of playing nothing.
        let first = tokio::time::timeout(FIRST_BLOCK_TIMEOUT, stream.next())
            .await
            .unwrap_or(Err(StreamError::NoPeers));
        let first = match first {
            Ok(block) => block,
            Err(error) => {
                crate::alog!("[tvbus] start failed: {error}");
                stream.shutdown().await;
                return Err(stream_error(error).into());
            }
        };
        crate::alog!(
            "[tvbus] first media after {} ms",
            registered.elapsed().as_millis()
        );
        let stats = Arc::new(Stats {
            stream: stream.stats(),
            rate: Mutex::new((Instant::now(), 0, 0)),
        });
        let source = TvbusSource {
            stream,
            first: Some(first),
            stats,
            resync: None,
            discontinuity: false,
        };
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
        let stats = self.stream.snapshot();
        let mut rate = self.rate.lock().unwrap();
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

struct TvbusSource {
    stream: MediaStream,
    /// The block that proved the channel plays.
    first: Option<tvbus::Block>,
    stats: Arc<Stats>,
    /// Set once a block does not hold whole packets. Every block seen so far has.
    resync: Option<TsResync>,
    discontinuity: bool,
}

#[async_trait]
impl TsSource for TvbusSource {
    async fn next(&mut self) -> Option<Bytes> {
        loop {
            let block = match self.first.take() {
                Some(block) => block,
                None => match self.stream.next().await {
                    Ok(block) => block,
                    Err(StreamError::Closed) => return None,
                    Err(error) => {
                        crate::alog!("[tvbus] stream ended: {error}");
                        return None;
                    }
                },
            };
            if block.discontinuity {
                self.resync = None;
                self.discontinuity = true;
            }
            if self.resync.is_none() && is_aligned(&block.media) {
                return Some(block.media);
            }
            let resync = self.resync.get_or_insert_with(TsResync::new);
            let output = resync.push_report(&block.media);
            self.discontinuity |= output.discarded_bytes > 0;
            if !output.bytes.is_empty() {
                return Some(output.bytes.into());
            }
        }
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
