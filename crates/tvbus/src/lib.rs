//! Client for public, unencrypted TVBus channels, written from
//! `docs/protocol/notes/77-tvbus-public-client.md`.
//!
//! It is TCP only: peers that need the modified ENet, KCP or a relay are ignored, so playback
//! depends on a channel having peers that accept inbound TCP (so far, only cache nodes have).
//! It downloads only, and advertises an empty availability map. Accounts, access codes and
//! premium channels are out of scope.
//!
//! The crate opens no sockets itself. The caller supplies a [`Transport`], which keeps proxying,
//! TLS and address policy in one place. Errors and `Debug` output never contain a channel
//! address, a broker host or a peer address.

pub mod address;
pub mod broker;
pub mod client;
mod crypto;
mod peer;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
pub mod wire;

pub use address::{Address, AddressError};
pub use client::{open, Block, MediaStream, OpenError, Stats, StreamError};

use async_trait::async_trait;
use std::io;
use std::net::SocketAddrV4;
use tokio::io::{AsyncRead, AsyncWrite};

/// A connected peer byte stream.
pub trait PeerStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PeerStream for T {}

/// All network access. Addresses come from the channel address, the broker and other peers, so
/// an implementation must apply its own destination policy to both methods and bound their time.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    /// POST `request` without following redirects. The reply body must be capped at
    /// [`broker::MAX_REPLY`] bytes and must not be decompressed.
    async fn post(&self, request: broker::HttpRequest) -> io::Result<broker::HttpReply>;
    /// Open a TCP connection to a peer.
    async fn dial(&self, peer: SocketAddrV4) -> io::Result<Box<dyn PeerStream>>;
}
