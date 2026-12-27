//! Async BEP-15 announce: connect then announce over one UdpSocket, with bounded UDP
//! retries, transaction-id filtering, and short-lived `connection_id` reuse.
use crate::codec::{
    build_announce_request, build_connect_request, parse_announce_response, parse_connect_response,
    AnnounceEvent, TransferState,
};
use crate::{Result, TrackerError};
use std::collections::HashMap;
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::time::timeout;

const RECV_TIMEOUT: Duration = Duration::from_secs(8);
const RETRY_INTERVAL: Duration = Duration::from_millis(750);
const MAX_STRAY_DATAGRAMS: usize = 16;
/// BEP-15 `connection_id`s remain valid for 60 s; reuse them for 50 s so warm announces and
/// periodic seeder refreshes complete in 1 RTT instead of 2 RTT.
const CONN_ID_TTL: Duration = Duration::from_secs(50);
const MAX_CONN_CACHE_ENTRIES: usize = 256;

#[derive(Default)]
struct ConnIdCache {
    entries: HashMap<SocketAddrV4, (u64, Instant)>,
}

impl ConnIdCache {
    fn get(&mut self, tracker: SocketAddrV4, now: Instant) -> Option<u64> {
        self.entries.retain(|_, (_, expires)| *expires > now);
        self.entries.get(&tracker).map(|(id, _)| *id)
    }

    fn insert(&mut self, tracker: SocketAddrV4, conn_id: u64, now: Instant) {
        self.entries.retain(|_, (_, expires)| *expires > now);
        if self.entries.len() >= MAX_CONN_CACHE_ENTRIES && !self.entries.contains_key(&tracker) {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, expires))| *expires)
                .map(|(k, _)| *k)
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(tracker, (conn_id, now + CONN_ID_TTL));
    }

    fn remove(&mut self, tracker: SocketAddrV4) {
        self.entries.remove(&tracker);
    }
}

fn global_conn_cache() -> &'static Mutex<ConnIdCache> {
    static CACHE: OnceLock<Mutex<ConnIdCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(ConnIdCache::default()))
}

/// Announce to a UDP tracker and return its peer list.
#[allow(clippy::too_many_arguments)]
pub async fn announce(
    tracker: SocketAddrV4,
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    port: u16,
    num_want: i32,
    transfer: TransferState,
    event: AnnounceEvent,
) -> Result<Vec<SocketAddrV4>> {
    announce_with_options(
        tracker,
        infohash,
        peer_id,
        port,
        num_want,
        transfer,
        event,
        global_conn_cache(),
        RETRY_INTERVAL,
        RECV_TIMEOUT,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn announce_with_options(
    tracker: SocketAddrV4,
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    port: u16,
    num_want: i32,
    transfer: TransferState,
    event: AnnounceEvent,
    cache: &Mutex<ConnIdCache>,
    retry_interval: Duration,
    total_timeout: Duration,
) -> Result<Vec<SocketAddrV4>> {
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    sock.connect(SocketAddr::V4(tracker)).await?;
    let mut buf = [0u8; 4096];
    let overall_deadline = tokio::time::Instant::now() + total_timeout;

    // Fast path: reuse a recently obtained BEP-15 connection_id (1 RTT). If the tracker
    // expired or rejected it, drop the cached id and fall back to a fresh connect + announce.
    let cached_id = cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(tracker, Instant::now());
    if let Some(connection_id) = cached_id {
        let atxid: u32 = rand::random();
        let req = build_announce_request(
            connection_id,
            atxid,
            infohash,
            peer_id,
            port,
            num_want,
            &transfer,
            event,
        );
        // Give a cached announce one retry interval before falling back to a fresh connect so
        // a tracker that silently drops an expired connection_id still fits within the 2 s
        // discovery deadline.
        let fast_deadline = overall_deadline.min(tokio::time::Instant::now() + retry_interval);
        match send_and_recv(&sock, &req, atxid, &mut buf, retry_interval, fast_deadline).await {
            Ok(n) => match parse_announce_response(&buf[..n], atxid) {
                Ok((_interval, peers)) => return Ok(peers),
                Err(_) => {
                    cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(tracker);
                }
            },
            Err(_) => {
                cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(tracker);
            }
        }
    }

    // Fresh connect (with bounded UDP retry).
    let ctxid: u32 = rand::random();
    let creq = build_connect_request(ctxid);
    let n = send_and_recv(
        &sock,
        &creq,
        ctxid,
        &mut buf,
        retry_interval,
        overall_deadline,
    )
    .await?;
    let connection_id = parse_connect_response(&buf[..n], ctxid)?;
    cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(tracker, connection_id, Instant::now());

    // Announce (with bounded UDP retry; skips late duplicate connect replies by txid).
    let atxid: u32 = rand::random();
    let req = build_announce_request(
        connection_id,
        atxid,
        infohash,
        peer_id,
        port,
        num_want,
        &transfer,
        event,
    );
    let n = send_and_recv(
        &sock,
        &req,
        atxid,
        &mut buf,
        retry_interval,
        overall_deadline,
    )
    .await?;
    let (_interval, peers) = parse_announce_response(&buf[..n], atxid)?;
    Ok(peers)
}

/// Send `req` and wait for a datagram carrying `expected_txid` at bytes `4..8`, resending `req`
/// every `retry_interval` until `deadline`. Stray datagrams with a different transaction id
/// (for example a late duplicate `connect` response arriving during `announce`) are skipped up
/// to `MAX_STRAY_DATAGRAMS` without poisoning the exchange.
async fn send_and_recv(
    sock: &UdpSocket,
    req: &[u8],
    expected_txid: u32,
    buf: &mut [u8],
    retry_interval: Duration,
    deadline: tokio::time::Instant,
) -> Result<usize> {
    let mut stray = 0usize;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(TrackerError::Timeout);
        }
        sock.send(req).await?;
        let attempt_deadline = deadline.min(now + retry_interval);
        loop {
            let remaining = attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match timeout(remaining, sock.recv(buf)).await {
                Ok(Ok(n)) => {
                    if n >= 8 {
                        let txid = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
                        if txid == expected_txid {
                            return Ok(n);
                        }
                    }
                    stray += 1;
                    if stray > MAX_STRAY_DATAGRAMS {
                        return Err(TrackerError::TransactionMismatch);
                    }
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => break, // retry interval elapsed; retransmit
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Deterministic: a local fake "tracker" that answers one connect + one announce.
    #[tokio::test]
    async fn announce_against_local_fake_tracker() {
        use tokio::net::UdpSocket;
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            // connect
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            let txid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            assert_eq!(n, 16);
            let mut resp = Vec::new();
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&txid.to_be_bytes());
            resp.extend_from_slice(&42u64.to_be_bytes()); // conn id
            server.send_to(&resp, peer).await.unwrap();
            // announce
            let (_n, peer) = server.recv_from(&mut buf).await.unwrap();
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut ar = Vec::new();
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&atxid.to_be_bytes());
            ar.extend_from_slice(&1800u32.to_be_bytes());
            ar.extend_from_slice(&0u32.to_be_bytes());
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&[9, 9, 9, 9]);
            ar.extend_from_slice(&1234u16.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();
        });

        let server_v4 = match server_addr {
            std::net::SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let peers = announce(
            server_v4,
            &[1u8; 20],
            &[2u8; 20],
            6881,
            50,
            TransferState::default(),
            AnnounceEvent::Started,
        )
        .await
        .unwrap();
        assert_eq!(peers, vec!["9.9.9.9:1234".parse().unwrap()]);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn retry_recovers_from_dropped_connect_and_announce_packets() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_v4 = match server.local_addr().unwrap() {
            SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            // Drop first connect packet, answer the retry.
            let (n1, _) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n1, 16);
            let (n2, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n2, 16);
            let ctxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut resp = Vec::new();
            resp.extend_from_slice(&0u32.to_be_bytes());
            resp.extend_from_slice(&ctxid.to_be_bytes());
            resp.extend_from_slice(&77u64.to_be_bytes());
            server.send_to(&resp, peer).await.unwrap();

            // Drop first announce packet, answer the retry.
            let (a1, _) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(a1, 98);
            let (a2, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(a2, 98);
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut ar = Vec::new();
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&atxid.to_be_bytes());
            ar.extend_from_slice(&1800u32.to_be_bytes());
            ar.extend_from_slice(&0u32.to_be_bytes());
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&[203, 0, 113, 10]);
            ar.extend_from_slice(&8621u16.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();
        });

        let cache = Mutex::new(ConnIdCache::default());
        let peers = announce_with_options(
            server_v4,
            &[1u8; 20],
            &[2u8; 20],
            6881,
            50,
            TransferState::default(),
            AnnounceEvent::Started,
            &cache,
            Duration::from_millis(50),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(peers, vec!["203.0.113.10:8621".parse().unwrap()]);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn late_duplicate_connect_reply_does_not_poison_announce() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_v4 = match server.local_addr().unwrap() {
            SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let ctxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut cresp = Vec::new();
            cresp.extend_from_slice(&0u32.to_be_bytes());
            cresp.extend_from_slice(&ctxid.to_be_bytes());
            cresp.extend_from_slice(&99u64.to_be_bytes());
            server.send_to(&cresp, peer).await.unwrap();

            // Receive announce, then send a stray duplicate connect response BEFORE the real
            // announce response — simulating a delayed retry reply arriving during announce.
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            server.send_to(&cresp, peer).await.unwrap();

            let mut ar = Vec::new();
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&atxid.to_be_bytes());
            ar.extend_from_slice(&1800u32.to_be_bytes());
            ar.extend_from_slice(&0u32.to_be_bytes());
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&[203, 0, 113, 11]);
            ar.extend_from_slice(&8622u16.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();
        });

        let cache = Mutex::new(ConnIdCache::default());
        let peers = announce_with_options(
            server_v4,
            &[3u8; 20],
            &[4u8; 20],
            6881,
            50,
            TransferState::default(),
            AnnounceEvent::Started,
            &cache,
            Duration::from_millis(200),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(peers, vec!["203.0.113.11:8622".parse().unwrap()]);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn cached_connection_id_reuses_one_rtt_and_falls_back_on_tracker_error() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_v4 = match server.local_addr().unwrap() {
            SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            // Call 1: connect + announce (issues conn_id 101).
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let ctxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut cresp = Vec::new();
            cresp.extend_from_slice(&0u32.to_be_bytes());
            cresp.extend_from_slice(&ctxid.to_be_bytes());
            cresp.extend_from_slice(&101u64.to_be_bytes());
            server.send_to(&cresp, peer).await.unwrap();

            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            assert_eq!(u64::from_be_bytes(buf[..8].try_into().unwrap()), 101);
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut ar = Vec::new();
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&atxid.to_be_bytes());
            ar.extend_from_slice(&1800u32.to_be_bytes());
            ar.extend_from_slice(&0u32.to_be_bytes());
            ar.extend_from_slice(&1u32.to_be_bytes());
            ar.extend_from_slice(&[203, 0, 113, 12]);
            ar.extend_from_slice(&8621u16.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();

            // Call 2: direct announce with cached conn_id 101 (no connect packet!).
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(
                n, 98,
                "second announce must skip connect using cached conn_id"
            );
            assert_eq!(u64::from_be_bytes(buf[..8].try_into().unwrap()), 101);
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            ar[4..8].copy_from_slice(&atxid.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();

            // Call 3: server rejects stale conn_id 101 with action=3 error; client must fall back
            // to fresh connect (conn_id 202) and complete announce.
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            let mut eresp = Vec::new();
            eresp.extend_from_slice(&3u32.to_be_bytes());
            eresp.extend_from_slice(&atxid.to_be_bytes());
            eresp.extend_from_slice(b"expired connection_id");
            server.send_to(&eresp, peer).await.unwrap();

            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16, "fallback must perform fresh connect");
            let ctxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            cresp[4..8].copy_from_slice(&ctxid.to_be_bytes());
            cresp[8..16].copy_from_slice(&202u64.to_be_bytes());
            server.send_to(&cresp, peer).await.unwrap();

            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            assert_eq!(u64::from_be_bytes(buf[..8].try_into().unwrap()), 202);
            let atxid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            ar[4..8].copy_from_slice(&atxid.to_be_bytes());
            server.send_to(&ar, peer).await.unwrap();
        });

        let cache = Mutex::new(ConnIdCache::default());
        for _ in 0..3 {
            let peers = announce_with_options(
                server_v4,
                &[5u8; 20],
                &[6u8; 20],
                6881,
                50,
                TransferState::default(),
                AnnounceEvent::Started,
                &cache,
                Duration::from_millis(200),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
            assert_eq!(peers, vec!["203.0.113.12:8621".parse().unwrap()]);
        }
        handle.await.unwrap();
    }

    #[tokio::test]
    #[ignore = "bounded synthetic UDP tracker benchmark; run explicitly in release mode"]
    async fn udp_tracker_announce_measurement() {
        const ITERATIONS: usize = 50;
        const ONE_WAY_DELAY: Duration = Duration::from_millis(10);

        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_v4 = match server.local_addr().unwrap() {
            SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let srv = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            while let Ok((n, peer)) = server.recv_from(&mut buf).await {
                tokio::time::sleep(ONE_WAY_DELAY).await;
                if n == 16 {
                    let txid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
                    let mut resp = Vec::with_capacity(16);
                    resp.extend_from_slice(&0u32.to_be_bytes());
                    resp.extend_from_slice(&txid.to_be_bytes());
                    resp.extend_from_slice(&42u64.to_be_bytes());
                    let _ = server.send_to(&resp, peer).await;
                } else if n >= 98 {
                    let txid = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
                    let mut ar = Vec::with_capacity(26);
                    ar.extend_from_slice(&1u32.to_be_bytes());
                    ar.extend_from_slice(&txid.to_be_bytes());
                    ar.extend_from_slice(&1800u32.to_be_bytes());
                    ar.extend_from_slice(&0u32.to_be_bytes());
                    ar.extend_from_slice(&1u32.to_be_bytes());
                    ar.extend_from_slice(&[203, 0, 113, 1]);
                    ar.extend_from_slice(&8621u16.to_be_bytes());
                    let _ = server.send_to(&ar, peer).await;
                }
            }
        });

        for trial in 0..=3 {
            let modes = if trial % 2 == 0 {
                ["cold_2rtt", "cached_1rtt"]
            } else {
                ["cached_1rtt", "cold_2rtt"]
            };
            for mode in modes {
                let cache = Mutex::new(ConnIdCache::default());
                if mode == "cached_1rtt" {
                    // Warm once before timing.
                    let _ = announce_with_options(
                        server_v4,
                        &[1u8; 20],
                        &[2u8; 20],
                        6881,
                        50,
                        TransferState::default(),
                        AnnounceEvent::Started,
                        &cache,
                        RETRY_INTERVAL,
                        RECV_TIMEOUT,
                    )
                    .await
                    .unwrap();
                }
                let start = Instant::now();
                for _ in 0..ITERATIONS {
                    if mode == "cold_2rtt" {
                        cache.lock().unwrap().remove(server_v4);
                    }
                    let peers = announce_with_options(
                        server_v4,
                        &[1u8; 20],
                        &[2u8; 20],
                        6881,
                        50,
                        TransferState::default(),
                        AnnounceEvent::Started,
                        &cache,
                        RETRY_INTERVAL,
                        RECV_TIMEOUT,
                    )
                    .await
                    .unwrap();
                    assert_eq!(peers.len(), 1);
                }
                let seconds = start.elapsed().as_secs_f64();
                if trial != 0 {
                    let ms_per_announce = (seconds * 1e3) / ITERATIONS as f64;
                    println!(
                        "{{\"mode\":\"{mode}\",\"iterations\":{ITERATIONS},\"trial\":{trial},\"seconds\":{seconds:.6},\"ms_per_announce\":{ms_per_announce:.2}}}"
                    );
                }
            }
        }
        srv.abort();
    }

    #[tokio::test]
    #[ignore] // live network: hits the real Acestream tracker
    async fn announce_against_real_tracker() {
        use tokio::net::lookup_host;
        let addr = lookup_host("t1.torrentstream.org:2710")
            .await
            .unwrap()
            .next()
            .unwrap();
        let v4 = match addr {
            std::net::SocketAddr::V4(a) => a,
            _ => panic!("want v4"),
        };
        let infohash = hex::decode("50e93529d3eb46a50506b14464185a15292d6e47").unwrap();
        let mut ih = [0u8; 20];
        ih.copy_from_slice(&infohash);
        let peers = announce(
            v4,
            &ih,
            &[7u8; 20],
            6881,
            50,
            TransferState::default(),
            AnnounceEvent::Started,
        )
        .await
        .unwrap();
        println!("live tracker returned {} peers", peers.len());
    }
}
