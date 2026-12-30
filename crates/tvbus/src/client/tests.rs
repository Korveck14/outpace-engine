//! Playback against scripted in-memory peers, on Tokio's paused clock.

use super::*;
use crate::broker::{encode_reply, HttpReply, HttpRequest};
use crate::{wire, PeerStream};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddrV4;
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::time::{sleep, Instant};

const CHANNEL: u32 = 0x0100_000b;
const BLOCK_MS: u64 = 500;
const WINDOW: u32 = 112;
const FIRST: u32 = 1000;

/// What a scripted peer does. All peers serve the same clocked channel.
#[derive(Clone)]
struct Script {
    /// Blocks this peer advertises but never answers.
    silent: Vec<u32>,
    /// Blocks it answers with "not available".
    denies: Vec<u32>,
    /// Blocks it does not advertise.
    lacks: Vec<u32>,
    close_after: Option<Duration>,
    media_type: u32,
    /// Added to the clock-derived window start at a given time since the test began.
    jump: Option<(Duration, i64)>,
    /// Blocks stop appearing after this long.
    pause_after: Duration,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            silent: vec![],
            denies: vec![],
            lacks: vec![],
            close_after: None,
            media_type: 11,
            jump: None,
            pause_after: Duration::MAX,
        }
    }
}

struct Fake {
    replies: Mutex<Vec<Value>>,
    scripts: HashMap<SocketAddrV4, Script>,
    began: Instant,
    posts: AtomicUsize,
    dials: AtomicUsize,
    live: Arc<AtomicUsize>,
    quits: Arc<AtomicUsize>,
    served: Arc<Mutex<Vec<(u16, u32)>>>,
}

fn record(index: usize) -> Value {
    json!({"peer_id": format!("{:016x}", index + 1), "external_ip": "192.0.2.1",
        "external_port": (4000 + index).to_string(), "internal_ip": "10.0.0.9",
        "internal_port": "5100", "link_type": "82"})
}

fn fake(scripts: Vec<Script>) -> Arc<Fake> {
    let peers: Vec<_> = (0..scripts.len()).map(record).collect();
    let reply = json!({"result_code": "0", "peers": peers,
        "stream_info": {"block_time": BLOCK_MS.to_string()}});
    let scripts = scripts.into_iter().enumerate();
    Arc::new(Fake {
        replies: Mutex::new(vec![reply]),
        scripts: scripts
            .map(|(index, script)| {
                let port = 4000 + index as u16;
                (SocketAddrV4::new([192, 0, 2, 1].into(), port), script)
            })
            .collect(),
        began: Instant::now(),
        posts: AtomicUsize::new(0),
        dials: AtomicUsize::new(0),
        live: Arc::default(),
        quits: Arc::default(),
        served: Arc::default(),
    })
}

#[async_trait]
impl Transport for Fake {
    async fn post(&self, request: HttpRequest) -> io::Result<HttpReply> {
        self.posts.fetch_add(1, Relaxed);
        let seed = request.headers.iter().find(|(k, _)| *k == "X-Message-Seed");
        let mut peer_id = [0; 8];
        hex::decode_to_slice(&seed.unwrap().1, &mut peer_id).unwrap();
        // The last reply repeats.
        let mut replies = self.replies.lock().unwrap();
        let reply = if replies.len() > 1 {
            replies.remove(0)
        } else {
            replies[0].clone()
        };
        Ok(HttpReply {
            status: 200,
            body: encode_reply(&reply, peer_id),
        })
    }

    async fn dial(&self, peer: SocketAddrV4) -> io::Result<Box<dyn PeerStream>> {
        self.dials.fetch_add(1, Relaxed);
        let Some(script) = self.scripts.get(&peer).cloned() else {
            return Err(io::ErrorKind::ConnectionRefused.into());
        };
        // Small enough that messages arrive split.
        let (ours, theirs) = tokio::io::duplex(1000);
        let (live, quits, served) = (self.live.clone(), self.quits.clone(), self.served.clone());
        let began = self.began;
        tokio::spawn(async move {
            live.fetch_add(1, Relaxed);
            let _ = serve(theirs, script, began, peer.port(), quits, served).await;
            live.fetch_sub(1, Relaxed);
        });
        Ok(Box::new(ours))
    }
}

/// A recognizable block of 1 to 5 fragments.
fn media(id: u32) -> Vec<u8> {
    let len = 188 * (1 + id as usize % 5) * 7;
    (0..len).map(|at| (at as u32 ^ id) as u8).collect()
}

fn message(version: u8, kind: u8, body: &[u8], key: u8) -> Vec<u8> {
    let mut out = ((body.len() + 4) as u16).to_be_bytes().to_vec();
    out.extend([version, kind]);
    out.extend(body);
    wire::scramble(&mut out, key);
    out
}

async fn receive(stream: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Vec<u8>> {
    let len = stream.read_u16().await?;
    let mut out = len.to_be_bytes().to_vec();
    out.resize(usize::from(len), 0);
    stream.read_exact(&mut out[2..]).await?;
    wire::scramble(&mut out, wire::scramble_key(5100));
    Ok(out)
}

async fn serve(
    stream: DuplexStream,
    script: Script,
    began: Instant,
    port: u16,
    quits: Arc<AtomicUsize>,
    served: Arc<Mutex<Vec<(u16, u32)>>>,
) -> io::Result<()> {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let hello = receive(&mut reader).await?;
    assert_eq!((hello[3], hello.len()), (5, 54));
    assert_eq!(hello[4..8], CHANNEL.to_be_bytes());
    let key = wire::scramble_key(u16::from_be_bytes([hello[26], hello[27]]));
    let mut accept = vec![2, 0x8b, 0, 9, 0x20];
    accept.extend(&CHANNEL.to_be_bytes()[1..]);
    accept.extend([9; 8]);
    writer.write_all(&message(1, 1, &accept, key)).await?;

    let opened = Instant::now();
    let (inbox, mut messages) = mpsc::channel(8);
    tokio::spawn(async move {
        while let Ok(message) = receive(&mut reader).await {
            if inbox.send(message).await.is_err() {
                break;
            }
        }
    });
    let mut maps = tokio::time::interval(Duration::from_millis(BLOCK_MS));
    loop {
        let message_in = tokio::select! {
            message = messages.recv() => match message {
                Some(message) => message,
                None => return Ok(()),
            },
            _ = maps.tick() => {
                if script.close_after.is_some_and(|after| opened.elapsed() >= after) {
                    return Ok(());
                }
                let clock = began.elapsed().min(script.pause_after);
                let mut start = i64::from(FIRST) + (clock.as_millis() as u64 / BLOCK_MS) as i64;
                if let Some((at, by)) = script.jump {
                    if began.elapsed() >= at {
                        start += by;
                    }
                }
                let start = start as u32;
                let mut body = CHANNEL.to_be_bytes().to_vec();
                body.extend(start.to_be_bytes());
                body.resize(30, 0);
                body.resize(30 + WINDOW as usize / 4, 0);
                // As in a live window, the last few blocks do not exist yet.
                for index in 0..WINDOW - 6 {
                    let id = start + index;
                    if !script.lacks.contains(&id) {
                        let pair = if id.is_multiple_of(4) { 3 } else { 1 };
                        body[30 + index as usize / 4] |= pair << (6 - 2 * (index % 4));
                    }
                }
                writer.write_all(&message(2, 0x29, &body, key)).await?;
                continue;
            }
        };
        match message_in[3] {
            6 => {
                quits.fetch_add(1, Relaxed);
                return Ok(());
            }
            0x1c => {
                let mut body = vec![0; 52];
                body[..4].copy_from_slice(&script.media_type.to_be_bytes());
                body[12..16].copy_from_slice(&(BLOCK_MS as u32).to_be_bytes());
                writer.write_all(&message(1, 0x1d, &body, key)).await?;
            }
            0x3c => {
                let first = u32::from_be_bytes(message_in[4..8].try_into().unwrap());
                for bit in 0..(message_in.len() - 12) * 8 {
                    if message_in[12 + bit / 8] >> (bit % 8) & 1 == 0 {
                        continue;
                    }
                    let id = first + bit as u32;
                    if script.silent.contains(&id) {
                        continue;
                    }
                    let mut head = id.to_be_bytes().to_vec();
                    if script.denies.contains(&id) {
                        head.extend([0xff, 0xff, 0xff, 0xff, 0]);
                        writer.write_all(&message(1, 0x3d, &head, key)).await?;
                        continue;
                    }
                    served.lock().unwrap().push((port, id));
                    sleep(Duration::from_millis(20)).await;
                    let media = media(id);
                    let cut = media.len().min(1427);
                    head.extend((media.len() as u32).to_be_bytes());
                    head.push(0);
                    head.extend(&media[..cut]);
                    writer.write_all(&message(1, 0x3d, &head, key)).await?;
                    for (index, part) in media[cut..].chunks(1428).enumerate() {
                        let offset = (cut + index * 1428) as u32;
                        let mut more = id.to_be_bytes().to_vec();
                        more.extend(&offset.to_be_bytes()[1..]);
                        more.push(0);
                        more.extend(part);
                        writer.write_all(&message(1, 0x3e, &more, key)).await?;
                    }
                }
            }
            0x29 => assert!(message_in[34..].iter().all(|byte| *byte == 0)),
            other => panic!("unexpected message {other:02x}"),
        }
    }
}

fn address() -> Address {
    format!("sop://broker.example:80/{CHANNEL}")
        .parse()
        .unwrap()
}

/// Read `count` blocks, returning each one's id and discontinuity mark.
async fn read(stream: &mut MediaStream, count: usize) -> Vec<(u32, bool)> {
    let mut out: Vec<(u32, bool)> = Vec::new();
    for _ in 0..count {
        let block = stream.next().await.unwrap();
        // The first byte is the id's low byte; the window is far shorter than 256 blocks.
        let near = out.last().map_or(FIRST, |(id, _)| *id);
        let id = (near.saturating_sub(100)..near + 156)
            .find(|id| *id as u8 == block.media[0])
            .unwrap();
        assert_eq!(block.media, media(id), "block {id}");
        out.push((id, block.discontinuity));
    }
    out
}

fn assert_consecutive(blocks: &[(u32, bool)]) {
    assert!(blocks.windows(2).all(|pair| pair[1].0 == pair[0].0 + 1));
    assert!(blocks.iter().all(|(_, discontinuity)| !discontinuity));
}

#[tokio::test(start_paused = true)]
async fn plays_consecutive_blocks_from_a_keyframe() {
    let fake = fake(vec![Script::default(); 2]);
    let mut stream = open(&address(), fake.clone()).await.unwrap();
    let blocks = read(&mut stream, 200).await;
    assert_consecutive(&blocks);
    // The newest block is FIRST + 105; 15 s is 30 blocks behind it, then back to a keyframe.
    assert_eq!(blocks[0].0, FIRST + 72);
    let stats = stream.stats().snapshot();
    assert_eq!((stats.peers, stats.block_ms, stats.skips), (2, 500, 0));
    assert!(stats.downloaded > 0 && stats.buffered_blocks <= 16);
    // Nothing is fetched twice, and both peers are used.
    let mut served = fake.served.lock().unwrap().clone();
    assert!((4000..4002).all(|port| served.iter().any(|(by, _)| *by == port)));
    served.sort_by_key(|(_, id)| *id);
    assert!(served.windows(2).all(|pair| pair[0].1 != pair[1].1));
}

#[tokio::test(start_paused = true)]
async fn asks_another_peer_when_a_request_goes_unanswered_or_is_refused() {
    let missing: Vec<u32> = (FIRST + 80..FIRST + 200).step_by(9).collect();
    let broken = Script {
        silent: missing.clone(),
        ..Script::default()
    };
    let refusing = Script {
        denies: missing.iter().map(|id| id + 1).collect(),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![broken, refusing]))
        .await
        .unwrap();
    assert_consecutive(&read(&mut stream, 150).await);
    assert_eq!(stream.stats().snapshot().skips, 0);
}

#[tokio::test(start_paused = true)]
async fn skips_a_block_nobody_has_and_marks_the_gap() {
    for script in [
        Script {
            lacks: vec![FIRST + 80, FIRST + 81],
            ..Script::default()
        },
        Script {
            denies: vec![FIRST + 80, FIRST + 81],
            ..Script::default()
        },
    ] {
        let mut stream = open(&address(), fake(vec![script])).await.unwrap();
        let blocks = read(&mut stream, 60).await;
        let gaps: Vec<_> = blocks.iter().filter(|(_, gap)| *gap).collect();
        assert!(blocks.iter().all(|(id, _)| *id != FIRST + 80));
        assert!(!gaps.is_empty() && gaps.len() <= 2, "{gaps:?}");
        assert!(blocks.contains(&(FIRST + 82, true)));
        assert!(stream.stats().snapshot().skips >= gaps.len() as u64);
    }
}

#[tokio::test(start_paused = true)]
async fn reconnects_to_a_peer_that_keeps_closing() {
    let script = Script {
        close_after: Some(Duration::from_secs(31)),
        ..Script::default()
    };
    let fake = fake(vec![script]);
    let mut stream = open(&address(), fake.clone()).await.unwrap();
    // About five sessions, each followed by a 15 s wait that the start distance absorbs.
    assert_consecutive(&read(&mut stream, 400).await);
    assert!(fake.dials.load(Relaxed) >= 4);
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_skips_instead_of_buffering_without_limit() {
    let fake = fake(vec![Script::default()]);
    let mut stream = open(&address(), fake.clone()).await.unwrap();
    read(&mut stream, 5).await;
    sleep(Duration::from_secs(300)).await;
    let held = stream.stats().snapshot().buffered_blocks;
    assert!(held <= 16, "{held}");
    assert!(fake.served.lock().unwrap().len() <= 5 + 3 + 16);
    // The held blocks are still good; then playback jumps to the current window.
    let mut gaps = 0;
    for _ in 0..60 {
        gaps += usize::from(stream.next().await.unwrap().discontinuity);
    }
    assert_eq!(gaps, 1);
}

#[tokio::test(start_paused = true)]
async fn restarts_when_the_block_clock_wraps() {
    let script = Script {
        jump: Some((Duration::from_secs(60), -900)),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![script])).await.unwrap();
    let mut gaps = 0;
    for _ in 0..300 {
        gaps += usize::from(stream.next().await.unwrap().discontinuity);
    }
    assert_eq!(gaps, 1);
}

#[tokio::test(start_paused = true)]
async fn a_paused_channel_ends_without_replaying_media() {
    let script = Script {
        pause_after: Duration::from_secs(20),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![script])).await.unwrap();
    let mut seen = Vec::new();
    let ended = loop {
        match stream.next().await {
            Ok(block) => seen.push(block),
            Err(ended) => break ended,
        }
    };
    assert_eq!(ended, StreamError::Stalled);
    assert_eq!(stream.next().await.unwrap_err(), StreamError::Stalled);
    // From FIRST + 72 to the last block of the final window.
    assert_eq!(seen.len(), 40 + 105 - 72 + 1);
    assert!(seen.iter().all(|block| !block.discontinuity));
}

#[tokio::test(start_paused = true)]
async fn reports_why_a_channel_did_not_play() {
    let unreachable = fake(vec![]);
    unreachable.replies.lock().unwrap()[0]["peers"] = json!([record(0), record(1)]);
    let mut stream = open(&address(), unreachable.clone()).await.unwrap();
    assert_eq!(stream.next().await.unwrap_err(), StreamError::NoPeers);
    assert!(unreachable.dials.load(Relaxed) >= 4, "retries");

    let not_ts = Script {
        media_type: 2,
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![not_ts])).await.unwrap();
    assert_eq!(
        stream.next().await.unwrap_err(),
        StreamError::UnsupportedMedia
    );

    for (reply, expected) in [
        (json!({"result_code": "-104"}), OpenError::Offline),
        (json!({"result_code": "-210"}), OpenError::Refused(-210)),
        (json!([]), OpenError::MalformedReply),
        (
            json!({"result_code": "-111", "redirect_url": "http://x"}),
            OpenError::Redirect,
        ),
        (
            json!({"result_code": "-111", "redirect_url": "sop://b.example:80/1"}),
            OpenError::Redirect,
        ),
    ] {
        let broker = fake(vec![]);
        *broker.replies.lock().unwrap() = vec![reply];
        let error = open(&address(), broker.clone()).await.err();
        assert_eq!(error, Some(expected));
        assert!(broker.posts.load(Relaxed) <= 4);
    }
}

#[tokio::test(start_paused = true)]
async fn follows_a_redirect() {
    let fake = fake(vec![Script::default()]);
    let target = format!("sop://other.example:80/{CHANNEL}");
    let redirect = json!({"result_code": "-111", "redirect_url": target});
    fake.replies.lock().unwrap().insert(0, redirect);
    let elsewhere = "sop://broker.example:80/5".parse().unwrap();
    let mut stream = open(&elsewhere, fake).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
}

#[tokio::test(start_paused = true)]
async fn finds_new_peers_through_the_broker() {
    let fake = fake(vec![Script::default()]);
    let empty = json!({"result_code": "0", "peers": []});
    fake.replies.lock().unwrap().insert(0, empty);
    let mut stream = open(&address(), fake.clone()).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
    assert_eq!(fake.posts.load(Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_and_drop_stop_every_session() {
    let fake = fake(vec![Script::default(); 3]);
    let mut stream = open(&address(), fake.clone()).await.unwrap();
    read(&mut stream, 5).await;
    assert_eq!(fake.live.load(Relaxed), 3);
    // The goodbye is best effort, so let the transfers in flight finish first.
    sleep(Duration::from_secs(2)).await;
    stream.shutdown().await;
    assert_eq!(stream.next().await.unwrap_err(), StreamError::Closed);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
    assert_eq!(fake.quits.load(Relaxed), 3);

    let mut stream = open(&address(), fake.clone()).await.unwrap();
    read(&mut stream, 5).await;
    drop(stream);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
}
