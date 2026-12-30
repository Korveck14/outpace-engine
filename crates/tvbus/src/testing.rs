//! A scripted broker and peers, in memory. For this crate's tests and its dependents'.

use crate::broker::{encode_reply, HttpReply, HttpRequest};
use crate::{wire, PeerStream, Transport};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io;
use std::net::SocketAddrV4;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use tokio::time::{sleep, Instant};

pub const CHANNEL: u32 = 0x0100_000b;
pub const BLOCK_MS: u64 = 500;
pub const WINDOW: u32 = 112;
pub const FIRST: u32 = 1000;

/// What a scripted peer does. All peers serve the same clocked channel.
#[derive(Clone)]
pub struct Script {
    /// Blocks this peer advertises but never answers.
    pub silent: Vec<u32>,
    /// Blocks it answers with "not available".
    pub denies: Vec<u32>,
    /// Blocks it does not advertise.
    pub lacks: Vec<u32>,
    pub close_after: Option<Duration>,
    pub media_type: u32,
    /// Added to the clock-derived window start at a given time since the test began.
    pub jump: Option<(Duration, i64)>,
    /// Blocks stop appearing after this long.
    pub pause_after: Duration,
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

pub struct Fake {
    pub channel: u32,
    /// The contents of each block.
    pub media: fn(u32) -> Vec<u8>,
    pub replies: Mutex<Vec<Value>>,
    pub scripts: HashMap<SocketAddrV4, Script>,
    pub began: Instant,
    pub posts: AtomicUsize,
    pub dials: AtomicUsize,
    pub live: Arc<AtomicUsize>,
    pub quits: Arc<AtomicUsize>,
    pub served: Arc<Mutex<Vec<(u16, u32)>>>,
}

pub fn record(index: usize) -> Value {
    json!({"peer_id": format!("{:016x}", index + 1), "external_ip": "192.0.2.1",
        "external_port": (4000 + index).to_string(), "internal_ip": "10.0.0.9",
        "internal_port": "5100", "link_type": "82"})
}

pub fn fake(scripts: Vec<Script>) -> Arc<Fake> {
    let peers: Vec<_> = (0..scripts.len()).map(record).collect();
    let reply = json!({"result_code": "0", "peers": peers,
        "stream_info": {"block_time": BLOCK_MS.to_string()}});
    let scripts = scripts.into_iter().enumerate();
    Arc::new(Fake {
        channel: CHANNEL,
        media,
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
        let peer_id = u64::from_str_radix(&seed.unwrap().1, 16).unwrap();
        // The last reply repeats.
        let mut replies = self.replies.lock().unwrap();
        let reply = if replies.len() > 1 {
            replies.remove(0)
        } else {
            replies[0].clone()
        };
        Ok(HttpReply {
            status: 200,
            body: encode_reply(&reply, peer_id.to_be_bytes()),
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
        let (began, channel, media) = (self.began, self.channel, self.media);
        tokio::spawn(async move {
            live.fetch_add(1, Relaxed);
            let _ = serve(
                theirs,
                script,
                channel,
                media,
                began,
                peer.port(),
                quits,
                served,
            )
            .await;
            live.fetch_sub(1, Relaxed);
        });
        Ok(Box::new(ours))
    }
}

/// A recognizable block of 1 to 5 fragments.
pub fn media(id: u32) -> Vec<u8> {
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

#[allow(clippy::too_many_arguments)]
async fn serve(
    stream: DuplexStream,
    script: Script,
    channel: u32,
    media: fn(u32) -> Vec<u8>,
    began: Instant,
    port: u16,
    quits: Arc<AtomicUsize>,
    served: Arc<Mutex<Vec<(u16, u32)>>>,
) -> io::Result<()> {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let hello = receive(&mut reader).await?;
    assert_eq!((hello[3], hello.len()), (5, 54));
    assert_eq!(hello[4..8], channel.to_be_bytes());
    let key = wire::scramble_key(u16::from_be_bytes([hello[26], hello[27]]));
    let mut accept = vec![2, 0x8b, 0, 9, 0x20];
    accept.extend(&channel.to_be_bytes()[1..]);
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
                let mut body = channel.to_be_bytes().to_vec();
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
