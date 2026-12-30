//! Playback against scripted in-memory peers, on Tokio's paused clock.

use super::*;
use crate::testing::{fake, media, record, Script, CHANNEL, FIRST};
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

const BEHIND: Duration = Duration::from_secs(15);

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
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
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
    let mut stream = open(&address(), fake(vec![broken, refusing]), BEHIND)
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
        let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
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
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    // About five sessions, each followed by a 15 s wait that the start distance absorbs.
    assert_consecutive(&read(&mut stream, 400).await);
    assert!(fake.dials.load(Relaxed) >= 4);
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_skips_instead_of_buffering_without_limit() {
    let fake = fake(vec![Script::default()]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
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
    let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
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
    let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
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
    let mut stream = open(&address(), unreachable.clone(), BEHIND).await.unwrap();
    assert_eq!(stream.next().await.unwrap_err(), StreamError::NoPeers);
    assert!(unreachable.dials.load(Relaxed) >= 4, "retries");

    let not_ts = Script {
        media_type: 2,
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![not_ts]), BEHIND).await.unwrap();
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
        let error = open(&address(), broker.clone(), BEHIND).await.err();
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
    let mut stream = open(&elsewhere, fake, BEHIND).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
}

#[tokio::test(start_paused = true)]
async fn finds_new_peers_through_the_broker() {
    let fake = fake(vec![Script::default()]);
    let empty = json!({"result_code": "0", "peers": []});
    fake.replies.lock().unwrap().insert(0, empty);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
    assert_eq!(fake.posts.load(Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_and_drop_stop_every_session() {
    let fake = fake(vec![Script::default(); 3]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    read(&mut stream, 5).await;
    assert_eq!(fake.live.load(Relaxed), 3);
    // The goodbye is best effort, so let the transfers in flight finish first.
    sleep(Duration::from_secs(2)).await;
    stream.shutdown().await;
    assert_eq!(stream.next().await.unwrap_err(), StreamError::Closed);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
    assert_eq!(fake.quits.load(Relaxed), 3);

    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    read(&mut stream, 5).await;
    drop(stream);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn the_start_distance_is_bounded_by_the_window() {
    // The oldest quarter ends at 26. Its keyframe at 24 is not used, even with none in between.
    for (seconds, expected) in [(0, FIRST + 104), (30, FIRST + 44), (3600, FIRST + 26)] {
        let fake = fake(vec![Script::default()]);
        let behind = Duration::from_secs(seconds);
        let mut stream = open(&address(), fake, behind).await.unwrap();
        assert_eq!(read(&mut stream, 1).await[0].0, expected, "{seconds}");
    }
}
