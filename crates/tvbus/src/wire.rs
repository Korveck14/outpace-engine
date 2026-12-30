//! Peer messages. Layouts are those of protocol note 77; integers are big-endian.

use std::net::{Ipv4Addr, SocketAddrV4};

/// The player version this client identifies as. It decides which map layout peers send.
pub const VERSION: u16 = 651;
/// The value official players use for "TCP only".
pub const LINK_TCP_ONLY: u16 = 82;
const LINK_TCP: u16 = 2;
/// Block ids from here up are reserved for system-channel data.
pub const RESERVED_BLOCKS: u32 = 0xffff_fff0;
/// Real windows are 112 blocks.
pub const MAX_WINDOW: usize = 4096;
const HEADER_MARKER: &[u8; 16] = b"key8482765976534";

/// How this client introduces itself.
#[derive(Clone, Copy)]
pub(crate) struct Identity {
    pub peer_id: [u8; 8],
    pub user_id: [u8; 8],
    pub ip: Ipv4Addr,
    pub port: u16,
}

/// A peer offered by the broker or by another peer. `Debug` hides it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PeerRecord {
    pub id: [u8; 8],
    pub external: SocketAddrV4,
    /// Selects the scrambling key for messages sent to this peer.
    pub internal_port: u16,
    pub link_type: u16,
}

impl PeerRecord {
    pub fn accepts_tcp(&self) -> bool {
        self.link_type & LINK_TCP != 0 && self.external.port() != 0
    }
}

impl std::fmt::Debug for PeerRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerRecord").finish_non_exhaustive()
    }
}

/// The one-byte XOR key for messages received on `internal_port`.
pub fn scramble_key(internal_port: u16) -> u8 {
    let [high, low] = internal_port.to_be_bytes();
    high.wrapping_add(low)
}

/// Scramble or unscramble a whole message. The length field stays clear.
pub fn scramble(message: &mut [u8], key: u8) {
    if let Some(body) = message.get_mut(2..) {
        body.iter_mut().for_each(|byte| *byte ^= key);
    }
}

/// A received message, borrowing from the unscrambled bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Message<'a> {
    Accept {
        channel_low: u32,
    },
    Deny {
        reason: u32,
    },
    Quit,
    Peers(PeerList<'a>),
    StreamHeader {
        media_type: u32,
        block_ms: u32,
    },
    Map(Map<'a>),
    /// The first fragment. `size` is the whole block's media length.
    First {
        block: u32,
        size: u32,
        media: &'a [u8],
    },
    /// The peer cannot supply this block.
    Unavailable {
        block: u32,
    },
    More {
        block: u32,
        offset: u32,
        media: &'a [u8],
    },
    Other(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Malformed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerList<'a>(&'a [[u8; 28]]);

impl PeerList<'_> {
    pub fn iter(&self) -> impl Iterator<Item = PeerRecord> + '_ {
        self.0.iter().map(|record| {
            let mut id = [0; 8];
            id.copy_from_slice(&record[..8]);
            let ip = Ipv4Addr::new(record[8], record[9], record[10], record[11]);
            PeerRecord {
                id,
                external: SocketAddrV4::new(ip, u16_at(record, 12)),
                internal_port: u16_at(record, 18),
                link_type: u16_at(record, 20),
            }
        })
    }
}

/// A version 2 availability map: two bits per block, first block highest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Map<'a> {
    pub channel: u32,
    pub start: u32,
    bits: &'a [u8],
}

impl Map<'_> {
    /// `(available, keyframe)` for each block from `start`.
    pub fn blocks(&self) -> impl Iterator<Item = (bool, bool)> + '_ {
        self.bits.iter().flat_map(|byte| {
            [6, 4, 2, 0].map(|shift| {
                let pair = byte >> shift;
                (pair & 1 != 0, pair & 2 != 0)
            })
        })
    }
}

/// The total length of the message at the start of `data`, once its length field is there.
pub fn message_len(data: &[u8]) -> Result<Option<usize>, Malformed> {
    let [high, low, ..] = data else {
        return Ok(None);
    };
    match usize::from(u16::from_be_bytes([*high, *low])) {
        0..4 => Err(Malformed),
        len => Ok(Some(len)),
    }
}

/// Parse one complete, unscrambled message.
pub fn parse(message: &[u8]) -> Result<Message<'_>, Malformed> {
    if message_len(message)? != Some(message.len()) {
        return Err(Malformed);
    }
    let need = |len: usize| (message.len() >= len).then_some(()).ok_or(Malformed);
    Ok(match message[3] {
        0x01 => {
            need(20)?;
            Message::Accept {
                channel_low: u32_at(message, 8) & 0x00ff_ffff,
            }
        }
        0x02 => {
            need(8)?;
            Message::Deny {
                reason: u32_at(message, 4),
            }
        }
        0x06 => Message::Quit,
        0x16 => {
            need(14)?;
            let (records, []) = message[14..].as_chunks::<28>() else {
                return Err(Malformed);
            };
            Message::Peers(PeerList(records))
        }
        0x1d | 0x2d => {
            need(28)?;
            Message::StreamHeader {
                media_type: u32_at(message, 4),
                block_ms: u32_at(message, 16),
            }
        }
        // Peers choose the layout from our version, so only version 2 is expected.
        0x29 if message[2] == 2 => {
            need(34)?;
            let bits = &message[34..];
            if bits.len() * 4 > MAX_WINDOW {
                return Err(Malformed);
            }
            Message::Map(Map {
                channel: u32_at(message, 4),
                start: u32_at(message, 8),
                bits,
            })
        }
        0x3d => {
            need(13)?;
            let block = u32_at(message, 4);
            let media = &message[13..];
            match u32_at(message, 8) {
                u32::MAX => Message::Unavailable { block },
                // An empty block; players discard any payload.
                0 => Message::First {
                    block,
                    size: 0,
                    media: &[],
                },
                size if media.len() as u64 > u64::from(size) => return Err(Malformed),
                size => Message::First { block, size, media },
            }
        }
        0x3e => {
            need(12)?;
            Message::More {
                block: u32_at(message, 4),
                offset: u32_at(message, 7) & 0x00ff_ffff,
                media: &message[12..],
            }
        }
        other => Message::Other(other),
    })
}

fn u16_at(data: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([data[at], data[at + 1]])
}

fn u32_at(data: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]])
}

fn frame(version: u8, kind: u8, body: &[&[u8]]) -> Vec<u8> {
    let len = 4 + body.iter().map(|part| part.len()).sum::<usize>();
    let len = u16::try_from(len).expect("messages sent by this client are small");
    let mut out = Vec::with_capacity(usize::from(len));
    out.extend(len.to_be_bytes());
    out.extend([version, kind]);
    body.iter().for_each(|part| out.extend(*part));
    out
}

/// Bytes 4:38, shared by `05` and `1c`.
fn introduction(channel: u32, me: &Identity) -> [u8; 34] {
    let mut out = [0; 34];
    out[..4].copy_from_slice(&channel.to_be_bytes());
    out[4..12].copy_from_slice(&me.peer_id);
    for at in [12, 18] {
        out[at..at + 4].copy_from_slice(&me.ip.octets());
        out[at + 4..at + 6].copy_from_slice(&me.port.to_be_bytes());
    }
    out[24..26].copy_from_slice(&LINK_TCP_ONLY.to_be_bytes());
    out[32..].copy_from_slice(&VERSION.to_be_bytes());
    out
}

pub(crate) fn connect(channel: u32, me: &Identity) -> Vec<u8> {
    const ROLE_PEER: [u8; 8] = [2, 0, 0, 0, 0, 0, 0, 0];
    frame(
        1,
        0x05,
        &[&introduction(channel, me), &me.user_id, &ROLE_PEER],
    )
}

pub(crate) fn header_request(channel: u32, me: &Identity) -> Vec<u8> {
    frame(1, 0x1c, &[&introduction(channel, me), HEADER_MARKER])
}

pub(crate) fn quit(channel: u32, me: &Identity) -> Vec<u8> {
    frame(1, 0x06, &[&channel.to_be_bytes(), &me.peer_id, &[0; 8]])
}

/// Our availability map. This client serves nothing, so it is always empty.
pub(crate) fn empty_map(channel: u32, start: u32, blocks: usize, uptime_secs: u32) -> Vec<u8> {
    let bits = vec![0; blocks.div_ceil(4)];
    let mut fixed = [0; 30];
    fixed[..4].copy_from_slice(&channel.to_be_bytes());
    fixed[4..8].copy_from_slice(&start.to_be_bytes());
    fixed[11] = 1;
    fixed[20..24].copy_from_slice(&uptime_secs.to_be_bytes());
    frame(2, 0x29, &[&fixed, &bits])
}

/// Request whole blocks. `ids` must be ascending and lie within `window` blocks of the first;
/// ids beyond that are left out.
pub(crate) fn block_request(ids: &[u32], window_start: u32, window: usize) -> Vec<u8> {
    let first = ids.first().copied().unwrap_or(window_start);
    let mut bitmap = vec![0u8; window.div_ceil(8)];
    for id in ids {
        let bit = id.wrapping_sub(first) as usize;
        if let Some(byte) = bitmap.get_mut(bit / 8) {
            *byte |= 1 << (bit % 8);
        }
    }
    frame(
        1,
        0x3c,
        &[&first.to_be_bytes(), &window_start.to_be_bytes(), &bitmap],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unhex(text: &str) -> Vec<u8> {
        hex::decode(text.replace(' ', "")).unwrap()
    }

    fn me() -> Identity {
        Identity {
            peer_id: [1, 2, 3, 4, 5, 6, 7, 8],
            user_id: [0xaa, 0xbb, 0, 0, 0, 0, 0, 0],
            ip: [192, 0, 2, 10].into(),
            port: 4000,
        }
    }

    /// The note's vectors use a different internal address and link type 81.
    fn as_in_note(mut message: Vec<u8>) -> Vec<u8> {
        message[22..28].copy_from_slice(&unhex("c6336414 1388"));
        message[29] = 81;
        message
    }

    #[test]
    fn sent_messages_match_the_note_vectors() {
        assert_eq!(
            as_in_note(connect(11, &me())),
            unhex(
                "00360105 0000000b 01020304 05060708 c000020a 0fa0 c6336414 1388 0051 \
                 000000000000 028b aabb0000 00000000 02 00 000000000000"
            )
        );
        assert_eq!(
            as_in_note(header_request(11, &me())),
            unhex(
                "0036011c 0000000b 01020304 05060708 c000020a 0fa0 c6336414 1388 0051 \
                 000000000000 028b 6b657938 34383237 36353937 36353334"
            )
        );
        let mut request = unhex("001a013c 000003e8 000003e8 0902");
        request.resize(26, 0);
        assert_eq!(block_request(&[1000, 1003, 1009], 1000, 112), request);
        assert_eq!(
            quit(11, &me()),
            unhex("00180106 0000000b 01020304 05060708 00000000 00000000")
        );
    }

    #[test]
    fn scrambling_matches_the_note_vector() {
        let mut message = connect(11, &me());
        assert_eq!(scramble_key(5100), 0xff);
        scramble(&mut message, scramble_key(5100));
        assert_eq!(message[..8], unhex("0036 fefa fffffff4"));
    }

    #[test]
    fn parses_the_note_vectors() {
        assert_eq!(
            parse(&unhex("00140101 028b 0009 00 00000b 01020304 05060708")),
            Ok(Message::Accept { channel_low: 11 })
        );
        assert_eq!(
            parse(&unhex("000c0102 00000002 00000000")),
            Ok(Message::Deny { reason: 2 })
        );
        let list = unhex(
            "002a0116 0000000b 000000000000 \
             11121314 15161718 c000021e 1004 c6336428 13ec 0051 000000000000",
        );
        let Ok(Message::Peers(peers)) = parse(&list) else {
            panic!()
        };
        let peers: Vec<_> = peers.iter().collect();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].external, "192.0.2.30:4100".parse().unwrap());
        assert_eq!(peers[0].internal_port, 5100);
        assert!(!peers[0].accepts_tcp());

        let mut header =
            unhex("0038011d 0000000b 00030d40 000186a0 00000fa0 0064 0070 000003e8 000000bc");
        header.resize(56, 0);
        assert_eq!(
            parse(&header),
            Ok(Message::StreamHeader {
                media_type: 11,
                block_ms: 4000
            })
        );
        let mut first = unhex("0071013d 000003e8 000000bc 00");
        first.resize(113, 7);
        assert_eq!(
            parse(&first),
            Ok(Message::First {
                block: 1000,
                size: 188,
                media: &[7; 100]
            })
        );
        let mut more = unhex("0064013e 000003e8 000064 00");
        more.resize(100, 7);
        assert_eq!(
            parse(&more),
            Ok(Message::More {
                block: 1000,
                offset: 100,
                media: &[7; 88]
            })
        );
    }

    #[test]
    fn map_bits_start_from_the_high_end() {
        let mut message = empty_map(11, 1000, 8, 0);
        message[34] = 0xd1;
        let Ok(Message::Map(map)) = parse(&message) else {
            panic!()
        };
        assert_eq!((map.channel, map.start), (11, 1000));
        let blocks: Vec<_> = map.blocks().take(4).collect();
        assert_eq!(
            blocks,
            [(true, true), (true, false), (false, false), (true, false)]
        );
    }

    #[test]
    fn special_block_sizes() {
        assert_eq!(
            parse(&unhex("000d013d 000003e8 ffffffff 00")),
            Ok(Message::Unavailable { block: 1000 })
        );
        // A zero size means an empty block, and any payload is discarded.
        assert_eq!(
            parse(&unhex("000f013d 000003e8 00000000 00 aabb")),
            Ok(Message::First {
                block: 1000,
                size: 0,
                media: &[]
            })
        );
        assert_eq!(
            parse(&unhex("000f013d 000003e8 00000001 00 aabb")),
            Err(Malformed)
        );
    }

    #[test]
    fn rejects_short_and_mislabelled_messages() {
        assert_eq!(message_len(&[0]), Ok(None));
        assert_eq!(message_len(&[0, 3]), Err(Malformed));
        for kind in [0x01, 0x02, 0x16, 0x1d, 0x2d, 0x3d, 0x3e] {
            assert_eq!(parse(&[0, 5, 1, kind, 0]), Err(Malformed), "{kind:02x}");
        }
        assert_eq!(parse(&[0, 5, 2, 0x29, 0]), Err(Malformed));
        assert_eq!(parse(&[0, 5, 1, 0x29, 0]), Ok(Message::Other(0x29)));
        assert_eq!(parse(&[0, 9, 1, 6]), Err(Malformed));
        assert_eq!(parse(&empty_map(11, 0, MAX_WINDOW + 4, 0)), Err(Malformed));
    }
}
