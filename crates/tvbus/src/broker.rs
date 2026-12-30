//! The `new_peer` registration request and its reply.

use crate::address::Address;
use crate::crypto::BodyCipher;
use crate::wire::{Identity, PeerRecord};
use serde_json::{json, Value};
use std::io::Read;

/// Largest reply body a [`Transport`](crate::Transport) may return.
pub const MAX_REPLY: usize = 1024 * 1024;
const MAX_JSON: u64 = 4 * 1024 * 1024;
const MAX_PEERS: usize = 256;

/// `Debug` hides the URL, headers and body, which identify the channel.
#[derive(Clone)]
pub struct HttpRequest {
    pub url: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

impl std::fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpRequest").finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reply {
    Registered {
        peers: Vec<PeerRecord>,
        block_ms: Option<u32>,
    },
    /// Restart from another channel address.
    Redirect(String),
    Refused(i32),
    Malformed,
}

pub(crate) fn request(address: &Address, me: &Identity) -> HttpRequest {
    let url = if address.https {
        format!("https://{}/v1/new_peer", address.host)
    } else {
        format!("http://{}:{}/v1/new_peer", address.host, address.port)
    };
    let seed = hex(&me.peer_id);
    // The fields a live broker accepted. The minimum set is unknown.
    let fields = json!({
        "protocol_version": "1",
        "channel_id": address.channel.to_string(),
        "user_id": hex(&me.user_id),
        "peer_id": &seed,
        "peer_version": crate::wire::VERSION.to_string(),
        "role": "peer",
        "external_ip": me.ip.to_string(),
        "external_port": me.port.to_string(),
        "internal_ip": me.ip.to_string(),
        "internal_port": me.port.to_string(),
        "link_type": crate::wire::LINK_TCP_ONLY.to_string(),
        "mk_cache": "",
        "cdn_first": "0",
        "app_name": "tvbus",
        "partner_no": "0",
        "device_brand": "generic",
        "device_model": "probe",
    });
    let mut body = fields.to_string().into_bytes();
    body.resize(body.len().next_multiple_of(8), 0);
    BodyCipher::new(me.peer_id).encrypt(&mut body);
    let seed_header = if address.alternate_seed {
        "X-Message-Seed-1"
    } else {
        "X-Message-Seed"
    };
    HttpRequest {
        url,
        headers: vec![
            ("Content-Type", "application/vnd.brk".to_owned()),
            ("Accept", "*/*".to_owned()),
            ("Accept-Encoding", "deflate".to_owned()),
            (seed_header, seed),
        ],
        body,
    }
}

pub(crate) fn parse_reply(mut body: Vec<u8>, me: &Identity) -> Reply {
    if body.len() > MAX_REPLY {
        return Reply::Malformed;
    }
    BodyCipher::new(me.peer_id).decrypt(&mut body);
    // Brokers may answer uncompressed, and a JSON object can never start a zlib stream.
    if body.first() != Some(&b'{') {
        let mut inflated = Vec::new();
        let decoder = flate2::read::ZlibDecoder::new(&body[..]);
        if decoder.take(MAX_JSON).read_to_end(&mut inflated).is_err() {
            return Reply::Malformed;
        }
        body = inflated;
    }
    let json = body.trim_ascii_end();
    let end = json
        .iter()
        .rposition(|b| *b != 0)
        .map_or(0, |last| last + 1);
    let Ok(json) = serde_json::from_slice::<Value>(&json[..end]) else {
        return Reply::Malformed;
    };
    match number::<i32>(&json["result_code"]) {
        Some(0) => {}
        Some(-111) => {
            return match json["redirect_url"].as_str() {
                Some(url) => Reply::Redirect(url.to_owned()),
                None => Reply::Refused(-111),
            }
        }
        Some(code) => return Reply::Refused(code),
        None => return Reply::Malformed,
    }
    let peers = json["peers"].as_array().map_or(&[][..], Vec::as_slice);
    Reply::Registered {
        peers: peers.iter().filter_map(peer).take(MAX_PEERS).collect(),
        block_ms: number(&json["stream_info"]["block_time"]).filter(|ms| *ms > 0),
    }
}

/// One usable entry; anything malformed is skipped without failing the reply.
fn peer(value: &Value) -> Option<PeerRecord> {
    let id = value["peer_id"].as_str()?;
    if id.len() != 16 {
        return None;
    }
    let ip = |name: &str| value[name].as_str()?.parse().ok();
    Some(PeerRecord {
        id: u64::from_str_radix(id, 16).ok()?.to_be_bytes(),
        external: std::net::SocketAddrV4::new(ip("external_ip")?, number(&value["external_port"])?),
        internal_port: number(&value["internal_port"])?,
        link_type: number(&value["link_type"])?,
    })
}

/// Values are normally JSON strings; accept bare integers too.
fn number<T: std::str::FromStr>(value: &Value) -> Option<T> {
    match value {
        Value::String(text) => text.trim().parse().ok(),
        Value::Number(number) => number.to_string().parse().ok(),
        _ => None,
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Encode a broker reply the way a real broker does.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn encode_reply(json: &Value, peer_id: [u8; 8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), Default::default());
    encoder.write_all(json.to_string().as_bytes()).unwrap();
    let mut body = encoder.finish().unwrap();
    BodyCipher::new(peer_id).encrypt(&mut body);
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn me() -> Identity {
        Identity {
            peer_id: [1, 2, 3, 4, 5, 6, 7, 8],
            user_id: [0xaa, 0xbb, 0, 0, 0, 0, 0, 0],
            ip: [10, 0, 0, 2].into(),
            port: 5000,
        }
    }

    fn parse(json: Value) -> Reply {
        parse_reply(encode_reply(&json, me().peer_id), &me())
    }

    #[test]
    fn request_is_padded_encrypted_and_seeded() {
        let mut address: Address = "sop://broker.example:8080/11".parse().unwrap();
        let sent = request(&address, &me());
        assert_eq!(sent.url, "http://broker.example:8080/v1/new_peer");
        assert!(sent
            .headers
            .contains(&("X-Message-Seed", "0102030405060708".to_owned())));
        assert_eq!(sent.body.len() % 8, 0);
        let mut body = sent.body;
        BodyCipher::new(me().peer_id).decrypt(&mut body);
        let end = body.iter().rposition(|b| *b != 0).unwrap() + 1;
        let json: Value = serde_json::from_slice(&body[..end]).unwrap();
        assert_eq!(json["channel_id"], "11");
        assert_eq!(json["link_type"], "82");
        assert!(json.as_object().unwrap().values().all(Value::is_string));

        address.https = true;
        address.alternate_seed = true;
        let sent = request(&address, &me());
        assert_eq!(sent.url, "https://broker.example/v1/new_peer");
        assert!(sent.headers.iter().any(|(k, _)| *k == "X-Message-Seed-1"));
    }

    #[test]
    fn reads_peers_and_skips_malformed_entries() {
        let good = json!({"peer_id": "1112131415161718", "external_ip": "192.0.2.30",
            "external_port": "4100", "internal_ip": "198.51.100.40", "internal_port": "5100",
            "link_type": 18});
        let mut bad = good.clone();
        bad["external_port"] = json!("70000");
        let reply = parse(
            json!({"result_code": "0", "stream_info": {"block_time": "500"},
            "peers": [bad, good, 7, {"peer_id": "+112131415161718"}]}),
        );
        let Reply::Registered { peers, block_ms } = reply else {
            panic!("{reply:?}")
        };
        assert_eq!(block_ms, Some(500));
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].external, "192.0.2.30:4100".parse().unwrap());
        assert_eq!((peers[0].internal_port, peers[0].link_type), (5100, 18));
    }

    #[test]
    fn classifies_failures() {
        assert_eq!(parse(json!({"result_code": "-104"})), Reply::Refused(-104));
        assert_eq!(parse(json!({"result_code": "-111"})), Reply::Refused(-111));
        assert_eq!(
            parse(json!({"result_code": "-111", "redirect_url": "sop://b.example:80/2"})),
            Reply::Redirect("sop://b.example:80/2".into())
        );
        assert_eq!(parse(json!({})), Reply::Malformed);
        assert_eq!(parse_reply(Vec::new(), &me()), Reply::Malformed);
        assert_eq!(parse_reply(vec![0; 40], &me()), Reply::Malformed);
    }

    #[test]
    fn accepts_an_uncompressed_padded_reply() {
        let mut body = json!({"result_code": "-104"}).to_string().into_bytes();
        body.resize(body.len().next_multiple_of(8), 0);
        BodyCipher::new(me().peer_id).encrypt(&mut body);
        assert_eq!(parse_reply(body, &me()), Reply::Refused(-104));
    }
}
