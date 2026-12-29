# 77. TVBus public client

[Issue #877](https://github.com/outpace-stream/outpace-engine/issues/877)
asks whether a second provider could feed the existing MPEG-TS pipeline.
This note covers the public, unencrypted player path in the Darwin 555 and
Android 651 SDKs. Outpace has no TVBus playback implementation yet.

**Evidence boundary.** The official Android demos reached the broker and
returned HTTP 200 with `result_code` equal to `"-104"` (channel offline).
The desktop demo brokers timed out. No successful registration, handshake
or block transfer was captured. The layouts below come from player code.
Only the fragment arithmetic was also tested by executing the sizing
functions offline. All example values are synthetic.

## From address to peer candidates

The player decodes a Base58 envelope into a `sop://` locator containing
the broker authority and channel number. Preserve envelope flags during
normalization. In Android 651 bit 0 selects the additional
`X-Message-Seed-1` header and bit 1 selects HTTPS. The older Darwin parser
collapses the flag byte to a boolean.

The player posts to `/v1/new_peer` with media type `application/vnd.brk`.
The logical request includes protocol and player versions, channel, user
and peer IDs, role, internal and external endpoints and `link_type`.
The observed Android public request used role `peer` and no access code.
The mapped-port probe contributes to `link_type`, so a single observed
value should not become a constant.

Check the application result before consuming any peers. The response
parser recognizes the following string values.

| `result_code` | Player behavior | Evidence |
| --- | --- | --- |
| `"-104"` | Channel offline, no usable session | Android demo response |
| `"-111"` | Android copies `redirect_url` into the pending start URL | Static |
| `"0"` | Read `users`, `qc` and `peers[]` | Static |

The player packs each accepted peer into 28 bytes. The fields in order
are peer ID (8), external IPv4 and port (4 + 2), internal IPv4 and port
(4 + 2), link type (2) and six reserved bytes. Android also reads
`sn_ip` and `sn_port`. A successful capture is needed to establish
which fields are mandatory and how the first peer is selected.

Android parses `stream_info.block_time` as a decimal string in milliseconds.
A nonzero interval lets it construct a local MPEG-TS header and initialize
its cursor from the millisecond clock divided by that interval. A trace
can therefore legitimately lack an initial peer header request.

## Peer state and framing

Offsets below refer to decoded messages, starting at zero. Multi-byte
integers are big-endian. On TCP the first two bytes count the **entire**
frame, including the length itself. Read exactly the remaining length
minus two bytes. Validate the minimum for the selected layout before
reading any field.

Ordinary peer messages have version at byte 2 and type at byte 3.
The separate binary broker session has an eight-byte ID between the
length and version, placing the type at byte 11. The HTTP registration
path and this binary session have different state machines.

| Peer type | Total bytes | Meaning |
| --- | ---: | --- |
| `05` | 54 | Connect with channel, peer identity, endpoints and version |
| `01` / `02` | 20 / 12 | Accept after checking channel, or deny with reason |
| `16` | 14 + 28 × N | Peer list with N records |
| `1c` / `1d` | 54 / 28 + payload | Request or supply stream header |
| `28` / `29` | 4 / variable | Request or supply availability map |
| `3c` | 12 + bitmap | Request a block or missing fragments |
| `3d` / `3e` | 13 / 12 plus respective payloads | First fragment or control / continuation |

Types are hexadecimal. While awaiting acceptance the client also handles
peer lists, header requests and availability maps. It answers a header
request with a header followed by a map. Once connected, a client missing
the header requests it before processing media.

For `1d`, read four u32 values at byte 4 (media type, bit rate, block
size and interval), two u16 values at byte 20 (buffer ratio and size)
and a u32 live cursor at byte 24. Android's synthesized type 11 header
starts its 28-byte payload with `00 00 00 bc`, a **four-byte** value of
188. The cursor describes live position at header creation.

For `29` version 2, the channel starts at byte 4, cursor at 8 and
bitmap at 34. Check the channel before applying the map. Darwin also
accepts version 1 with cursor at 4 and bitmap at 8. Android 651 expects
version 2. In a `3c` request, bytes 4–7 identify the block, bytes 8–11
carry the cursor and the missing-fragment bitmap begins at 12, least
significant bit first.

## Block reconstruction

Both data types carry a u32 block ID at byte 4.

* A 13-byte `3d` with size zero or all ones is control traffic. It
  contributes no media. With payload, the u32 at byte 8 gives the
  block size, or zero for a complete single-packet block. Byte 12
  is queue size. Media starts at byte 13.
* In `3e`, bytes 8–10 give a 24-bit offset relative to the **media**
  and byte 11 gives queue size. Media starts at byte 12. For example,
  `00 04 a3 07` represents offset 1187 and queue size 7.

For a fixed total packet budget P and positive media length B, the first
fragment holds up to P − 13 bytes. Each subsequent fragment holds up to
P − 12. This one-byte difference matters at exact multiples.

| B with P = 1200 | Media ranges, end exclusive |
| ---: | --- |
| 1187 | [0, 1187) |
| 1188 | [0, 1187), [1187, 1188) |
| 2375 | [0, 1187), [1187, 2375) |
| 2376 | [0, 1187), [1187, 2375), [2375, 2376) |

For P > 13 the count is `1 + floor(B / (P - 12))`. Fragment zero
starts at zero. Fragment i ≥ 1 starts at `i * (P - 12) - 1`.
The length helper takes a byte offset as its third argument, whereas
the offset helper takes a fragment index.

**Offline check.** Under qemu-i386, call the original
`speer_block_packet_count`, `speer_block_packet_offset` and
`speer_block_packet_length` for Darwin 555 and Android 651 x86.
For each P in {14, 64, 512, 524, 1200, 1500, 65535}, sweep B from
1 through `4 * (P - 12) + 1` inclusive. Compare against an independent
loop that consumes the smaller of remaining bytes and current capacity
until empty. Both builds matched all 277,067 blocks and 692,713
fragments per build.

The sweep tests arithmetic only. Android 651 x86-64
`speer_sndqueBlock_send` returns −25 if the transport reports P ≤ 524
for the first fragment or P ≤ 512 for a continuation. The actual
transport budget in a live session remains unknown.

A receiver should cap block and window sizes before allocation, check
each range against the declared size and count only newly covered bytes.
Emit contiguous media without the protocol headers. An incomplete block
must never become complete through duplicate fragments.

## What a successful trace would settle

1. Record the successful response's field names and types, whether a
   header was synthesized, and the transport and budget selected.
2. Correlate the first accepted peer, map, request and complete block.
   Verify offsets, bitmap ordering and TS sync across block boundaries.
3. Observe one gap and recovery to distinguish retransmission from a
   cursor skip. The proposed engine adapter should expose skips through
   `TsSource::take_discontinuity` and feed contiguous TS through `next`.

Keep captures and addresses private. The binary broker's `17` handler
stores a string and returns −46. A restart path reads that string on
−111, but the transition between those statuses is unproven. Likewise,
the player contains originator helpers without a demonstrated publishing
path. Neither is required to test the client fragment model.
